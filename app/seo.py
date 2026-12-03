"""SEO — внутренний сервис позиций (ЛК «Неон», вкладка «SEO», 2026-12-01). Этап 1 (MVP): позиции.
Проектов может быть сколько угодно (первый — lassox.ru); у каждого свои конкуренты, ключи, настройки и бюджет.

Заменяет Topvisor/Keys.so/Checktrust для команды: проекты, конкуренты, ключи (импорт CSV/XLSX, в т.ч.
lassox-seo-yadro.xlsx), ежедневный съём ТОП-N через адаптер выдачи (seo_providers), позиции всех доменов
проекта из ОДНОГО снимка, видимость (доли ТОП-3/ТОП-10 и взвешенная по CTR × точной частоте),
карточка ключа (история, сохранённые выдачи, смена релевантной страницы), алерты в Telegram, экспорт XLSX/CSV,
бюджет на API с остановкой при превышении.

Данные — DATA_DIR/seo.sqlite3. Ключи API и токен бота — в seo_settings зашифрованными (Fernet, ключ из
PARSYA_SECRET_KEY), в ответах API — только маска. Править могут роли superuser/admin, остальные — смотреть.
Съём: в run_hour (МСК) раз в сутки; отложенные запросы Search API принимаются только 00:00–06:00 МСК,
результат забирается фоновым опросом операций (до 12 ч). Повтор съёма за дату дублей не создаёт
(UNIQUE keyword/date/engine/region/device).
"""
from __future__ import annotations

import asyncio
import base64
import csv
import hashlib
import io
import json
import os
import re
import sqlite3
import time
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

import httpx
from fastapi import APIRouter, Depends, HTTPException
from fastapi.responses import Response
from pydantic import BaseModel, Field

from . import seo_providers as sp

MSK = timezone(timedelta(hours=3))
POLL_SECONDS = 60
SUBMIT_PAUSE = 1.1                     # Search API: 1 запрос в секунду
DEFERRED_WINDOW = (0, 6)               # часы МСК, когда принимаются отложенные запросы
OP_TTL_HOURS = 12                      # столько живут результаты отложенных запросов
EDIT_ROLES = ("superuser", "admin")
SECRET_KEYS = ("yc_api_key", "xmlriver_key", "tg_bot_token", "wm_token", "metrika_token", "oauth_client_secret", "oauth_refresh")
DEFAULTS: dict[str, Any] = {
    "provider": "yandex",              # yandex | xmlriver
    "mode": "deferred",                # deferred (25 ₽/1000, ночью) | sync (480 ₽/1000, сразу)
    "yc_folder_id": "", "yc_api_key": "", "xmlriver_user": "", "xmlriver_key": "", "google_loc": "",
    "budget_rub": 1000.0, "run_hour": 1, "schedule": True,
    "price_yandex_deferred": sp.DEFAULT_PRICES["yandex_deferred"], "price_yandex_sync": sp.DEFAULT_PRICES["yandex_sync"],
    "price_xmlriver": sp.DEFAULT_PRICES["xmlriver"],
    "tg_bot_token": "", "tg_chat": "", "alert_drop": 3,
    # этап 2: Wordstat API (GetTop, 20 ₽ / 1000 с НДС — aistudio.yandex.ru/docs/ru/search-api/pricing), кластеризация
    "price_wordstat": 20.0, "cluster_threshold": 4, "cluster_method": "soft", "suggest_tails": True,
    # этап 3: ссылки — OAuth-токен Вебмастера (webmaster:hostinfo), бренд для анкоров, проверка индексации доноров
    "wm_token": "", "brand_terms": "", "links_idx_check": False, "links_daily": True,
    # этап 4: отчёты — Метрика (OAuth metrika:read, счётчик, ID целей через запятую), недельный отчёт (0 — понедельник)
    "metrika_token": "", "metrika_counter": "", "metrika_goals": "", "report_enabled": True, "report_weekday": 0, "report_hour": 9,
    # Яндекс ID из ЛК (app/seo_oauth.py): приложение — у project_id=0, токен и срок — у проекта
    "oauth_client_id": "", "oauth_client_secret": "", "oauth_refresh": "", "oauth_expires_at": 0.0, "oauth_login": "",
    "oauth_connected_at": 0.0, "oauth_mode": "code",
    # этап 5 (02.12): аналитика, техаудит, White Label, ИИ-ответы, переобход
    "auto_competitors": False,                 # раз в неделю добавлять в конкуренты домены из ТОП-10 ≥ 30 % ключей (до 3)
    "audit_max_pages": 300, "watch_daily": True,
    "wl_enabled": False, "wl_brand": "", "wl_logo": "", "wl_color": "#2563eb", "wl_footer": "", "wl_hide_spend": True,
    "price_gen": 5080.0, "ai_prompts_max": 10, "ai_weekly": False,     # генеративный поиск: 5 080 ₽ / 1000 запросов
    "recrawl_auto": False,
    # этап 6 (03.12): YandexGPT (Pro 5.1 — 0,8 ₽, Pro 5 — 1,2 ₽ за 1000 токенов), слежка за конкурентами, умный съём, отчёт клиенту
    "llm_model": "yandexgpt/latest", "price_llm": 1.2, "comp_watch": True,
    "smart_schedule": False,     # стабильные ключи вне P1 — раз в неделю, позиции между съёмами переносятся (до 7 дней)
    "wl_client_tg": "",          # чат клиента в Telegram: ссылка на недельный отчёт уходит туда (бот — тот же)
    "public_base": "https://xn--80ak2afbe.xn--b1ajdba5acbodeeeaj1qb.xn--p1ai",   # адрес ЛК для публичных ссылок
}
PRIORITIES = ("P1", "P2", "P3")


def now_msk() -> datetime:
    return datetime.now(MSK)


def today() -> str:
    return now_msk().date().isoformat()


# ---------- хранилище ----------
def db_file(data_dir: Path) -> Path:
    return Path(os.environ.get("SEO_SQLITE_PATH") or (Path(data_dir) / "seo.sqlite3"))


def connect(path: Path) -> sqlite3.Connection:
    c = sqlite3.connect(path, timeout=20)
    c.row_factory = sqlite3.Row
    c.execute("PRAGMA foreign_keys=ON")
    return c


SCHEMA = """
CREATE TABLE IF NOT EXISTS seo_projects (
    id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL, domain TEXT NOT NULL,
    regions TEXT NOT NULL DEFAULT '213,225', engines TEXT NOT NULL DEFAULT 'yandex', depth INTEGER NOT NULL DEFAULT 10,
    created_by INTEGER, created_at REAL NOT NULL);
CREATE TABLE IF NOT EXISTS seo_competitors (
    id INTEGER PRIMARY KEY AUTOINCREMENT, project_id INTEGER NOT NULL REFERENCES seo_projects(id) ON DELETE CASCADE,
    domain TEXT NOT NULL, note TEXT NOT NULL DEFAULT '', UNIQUE(project_id, domain));
CREATE TABLE IF NOT EXISTS seo_clusters (
    id INTEGER PRIMARY KEY AUTOINCREMENT, project_id INTEGER NOT NULL REFERENCES seo_projects(id) ON DELETE CASCADE,
    code TEXT NOT NULL, name TEXT NOT NULL DEFAULT '', url TEXT NOT NULL DEFAULT '', priority TEXT NOT NULL DEFAULT 'P2',
    UNIQUE(project_id, code));
CREATE TABLE IF NOT EXISTS seo_keywords (
    id INTEGER PRIMARY KEY AUTOINCREMENT, project_id INTEGER NOT NULL REFERENCES seo_projects(id) ON DELETE CASCADE,
    phrase TEXT NOT NULL, cluster TEXT NOT NULL DEFAULT '', target_url TEXT NOT NULL DEFAULT '',
    priority TEXT NOT NULL DEFAULT 'P2', tags TEXT NOT NULL DEFAULT '[]',
    freq_broad INTEGER, freq_phrase INTEGER, freq_exact INTEGER, active INTEGER NOT NULL DEFAULT 1,
    created_at REAL NOT NULL, UNIQUE(project_id, phrase));
CREATE TABLE IF NOT EXISTS seo_minus (
    id INTEGER PRIMARY KEY AUTOINCREMENT, project_id INTEGER NOT NULL REFERENCES seo_projects(id) ON DELETE CASCADE,
    word TEXT NOT NULL, reason TEXT NOT NULL DEFAULT '', UNIQUE(project_id, word));
CREATE TABLE IF NOT EXISTS seo_frequency (
    keyword_id INTEGER NOT NULL REFERENCES seo_keywords(id) ON DELETE CASCADE, date TEXT NOT NULL, region INTEGER NOT NULL,
    broad INTEGER, phrase INTEGER, exact INTEGER, source TEXT NOT NULL DEFAULT '', PRIMARY KEY(keyword_id, date, region));
CREATE TABLE IF NOT EXISTS seo_snapshots (
    id INTEGER PRIMARY KEY AUTOINCREMENT, keyword_id INTEGER NOT NULL REFERENCES seo_keywords(id) ON DELETE CASCADE,
    date TEXT NOT NULL, engine TEXT NOT NULL, region INTEGER NOT NULL, device TEXT NOT NULL DEFAULT 'desktop',
    provider TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'pending', ticket TEXT, raw TEXT, error TEXT NOT NULL DEFAULT '',
    cost REAL NOT NULL DEFAULT 0, created_at REAL NOT NULL, done_at REAL,
    UNIQUE(keyword_id, date, engine, region, device));
CREATE INDEX IF NOT EXISTS ix_seo_snap_pending ON seo_snapshots(status);
CREATE TABLE IF NOT EXISTS seo_results (
    snapshot_id INTEGER NOT NULL REFERENCES seo_snapshots(id) ON DELETE CASCADE, position INTEGER NOT NULL,
    url TEXT NOT NULL, domain TEXT NOT NULL, title TEXT NOT NULL DEFAULT '', kind TEXT NOT NULL DEFAULT 'organic',
    PRIMARY KEY(snapshot_id, position));
CREATE TABLE IF NOT EXISTS seo_positions (
    keyword_id INTEGER NOT NULL REFERENCES seo_keywords(id) ON DELETE CASCADE, domain TEXT NOT NULL, date TEXT NOT NULL,
    engine TEXT NOT NULL, region INTEGER NOT NULL, position INTEGER, url TEXT NOT NULL DEFAULT '',
    PRIMARY KEY(keyword_id, domain, date, engine, region));
CREATE INDEX IF NOT EXISTS ix_seo_pos_date ON seo_positions(date, engine, region);
CREATE TABLE IF NOT EXISTS seo_tasks (
    id INTEGER PRIMARY KEY AUTOINCREMENT, project_id INTEGER, kind TEXT NOT NULL, date TEXT NOT NULL DEFAULT '',
    started_at REAL NOT NULL, finished_at REAL, requests INTEGER NOT NULL DEFAULT 0, cost REAL NOT NULL DEFAULT 0,
    errors INTEGER NOT NULL DEFAULT 0, note TEXT NOT NULL DEFAULT '');
CREATE TABLE IF NOT EXISTS seo_settings (
    project_id INTEGER NOT NULL, key TEXT NOT NULL, value TEXT NOT NULL, PRIMARY KEY(project_id, key));
CREATE TABLE IF NOT EXISTS seo_alerts (project_id INTEGER NOT NULL, date TEXT NOT NULL, sent_at REAL NOT NULL,
    text TEXT NOT NULL DEFAULT '', PRIMARY KEY(project_id, date));
CREATE TABLE IF NOT EXISTS seo_api_calls (
    id INTEGER PRIMARY KEY AUTOINCREMENT, project_id INTEGER NOT NULL, api TEXT NOT NULL, units INTEGER NOT NULL DEFAULT 1,
    cost REAL NOT NULL DEFAULT 0, note TEXT NOT NULL DEFAULT '', created_at REAL NOT NULL);
CREATE TABLE IF NOT EXISTS seo_top_analysis (
    id INTEGER PRIMARY KEY AUTOINCREMENT, project_id INTEGER NOT NULL REFERENCES seo_projects(id) ON DELETE CASCADE,
    cluster TEXT NOT NULL, keyword_id INTEGER, status TEXT NOT NULL DEFAULT 'running', target_words INTEGER,
    result TEXT NOT NULL DEFAULT '{}', error TEXT NOT NULL DEFAULT '', created_at REAL NOT NULL, done_at REAL);
"""


def init_db(path: Path) -> None:
    with closing(connect(path)) as c:
        c.executescript(SCHEMA)
        cols = {r[1] for r in c.execute("PRAGMA table_info(seo_keywords)")}
        if "kind" not in cols:   # этап 2: track — отслеживаем ежедневно, pool — кандидаты из подбора (подсказки, Wordstat)
            c.execute("ALTER TABLE seo_keywords ADD COLUMN kind TEXT NOT NULL DEFAULT 'track'")
        if "source" not in cols:
            c.execute("ALTER TABLE seo_keywords ADD COLUMN source TEXT NOT NULL DEFAULT ''")
        c.commit()


# ---------- секреты ----------
def _fernet():
    from cryptography.fernet import Fernet
    secret = os.environ.get("PARSYA_SECRET_KEY") or ""
    if len(secret) < 16:
        raise HTTPException(status_code=503, detail="PARSYA_SECRET_KEY не задан — секреты SEO негде шифровать")
    return Fernet(base64.urlsafe_b64encode(hashlib.sha256(("seo:" + secret).encode()).digest()))


def enc(v: str) -> str:
    return "enc:" + _fernet().encrypt(v.encode()).decode() if v else ""


def dec(v: str) -> str:
    if not v:
        return ""
    if v.startswith("enc:"):
        try:
            return _fernet().decrypt(v[4:].encode()).decode()
        except Exception:  # noqa: BLE001 — ключ сменили: секрет надо ввести заново
            return ""
    return v


def mask(v: str) -> str:
    return "" if not v else ("••••" + v[-4:] if len(v) > 8 else "••••")


def get_settings(c: sqlite3.Connection, project_id: int, reveal: bool = False) -> dict[str, Any]:
    out = dict(DEFAULTS)
    for r in c.execute("SELECT key, value FROM seo_settings WHERE project_id=?", (project_id,)):
        if r["key"] in DEFAULTS:
            try:
                out[r["key"]] = json.loads(r["value"])
            except ValueError:
                out[r["key"]] = r["value"]
    for k in SECRET_KEYS:
        out[k] = dec(out[k]) if reveal else mask(dec(out[k]))
    return out


def put_settings(c: sqlite3.Connection, project_id: int, data: dict[str, Any]) -> None:
    for k, v in data.items():
        if k not in DEFAULTS or v is None:
            continue
        if k in SECRET_KEYS:
            v = str(v)
            if v.startswith("••••"):          # маска из формы — секрет не меняем
                continue
            v = enc(v.strip())
        elif isinstance(DEFAULTS[k], bool):   # из формы приходит "0"/"1" — bool("0") был бы True
            v = v if isinstance(v, bool) else str(v).strip().lower() in ("1", "true", "yes", "on", "да")
        elif isinstance(DEFAULTS[k], (int, float)) and not isinstance(DEFAULTS[k], bool):
            v = type(DEFAULTS[k])(v)
        c.execute("INSERT INTO seo_settings(project_id,key,value) VALUES(?,?,?) "
                  "ON CONFLICT(project_id,key) DO UPDATE SET value=excluded.value", (project_id, k, json.dumps(v, ensure_ascii=False)))


# ---------- утилиты ----------
def norm_phrase(s: Any) -> str:
    return " ".join(str(s or "").replace(" ", " ").split()).lower()


def norm_domain(s: str) -> str:
    d = sp.norm_host(s)
    if not d or "." not in d or not re.fullmatch(r"[a-z0-9а-яё.-]+", d):
        raise HTTPException(status_code=422, detail=f"Неверный домен: {s}")
    return d


def to_int(v: Any) -> int | None:
    try:
        if v is None or str(v).strip() in ("", "—", "-"):
            return None
        return int(float(str(v).replace(" ", "").replace(",", ".")))
    except ValueError:
        return None


def prio(v: Any, default: str = "P2") -> str:
    m = re.search(r"P\s*([123])", str(v or "").upper())
    return f"P{m.group(1)}" if m else default


def regions_of(p: sqlite3.Row | dict) -> list[int]:
    return [int(x) for x in str(p["regions"]).replace(" ", "").split(",") if x.strip().isdigit()] or [213]


def engines_of(p: sqlite3.Row | dict) -> list[str]:
    return [e for e in str(p["engines"]).replace(" ", "").split(",") if e in sp.ENGINE_NAMES] or ["yandex"]


def project_domains(c: sqlite3.Connection, pid: int) -> list[str]:
    p = c.execute("SELECT domain FROM seo_projects WHERE id=?", (pid,)).fetchone()
    comps = [r["domain"] for r in c.execute("SELECT domain FROM seo_competitors WHERE project_id=? ORDER BY id", (pid,))]
    return ([p["domain"]] if p else []) + comps


def minus_words(c: sqlite3.Connection, pid: int) -> list[str]:
    return [r["word"] for r in c.execute("SELECT word FROM seo_minus WHERE project_id=?", (pid,))]


def is_minus(phrase: str, words: list[str]) -> bool:
    toks = set(phrase.split())
    return any((w in toks) if " " not in w else (w in phrase) for w in words)


def month_spent(c: sqlite3.Connection, pid: int | None = None) -> float:
    """Расход за текущий месяц: выдача (снимки) + прочие вызовы API (Wordstat и т.п.)."""
    start = now_msk().replace(day=1, hour=0, minute=0, second=0, microsecond=0).timestamp()
    q = "SELECT COALESCE(SUM(s.cost),0) FROM seo_snapshots s JOIN seo_keywords k ON k.id=s.keyword_id WHERE s.created_at>=?"
    q2 = "SELECT COALESCE(SUM(cost),0) FROM seo_api_calls WHERE created_at>=?"
    args: list[Any] = [start]
    if pid is not None:
        q += " AND k.project_id=?"
        q2 += " AND project_id=?"
        args.append(pid)
    return round(float(c.execute(q, args).fetchone()[0]) + float(c.execute(q2, args).fetchone()[0]), 2)


def log_api_call(c: sqlite3.Connection, pid: int, api: str, cost: float, units: int = 1, note: str = "") -> None:
    c.execute("INSERT INTO seo_api_calls(project_id,api,units,cost,note,created_at) VALUES(?,?,?,?,?,?)",
              (pid, api, units, round(cost, 4), note[:300], time.time()))


def budget_left(c: sqlite3.Connection, pid: int) -> float | None:
    """Сколько ₽ ещё можно потратить в этом месяце (None — без лимита)."""
    b = float(get_settings(c, pid)["budget_rub"] or 0)
    return None if b <= 0 else round(b - month_spent(c, pid), 4)


def price_of(settings: dict[str, Any], provider: str) -> float:
    return float(settings.get(f"price_{provider}", sp.DEFAULT_PRICES.get(provider, 0.0)))


def make_provider(settings: dict[str, Any], engine: str, mode: str):
    """Провайдер выдачи по настройкам проекта (секреты — расшифрованные)."""
    if engine == "google":
        return sp.XmlRiverSerp(settings["xmlriver_user"], settings["xmlriver_key"], "google", settings.get("google_loc") or "")
    if settings["provider"] == "xmlriver":   # yandex и yandex_mobile (устройство передаётся в submit)
        return sp.XmlRiverSerp(settings["xmlriver_user"], settings["xmlriver_key"], "yandex")
    return sp.YandexCloudSearch(settings["yc_folder_id"], settings["yc_api_key"], deferred=(mode == "deferred"))


def save_result(c: sqlite3.Connection, snapshot_id: int, res: sp.SerpResult) -> None:
    """Снимок готов: результаты + позиции всех доменов проекта (из этого же снимка)."""
    snap = c.execute("SELECT s.*, k.project_id FROM seo_snapshots s JOIN seo_keywords k ON k.id=s.keyword_id WHERE s.id=?",
                     (snapshot_id,)).fetchone()
    c.execute("DELETE FROM seo_results WHERE snapshot_id=?", (snapshot_id,))
    c.executemany("INSERT INTO seo_results(snapshot_id,position,url,domain,title,kind) VALUES(?,?,?,?,?,?)",
                  [(snapshot_id, it.position, it.url, it.domain, it.title[:300], it.kind) for it in res.items])
    c.execute("UPDATE seo_snapshots SET status='done', raw=?, error='', done_at=? WHERE id=?",
              (res.raw[:400_000], time.time(), snapshot_id))
    for dom, (pos, url) in sp.positions_for(res.items, project_domains(c, snap["project_id"])).items():
        c.execute("INSERT INTO seo_positions(keyword_id,domain,date,engine,region,position,url) VALUES(?,?,?,?,?,?,?) "
                  "ON CONFLICT(keyword_id,domain,date,engine,region) DO UPDATE SET position=excluded.position, url=excluded.url",
                  (snap["keyword_id"], dom, snap["date"], snap["engine"], snap["region"], pos, url))


def recompute_positions(c: sqlite3.Connection, pid: int) -> int:
    """Пересчитать позиции из сохранённых выдач (после добавления конкурента)."""
    n = 0
    doms = project_domains(c, pid)
    for s in c.execute("SELECT s.* FROM seo_snapshots s JOIN seo_keywords k ON k.id=s.keyword_id "
                       "WHERE k.project_id=? AND s.status='done'", (pid,)).fetchall():
        items = [dict(r) for r in c.execute("SELECT * FROM seo_results WHERE snapshot_id=? ORDER BY position", (s["id"],))]
        for dom, (pos, url) in sp.positions_for(items, doms).items():
            c.execute("INSERT INTO seo_positions(keyword_id,domain,date,engine,region,position,url) VALUES(?,?,?,?,?,?,?) "
                      "ON CONFLICT(keyword_id,domain,date,engine,region) DO UPDATE SET position=excluded.position, url=excluded.url",
                      (s["keyword_id"], dom, s["date"], s["engine"], s["region"], pos, url))
        n += 1
    return n


# ---------- съём ----------
_locks: dict[int, asyncio.Lock] = {}
_bg_tasks: set = set()      # сильные ссылки на фоновые задачи (планировщик)


async def collect(path: Path, pid: int, mode: str | None = None, kind: str = "manual",
                  keyword_ids: list[int] | None = None, date: str | None = None, scope: str = "track",
                  regions: list[int] | None = None) -> dict[str, Any]:
    """Поставить съём выдачи по ключам проекта на дату (идемпотентно: что уже снято/в работе — пропускается).
    scope: track — отслеживаемые ключи (ежедневно), pool — кандидаты из подбора (для gap-анализа, по кнопке)."""
    lock = _locks.setdefault(pid, asyncio.Lock())
    if lock.locked():
        return {"ok": False, "error": "Съём по проекту уже идёт"}
    async with lock:
        with closing(connect(path)) as c:
            p = c.execute("SELECT * FROM seo_projects WHERE id=?", (pid,)).fetchone()
            if not p:
                raise HTTPException(status_code=404, detail="Проект не найден")
            st = get_settings(c, pid, reveal=True)
            mode = mode or st["mode"]
            date = date or today()
            minus = minus_words(c, pid)
            q = "SELECT * FROM seo_keywords WHERE project_id=? AND active=1 AND kind=?"
            kws = [k for k in c.execute(q, (pid, scope)).fetchall() if not is_minus(k["phrase"], minus)]
            if keyword_ids:
                kws = [k for k in kws if k["id"] in set(keyword_ids)]
            elif kind == "daily" and scope == "track" and st.get("smart_schedule"):
                n_all = len(kws)
                kws = smart_filter(c, p, kws)
                print(f"[seo] умный съём, проект {pid}: {len(kws)} из {n_all} ключей", flush=True)
            task = c.execute("INSERT INTO seo_tasks(project_id,kind,date,started_at,note) VALUES(?,?,?,?,?)",
                             (pid, kind if scope == "track" else "gap", date, time.time(), f"режим {mode}")).lastrowid
            c.commit()
            budget, spent = float(st["budget_rub"] or 0), month_spent(c, pid)   # бюджет — на проект
        sent = errors = skipped = 0
        cost = 0.0
        notes: list[str] = []
        for engine in engines_of(p):
            try:
                prov = make_provider(st, engine, mode)
            except sp.SerpError as exc:
                notes.append(f"{engine}: {exc}")
                errors += 1
                continue
            if getattr(prov, "deferred", False):
                h = now_msk().hour
                if not (DEFERRED_WINDOW[0] <= h < DEFERRED_WINDOW[1]):
                    notes.append("Отложенные запросы Search API принимаются только 00:00–06:00 МСК — "
                                 "съём пройдёт ночью по расписанию (или выберите синхронный режим)")
                    errors += 1
                    continue
            unit = price_of(st, prov.name) / 1000
            for region in (regions or regions_of(p)):
                for k in kws:
                    with closing(connect(path)) as c:
                        ex = c.execute("SELECT id, status FROM seo_snapshots WHERE keyword_id=? AND date=? AND engine=? "
                                       "AND region=? AND device='desktop'", (k["id"], date, engine, region)).fetchone()
                        if ex and ex["status"] in ("done", "pending"):
                            skipped += 1
                            continue
                        if budget > 0 and spent + cost + unit > budget:
                            notes.append(f"Бюджет {budget:g} ₽/мес исчерпан (потрачено {spent + cost:.2f} ₽) — съём остановлен")
                            errors += 1
                            break
                    try:
                        ticket, res = await prov.submit(k["phrase"], region, int(p["depth"]),
                                                        "mobile" if engine.endswith("_mobile") else "desktop")
                    except (sp.SerpError, httpx.HTTPError) as exc:
                        errors += 1
                        with closing(connect(path)) as c:
                            c.execute("INSERT INTO seo_snapshots(keyword_id,date,engine,region,device,provider,status,error,created_at) "
                                      "VALUES(?,?,?,?,'desktop',?,'error',?,?) ON CONFLICT(keyword_id,date,engine,region,device) "
                                      "DO UPDATE SET status='error', error=excluded.error",
                                      (k["id"], date, engine, region, prov.name, str(exc)[:500], time.time()))
                            c.commit()
                        if errors >= 5 and sent == 0:
                            notes.append(f"Остановлено после 5 ошибок подряд: {str(exc)[:200]}")
                            break
                        continue
                    cost += unit
                    sent += 1
                    with closing(connect(path)) as c:
                        sid = c.execute(
                            "INSERT INTO seo_snapshots(keyword_id,date,engine,region,device,provider,status,ticket,cost,created_at) "
                            "VALUES(?,?,?,?,'desktop',?,?,?,?,?) ON CONFLICT(keyword_id,date,engine,region,device) DO UPDATE SET "
                            "status=excluded.status, ticket=excluded.ticket, cost=seo_snapshots.cost+excluded.cost, "
                            "provider=excluded.provider, error='' RETURNING id",
                            (k["id"], date, engine, region, prov.name, "pending" if ticket else "done", ticket, unit,
                             time.time())).fetchone()[0]
                        if res is not None:
                            save_result(c, sid, res)
                        c.commit()
                    await asyncio.sleep(SUBMIT_PAUSE)
                else:
                    continue
                break
        with closing(connect(path)) as c:
            c.execute("UPDATE seo_tasks SET finished_at=?, requests=?, cost=?, errors=?, note=? WHERE id=?",
                      (time.time(), sent, round(cost, 2), errors, "; ".join(dict.fromkeys(notes))[:1000] or f"режим {mode}", task))
            c.commit()
        return {"ok": True, "task_id": task, "requests": sent, "skipped": skipped, "errors": errors,
                "cost": round(cost, 2), "notes": list(dict.fromkeys(notes))}


async def poll_pending(path: Path) -> int:
    """Забрать готовые отложенные выдачи."""
    with closing(connect(path)) as c:
        rows = c.execute("SELECT s.*, k.project_id FROM seo_snapshots s JOIN seo_keywords k ON k.id=s.keyword_id "
                         "WHERE s.status='pending' AND s.ticket IS NOT NULL ORDER BY s.id LIMIT 200").fetchall()
        settings = {pid: get_settings(c, pid, reveal=True) for pid in {r["project_id"] for r in rows}}
    done = 0
    for r in rows:
        if time.time() - r["created_at"] > OP_TTL_HOURS * 3600:
            with closing(connect(path)) as c:
                c.execute("UPDATE seo_snapshots SET status='expired', error='Результат не забран за 12 ч' WHERE id=?", (r["id"],))
                c.commit()
            continue
        try:
            prov = make_provider(settings[r["project_id"]], r["engine"], "deferred")
            res = await prov.fetch(r["ticket"])
        except (sp.SerpError, httpx.HTTPError) as exc:
            with closing(connect(path)) as c:
                c.execute("UPDATE seo_snapshots SET status='error', error=? WHERE id=?", (str(exc)[:500], r["id"]))
                c.commit()
            continue
        if res is None:
            continue
        with closing(connect(path)) as c:
            save_result(c, r["id"], res)
            c.commit()
        done += 1
        await asyncio.sleep(0.15)
    return done


# ---------- отчёты ----------
def positions_table(c: sqlite3.Connection, pid: int, engine: str, region: int, days: int, domain: str | None = None,
                    cluster: str = "", priority: str = "") -> dict[str, Any]:
    p = c.execute("SELECT * FROM seo_projects WHERE id=?", (pid,)).fetchone()
    if not p:
        raise HTTPException(status_code=404, detail="Проект не найден")
    domain = sp.norm_host(domain or p["domain"])
    dates = [r[0] for r in c.execute(
        "SELECT DISTINCT date FROM seo_positions sp JOIN seo_keywords k ON k.id=sp.keyword_id "
        "WHERE k.project_id=? AND sp.engine=? AND sp.region=? ORDER BY date DESC LIMIT ?", (pid, engine, region, days))][::-1]
    kws = c.execute("SELECT * FROM seo_keywords WHERE project_id=? AND kind='track' "
                    "ORDER BY priority, cluster, COALESCE(freq_exact,0) DESC, phrase", (pid,)).fetchall()
    pos: dict[tuple[int, str], tuple[int | None, str]] = {}
    if dates:
        marks = ",".join("?" * len(dates))
        for r in c.execute(f"SELECT keyword_id, date, position, url FROM seo_positions WHERE domain=? AND engine=? AND region=? "
                           f"AND date IN ({marks})", (domain, engine, region, *dates)):
            pos[(r["keyword_id"], r["date"])] = (r["position"], r["url"])
    rows = []
    for k in kws:
        if cluster and k["cluster"] != cluster or priority and k["priority"] != priority:
            continue
        cells = [pos.get((k["id"], d), (None, "")) for d in dates]
        have = [(d, x) for d, x in zip(dates, cells) if (k["id"], d) in pos]
        last = have[-1][1][0] if have else None
        prev = have[-2][1][0] if len(have) > 1 else None
        delta = None
        if have and len(have) > 1:
            a, b = (prev or 101), (last or 101)
            delta = a - b if (prev or last) else None
        urls = [x[1] for _, x in have if x[1]]
        rows.append({"id": k["id"], "phrase": k["phrase"], "cluster": k["cluster"], "priority": k["priority"],
                     "target_url": k["target_url"], "freq_exact": k["freq_exact"], "active": bool(k["active"]),
                     "positions": [x[0] for x in cells], "urls": [x[1] for x in cells], "last": last, "delta": delta,
                     "url": urls[-1] if urls else "", "url_changed": len({sp.url_key(u) for u in urls[-2:]}) > 1})
    return {"dates": dates, "domain": domain, "rows": rows}


def asof_window(c: sqlite3.Connection, pid: int) -> int:
    """Умный съём: позиция ключа, снятого не сегодня, переносится до 7 дней (иначе дни были бы «неполными»)."""
    return 7 if get_settings(c, pid).get("smart_schedule") else 0


def positions_asof(c: sqlite3.Connection, domain: str, engine: str, region: int, date: str, window: int = 0) -> dict[int, tuple[int | None, str]]:
    if not window:
        return {r["keyword_id"]: (r["position"], r["url"]) for r in c.execute(
            "SELECT keyword_id, position, url FROM seo_positions WHERE domain=? AND engine=? AND region=? AND date=?", (domain, engine, region, date))}
    d0 = (datetime.fromisoformat(date) - timedelta(days=window)).date().isoformat()
    out: dict[int, tuple[int | None, str]] = {}
    for r in c.execute("SELECT keyword_id, position, url FROM seo_positions WHERE domain=? AND engine=? AND region=? AND date BETWEEN ? AND ? "
                       "ORDER BY date", (domain, engine, region, d0, date)):
        out[r["keyword_id"]] = (r["position"], r["url"])
    return out


def smart_filter(c: sqlite3.Connection, p: sqlite3.Row, kws: list[sqlite3.Row]) -> list[sqlite3.Row]:
    """Какие ключи снимать сегодня в умном режиме: P1, «скачущие» (за 3 последних съёма позиция менялась больше чем на 1),
    не снимавшиеся 6+ дней. Остальные — раз в неделю."""
    region, cut = regions_of(p)[0], (now_msk().date() - timedelta(days=6)).isoformat()
    out = []
    for k in kws:
        if k["priority"] == "P1":
            out.append(k)
            continue
        last = c.execute("SELECT MAX(date) FROM seo_snapshots WHERE keyword_id=? AND status='done'", (k["id"],)).fetchone()[0]
        if not last or last < cut:
            out.append(k)
            continue
        hist = [r[0] or 101 for r in c.execute("SELECT position FROM seo_positions WHERE keyword_id=? AND domain=? AND engine='yandex' AND region=? "
                                                "ORDER BY date DESC LIMIT 3", (k["id"], p["domain"], region))]
        if len(hist) < 3 or max(hist) - min(hist) > 1:
            out.append(k)
    return out


def visibility_series(c: sqlite3.Connection, pid: int, engine: str, region: int, days: int) -> dict[str, Any]:
    doms = project_domains(c, pid)
    kws = {k["id"]: k for k in c.execute("SELECT id, freq_exact, active FROM seo_keywords WHERE project_id=? AND kind='track'", (pid,))}
    win = asof_window(c, pid)
    if win:   # умный съём: покрытие и позиции — с переносом последней известной позиции
        all_d = [r[0] for r in c.execute("SELECT DISTINCT sp.date FROM seo_positions sp JOIN seo_keywords k ON k.id=sp.keyword_id "
                                         "WHERE k.project_id=? AND k.kind='track' AND sp.engine=? AND sp.region=? ORDER BY sp.date DESC LIMIT ?",
                                         (pid, engine, region, days))][::-1]
        cov = {d: len([x for x in positions_asof(c, doms[0], engine, region, d, win) if x in kws]) for d in all_d}
        full = max(cov.values(), default=0)
        dates = [d for d in all_d if cov[d] >= 0.8 * full]
        series = []
        for dm in doms:
            pts = [sp.visibility([(pos, kws[kid]["freq_exact"]) for kid, (pos, _) in positions_asof(c, dm, engine, region, d, win).items()
                                  if kid in kws]) for d in dates]
            series.append({"domain": dm, "points": pts, "last": pts[-1] if pts else sp.visibility([])})
        return {"dates": dates, "series": series}
    cover = c.execute(
        "SELECT sp.date, COUNT(DISTINCT sp.keyword_id) n FROM seo_positions sp JOIN seo_keywords k ON k.id=sp.keyword_id "
        "WHERE k.project_id=? AND k.kind='track' AND sp.engine=? AND sp.region=? GROUP BY sp.date ORDER BY sp.date DESC LIMIT ?",
        (pid, engine, region, days)).fetchall()
    # видимость сравнима только по одному набору ключей: дни, где снято < 80 % ключей (частичный или пробный съём), не берём
    full = max((r["n"] for r in cover), default=0)
    dates = [r["date"] for r in cover if r["n"] >= 0.8 * full][::-1]
    series = []
    for d in doms:
        pts = []
        for date in dates:
            rows = [(r["position"], kws[r["keyword_id"]]["freq_exact"]) for r in c.execute(
                "SELECT keyword_id, position FROM seo_positions WHERE domain=? AND engine=? AND region=? AND date=?",
                (d, engine, region, date)) if r["keyword_id"] in kws]
            pts.append(sp.visibility(rows))
        series.append({"domain": d, "points": pts, "last": pts[-1] if pts else sp.visibility([])})
    return {"dates": dates, "series": series}


def keyword_card(c: sqlite3.Connection, pid: int, kid: int, engine: str, region: int) -> dict[str, Any]:
    k = c.execute("SELECT * FROM seo_keywords WHERE id=? AND project_id=?", (kid, pid)).fetchone()
    if not k:
        raise HTTPException(status_code=404, detail="Ключ не найден")
    doms = project_domains(c, pid)
    hist = {d: [] for d in doms}
    for r in c.execute("SELECT * FROM seo_positions WHERE keyword_id=? AND engine=? AND region=? ORDER BY date", (kid, engine, region)):
        if r["domain"] in hist:
            hist[r["domain"]].append({"date": r["date"], "position": r["position"], "url": r["url"]})
    ours = hist.get(doms[0], []) if doms else []
    changes = []
    prev_url = None
    for h in ours:
        if h["url"] and prev_url and sp.url_key(h["url"]) != sp.url_key(prev_url):
            changes.append({"date": h["date"], "from": prev_url, "to": h["url"]})
        prev_url = h["url"] or prev_url
    snaps = []
    for s in c.execute("SELECT id, date, provider, status, error FROM seo_snapshots WHERE keyword_id=? AND engine=? AND region=? "
                       "ORDER BY date DESC LIMIT 30", (kid, engine, region)):
        items = [dict(r) for r in c.execute("SELECT position, url, domain, title FROM seo_results WHERE snapshot_id=? ORDER BY position",
                                            (s["id"],))]
        snaps.append({**dict(s), "items": items})
    kd = dict(k)
    kd["tags"] = json.loads(kd["tags"] or "[]")
    return {"keyword": kd, "domains": doms, "history": hist, "url_changes": changes, "snapshots": snaps,
            "cannibalization": len({sp.url_key(h["url"]) for h in ours if h["url"]}) > 1}


# ---------- алерты ----------
def build_alerts(c: sqlite3.Connection, pid: int, date: str) -> list[str]:
    p = c.execute("SELECT * FROM seo_projects WHERE id=?", (pid,)).fetchone()
    st = get_settings(c, pid)
    drop = int(st.get("alert_drop") or 3)
    out = []
    for engine in engines_of(p):
        for region in regions_of(p):
            prev = c.execute("SELECT MAX(sp.date) FROM seo_positions sp JOIN seo_keywords k ON k.id=sp.keyword_id "
                             "WHERE k.project_id=? AND sp.engine=? AND sp.region=? AND sp.date<?", (pid, engine, region, date)).fetchone()[0]
            if not prev:
                continue
            q = ("SELECT k.phrase, k.priority, a.position np, a.url nu, b.position op, b.url ou FROM seo_keywords k "
                 "JOIN seo_positions a ON a.keyword_id=k.id AND a.domain=? AND a.engine=? AND a.region=? AND a.date=? "
                 "JOIN seo_positions b ON b.keyword_id=k.id AND b.domain=? AND b.engine=? AND b.region=? AND b.date=? "
                 "WHERE k.project_id=? AND k.kind='track'")
            tag = f"{'Я' if engine == 'yandex' else 'G'}·{region}"
            for r in c.execute(q, (p["domain"], engine, region, date, p["domain"], engine, region, prev, pid)):
                np_, op = r["np"], r["op"]
                if op and op <= 10 and (np_ is None or np_ > 10):
                    out.append(f"⛔ [{tag}] «{r['phrase']}» вышел из ТОП-10: {op} → {np_ or 'нет в ТОП'}")
                elif r["priority"] == "P1" and op and np_ and np_ - op >= drop:
                    out.append(f"📉 [{tag}] P1 «{r['phrase']}»: {op} → {np_} (−{np_ - op})")
                if r["nu"] and r["ou"] and sp.url_key(r["nu"]) != sp.url_key(r["ou"]):
                    out.append(f"🔀 [{tag}] «{r['phrase']}»: сменилась релевантная страница\n   {r['ou']} → {r['nu']}")
    return out


async def send_telegram(token: str, chat: str, text: str) -> None:
    base = (os.environ.get("PLANNER_TG_API_BASE") or "https://api.telegram.org").rstrip("/")
    relay = os.environ.get("PLANNER_TG_RELAY_TOKEN", "")
    async with httpx.AsyncClient(timeout=30) as cl:
        for i in range(0, len(text), 3800):
            r = await cl.post(f"{base}/bot{token}/sendMessage", data={"chat_id": chat, "text": text[i:i + 3800]},
                              headers={"X-Relay-Token": relay} if relay else {})
            if not (r.json() if r.headers.get("content-type", "").startswith("application/json") else {}).get("ok"):
                raise RuntimeError(f"Telegram: HTTP {r.status_code} {r.text[:200]}")


async def maybe_alert(path: Path, pid: int, date: str, notify: Callable | None) -> bool:
    """Когда все выдачи проекта за дату готовы — один раз отправить алерты."""
    with closing(connect(path)) as c:
        if c.execute("SELECT 1 FROM seo_alerts WHERE project_id=? AND date=?", (pid, date)).fetchone():
            return False
        pend = c.execute("SELECT COUNT(*) FROM seo_snapshots s JOIN seo_keywords k ON k.id=s.keyword_id "
                         "WHERE k.project_id=? AND s.date=? AND s.status='pending'", (pid, date)).fetchone()[0]
        done = c.execute("SELECT COUNT(*) FROM seo_snapshots s JOIN seo_keywords k ON k.id=s.keyword_id "
                         "WHERE k.project_id=? AND s.date=? AND s.status='done' AND s.provider!='import'", (pid, date)).fetchone()[0]
        running = c.execute("SELECT COUNT(*) FROM seo_tasks WHERE project_id=? AND date=? AND kind IN ('daily','manual') "
                            "AND finished_at IS NULL AND started_at>?", (pid, date, time.time() - 6 * 3600)).fetchone()[0]
        if pend or not done or running:   # синхронный съём ещё идёт — алерты посчитаем по полной выдаче (2026-12-02)
            return False
        lines = build_alerts(c, pid, date)
        p = c.execute("SELECT * FROM seo_projects WHERE id=?", (pid,)).fetchone()
        st = get_settings(c, pid, reveal=True)
        text = f"SEO · {p['domain']} · {date}\n" + ("\n".join(lines) if lines else "")
        c.execute("INSERT INTO seo_alerts(project_id,date,sent_at,text) VALUES(?,?,?,?)", (pid, date, time.time(), text))
        c.commit()
    if not lines:
        return True
    if st["tg_bot_token"] and st["tg_chat"]:
        try:
            await send_telegram(st["tg_bot_token"], st["tg_chat"], text)
        except Exception as exc:  # noqa: BLE001
            print(f"[seo] telegram: {exc}", flush=True)
    if notify and p["created_by"]:
        try:
            notify(int(p["created_by"]), f"SEO: изменения позиций {p['domain']}", f"{len(lines)} событий за {date}", "#/seo/positions")
        except Exception as exc:  # noqa: BLE001
            print(f"[seo] notify: {exc}", flush=True)
    return True


# ---------- импорт / экспорт ----------
def _xlsx_sheets(data: bytes) -> dict[str, list[list[Any]]]:
    import openpyxl
    wb = openpyxl.load_workbook(io.BytesIO(data), read_only=True, data_only=True)
    return {ws.title: [list(r) for r in ws.iter_rows(values_only=True)] for ws in wb.worksheets}


def _generic_rows(rows: list[list[Any]]) -> list[dict[str, Any]]:
    """Таблица с шапкой: запрос, кластер, целевой URL, приоритет (+ частоты, если есть)."""
    if not rows:
        return []
    head = [norm_phrase(h) for h in rows[0]]

    def col(*names: str) -> int | None:
        for i, h in enumerate(head):
            if any(n in h for n in names):
                return i
        return None
    ci = {"phrase": col("запрос", "ключ", "фраза", "keyword", "query"), "cluster": col("кластер", "cluster"),
          "url": col("url", "страниц"), "priority": col("приоритет", "priority"),
          "exact": col("точн", "!", "exact"), "phrase_f": col("фразов", "кавычк", "phrase"), "broad": col("широк", "частота", "broad")}
    if ci["phrase"] is None:
        ci["phrase"] = 0
    out = []
    for r in rows[1:]:
        g = lambda key: r[ci[key]] if ci[key] is not None and ci[key] < len(r) else None  # noqa: E731
        ph = norm_phrase(g("phrase"))
        if ph:
            out.append({"phrase": ph, "cluster": str(g("cluster") or "").strip(), "target_url": str(g("url") or "").strip(),
                        "priority": prio(g("priority")) if g("priority") else "", "freq_exact": to_int(g("exact")),
                        "freq_phrase": to_int(g("phrase_f")), "freq_broad": to_int(g("broad"))})
    return out


def parse_import(filename: str, data: bytes) -> dict[str, Any]:
    """CSV/XLSX → {keywords, clusters, minus, serp}. Формат lassox-seo-yadro.xlsx определяется по листу «Ключи»."""
    name = filename.lower()
    if name.endswith(".csv"):
        text = data.decode("utf-8-sig", "replace")
        dialect = csv.Sniffer().sniff(text[:2000], delimiters=";,\t") if text.strip() else csv.excel
        return {"keywords": _generic_rows(list(csv.reader(io.StringIO(text), dialect))), "clusters": [], "minus": [], "serp": []}
    sheets = _xlsx_sheets(data)
    if "Ключи" not in sheets:
        first = next(iter(sheets.values()), [])
        return {"keywords": _generic_rows(first), "clusters": [], "minus": [], "serp": []}
    clusters = []
    for r in sheets.get("Сводка", []):
        code = str(r[0] or "").strip() if r else ""
        if re.fullmatch(r"[A-ZА-Я]\d{1,3}", code):
            final = r[14] if len(r) > 14 else None
            clusters.append({"code": code, "name": str(r[1] or "").strip(), "url": str(r[2] or "").strip(),
                             "priority": prio(final, prio(r[4] if len(r) > 4 else None))})
    cl = {x["code"]: x for x in clusters}
    keywords = []
    for r in sheets["Ключи"][1:]:
        r = list(r) + [None] * 12
        ph = norm_phrase(r[0])
        code = str(r[2] or "").strip()
        # примечания внизу листа («вывод: …», «источник: …») — не ключи: у ключа есть кластер или частота
        if not ph or len(ph) > 120 or (not code and to_int(r[1]) is None and to_int(r[7]) is None):
            continue
        tags = [t for t in (str(r[3] or "").strip(), str(r[5] or "").strip()) if t]
        keywords.append({"phrase": ph, "cluster": code, "target_url": cl.get(code, {}).get("url", ""),
                         "priority": cl.get(code, {}).get("priority", "P2"), "freq_broad": to_int(r[1]),
                         "freq_exact": to_int(r[7]), "freq_phrase": to_int(r[8]), "tags": tags})
    minus = []
    for r in sheets.get("Минус-слова", [])[1:]:
        if r and r[0]:
            for w in str(r[0]).split(","):
                if norm_phrase(w):
                    minus.append({"word": norm_phrase(w), "reason": str(r[1] or "").strip() if len(r) > 1 else ""})
    serp = []
    for r in sheets.get("ТОП-10 Яндекса", [])[1:]:
        r = list(r) + [None] * 6
        if norm_phrase(r[1]) and to_int(r[2]) and r[3]:
            url = str(r[3]).strip()
            serp.append({"phrase": norm_phrase(r[1]), "position": to_int(r[2]),
                         "url": url if "//" in url else "https://" + url, "title": str(r[4] or "").strip()})
    return {"keywords": keywords, "clusters": clusters, "minus": minus, "serp": serp}


def apply_import(c: sqlite3.Connection, pid: int, parsed: dict[str, Any], serp_date: str = "", serp_region: int = 213,
                 kind: str = "track", source: str = "") -> dict[str, int]:
    """kind=track — ключ отслеживается (кандидат из пула переводится в отслеживаемые); kind=pool — только в пул."""
    n = {"keywords": 0, "updated": 0, "clusters": 0, "minus": 0, "serp": 0}
    for cl in parsed.get("clusters", []):
        c.execute("INSERT INTO seo_clusters(project_id,code,name,url,priority) VALUES(?,?,?,?,?) ON CONFLICT(project_id,code) "
                  "DO UPDATE SET name=excluded.name, url=excluded.url, priority=excluded.priority",
                  (pid, cl["code"], cl["name"], cl["url"], cl["priority"]))
        n["clusters"] += 1
    for k in parsed.get("keywords", []):
        ex = c.execute("SELECT id FROM seo_keywords WHERE project_id=? AND phrase=?", (pid, k["phrase"])).fetchone()
        vals = (k.get("cluster") or "", k.get("target_url") or "", k.get("priority") or "P2",
                json.dumps(k.get("tags") or [], ensure_ascii=False), k.get("freq_broad"), k.get("freq_phrase"), k.get("freq_exact"))
        if ex:
            c.execute("UPDATE seo_keywords SET cluster=COALESCE(NULLIF(?,''),cluster), target_url=COALESCE(NULLIF(?,''),target_url), "
                      "priority=COALESCE(NULLIF(?,''),priority), tags=?, freq_broad=COALESCE(?,freq_broad), "
                      "freq_phrase=COALESCE(?,freq_phrase), freq_exact=COALESCE(?,freq_exact) WHERE id=?", (*vals, ex["id"]))
            if kind == "track":
                c.execute("UPDATE seo_keywords SET kind='track' WHERE id=?", (ex["id"],))
            kid = ex["id"]
            n["updated"] += 1
        else:
            kid = c.execute("INSERT INTO seo_keywords(project_id,phrase,cluster,target_url,priority,tags,freq_broad,freq_phrase,"
                            "freq_exact,created_at,kind,source) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                            (pid, k["phrase"], *vals, time.time(), kind, k.get("source") or source)).lastrowid
            n["keywords"] += 1
        if any(k.get(x) is not None for x in ("freq_broad", "freq_phrase", "freq_exact")):
            c.execute("INSERT OR REPLACE INTO seo_frequency(keyword_id,date,region,broad,phrase,exact,source) VALUES(?,?,?,?,?,?,?)",
                      (kid, today(), 225, k.get("freq_broad"), k.get("freq_phrase"), k.get("freq_exact"), "import"))
    for m in parsed.get("minus", []):
        c.execute("INSERT OR IGNORE INTO seo_minus(project_id,word,reason) VALUES(?,?,?)", (pid, m["word"], m["reason"]))
        n["minus"] += 1
    if serp_date and parsed.get("serp"):
        by_phrase: dict[str, list[dict]] = {}
        for s in parsed["serp"]:
            by_phrase.setdefault(s["phrase"], []).append(s)
        for phrase, items in by_phrase.items():
            k = c.execute("SELECT id FROM seo_keywords WHERE project_id=? AND phrase=?", (pid, phrase)).fetchone()
            if not k:
                continue
            ex = c.execute("SELECT id FROM seo_snapshots WHERE keyword_id=? AND date=? AND engine='yandex' AND region=? "
                           "AND device='desktop'", (k["id"], serp_date, serp_region)).fetchone()
            if ex:
                continue
            sid = c.execute("INSERT INTO seo_snapshots(keyword_id,date,engine,region,device,provider,status,created_at) "
                            "VALUES(?,?,'yandex',?,'desktop','import','done',?)", (k["id"], serp_date, serp_region, time.time())).lastrowid
            res = sp.SerpResult(items=[sp.SerpItem(position=s["position"], url=s["url"], domain=sp.norm_host(s["url"]),
                                                   title=s["title"]) for s in sorted(items, key=lambda x: x["position"])],
                                raw="import: лист «ТОП-10 Яндекса»")
            save_result(c, sid, res)
            n["serp"] += 1
    return n


def disposition(filename: str) -> dict[str, str]:
    """Content-Disposition для любого имени (кириллица — по RFC 5987, ASCII-запасное имя рядом)."""
    from urllib.parse import quote
    ascii_name = re.sub(r"[^A-Za-z0-9._-]+", "-", filename).strip("-") or "export"
    return {"Content-Disposition": f"attachment; filename=\"{ascii_name}\"; filename*=UTF-8''{quote(filename)}"}


def export_bytes(rows: list[list[Any]], fmt: str, sheet: str = "Lasso SEO") -> tuple[bytes, str, str]:
    if fmt == "csv":
        buf = io.StringIO()
        csv.writer(buf, delimiter=";").writerows(rows)
        return ("﻿" + buf.getvalue()).encode("utf-8"), "text/csv; charset=utf-8", "csv"
    import openpyxl
    from openpyxl.styles import Font
    from openpyxl.utils import get_column_letter
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = sheet[:31]
    for r in rows:
        ws.append(r)
    for cell in ws[1]:
        cell.font = Font(bold=True)
    ws.freeze_panes = "A2"
    for i, col in enumerate(ws.columns, 1):
        width = max((len(str(c.value)) for c in col if c.value is not None), default=8)
        ws.column_dimensions[get_column_letter(i)].width = min(max(8, width + 2), 60)
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue(), "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", "xlsx"


# ---------- API ----------
class ProjectIn(BaseModel):
    name: str = Field(min_length=1, max_length=120)
    domain: str = Field(min_length=3, max_length=255)
    regions: str = Field(default="213,225", max_length=200)
    engines: str = Field(default="yandex", max_length=40)
    depth: int = Field(default=10, ge=10, le=100)


class CompetitorIn(BaseModel):
    domain: str = Field(min_length=3, max_length=255)
    note: str = Field(default="", max_length=300)


class KeywordIn(BaseModel):
    phrase: str = Field(min_length=1, max_length=400)
    cluster: str = Field(default="", max_length=40)
    target_url: str = Field(default="", max_length=500)
    priority: str = Field(default="P2", pattern="^P[123]$")
    tags: list[str] = Field(default_factory=list, max_length=20)
    freq_exact: int | None = None
    freq_phrase: int | None = None
    freq_broad: int | None = None
    active: bool = True


class KeywordsBulkIn(BaseModel):
    phrases: str = Field(min_length=1, max_length=200_000)
    cluster: str = Field(default="", max_length=40)
    priority: str = Field(default="P2", pattern="^P[123]$")


class ImportIn(BaseModel):
    filename: str = Field(min_length=3, max_length=200)
    data_base64: str = Field(min_length=4, max_length=40_000_000)
    import_serp_date: str = Field(default="", max_length=10)     # дата снимка листа «ТОП-10 Яндекса» (YYYY-MM-DD)
    import_serp_region: int = 213


class RunIn(BaseModel):
    mode: str = Field(default="", pattern="^(|deferred|sync)$")
    keyword_ids: list[int] = Field(default_factory=list, max_length=5000)


def build_router(principal_dep: Callable, require_user: Callable, data_dir: Path,
                 notify: Callable[[int, str, str, str], None] | None = None) -> APIRouter:
    path = db_file(data_dir)
    init_db(path)
    router = APIRouter(prefix="/api/v1/seo")

    def user(p: dict) -> int:
        return require_user(p)

    def editor(p: dict) -> int:
        uid = require_user(p)
        if p.get("role") not in EDIT_ROLES:
            raise HTTPException(status_code=403, detail="Менять настройки SEO могут администраторы; у вас доступ на просмотр")
        return uid

    def proj(c: sqlite3.Connection, pid: int) -> sqlite3.Row:
        p = c.execute("SELECT * FROM seo_projects WHERE id=?", (pid,)).fetchone()
        if not p:
            raise HTTPException(status_code=404, detail="Проект не найден")
        return p

    def project_out(c: sqlite3.Connection, p: sqlite3.Row) -> dict[str, Any]:
        d = dict(p)
        d["keywords"] = c.execute("SELECT COUNT(*) FROM seo_keywords WHERE project_id=? AND kind='track'", (p["id"],)).fetchone()[0]
        d["pool"] = c.execute("SELECT COUNT(*) FROM seo_keywords WHERE project_id=? AND kind='pool'", (p["id"],)).fetchone()[0]
        d["competitors"] = [dict(r) for r in c.execute("SELECT * FROM seo_competitors WHERE project_id=? ORDER BY id", (p["id"],))]
        d["clusters"] = [dict(r) for r in c.execute("SELECT * FROM seo_clusters WHERE project_id=? ORDER BY code", (p["id"],))]
        d["last_date"] = c.execute("SELECT MAX(sp.date) FROM seo_positions sp JOIN seo_keywords k ON k.id=sp.keyword_id "
                                   "WHERE k.project_id=?", (p["id"],)).fetchone()[0]
        return d

    # --- проекты
    @router.get("/projects")
    def list_projects(principal: dict = Depends(principal_dep)):
        user(principal)
        with closing(connect(path)) as c:
            return {"projects": [project_out(c, p) for p in c.execute("SELECT * FROM seo_projects ORDER BY id")],
                    "can_edit": principal.get("role") in EDIT_ROLES}

    @router.post("/projects")
    def create_project(body: ProjectIn, principal: dict = Depends(principal_dep)):
        uid = editor(principal)
        with closing(connect(path)) as c:
            pid = c.execute("INSERT INTO seo_projects(name,domain,regions,engines,depth,created_by,created_at) VALUES(?,?,?,?,?,?,?)",
                            (body.name.strip(), norm_domain(body.domain), body.regions, body.engines, body.depth, uid, time.time())).lastrowid
            c.commit()
            return project_out(c, proj(c, pid))

    @router.put("/projects/{pid}")
    def update_project(pid: int, body: ProjectIn, principal: dict = Depends(principal_dep)):
        editor(principal)
        with closing(connect(path)) as c:
            proj(c, pid)
            c.execute("UPDATE seo_projects SET name=?, domain=?, regions=?, engines=?, depth=? WHERE id=?",
                      (body.name.strip(), norm_domain(body.domain), body.regions, body.engines, body.depth, pid))
            c.commit()
            return project_out(c, proj(c, pid))

    @router.delete("/projects/{pid}")
    def delete_project(pid: int, principal: dict = Depends(principal_dep)):
        editor(principal)
        with closing(connect(path)) as c:
            proj(c, pid)
            c.execute("DELETE FROM seo_projects WHERE id=?", (pid,))
            c.execute("DELETE FROM seo_settings WHERE project_id=?", (pid,))
            c.commit()
        return {"deleted": True}

    # --- конкуренты
    @router.post("/projects/{pid}/competitors")
    def add_competitor(pid: int, body: CompetitorIn, principal: dict = Depends(principal_dep)):
        editor(principal)
        with closing(connect(path)) as c:
            proj(c, pid)
            doms = [norm_domain(x) for x in re.split(r"[\s,;]+", body.domain) if x.strip()]
            for d in doms:
                c.execute("INSERT OR IGNORE INTO seo_competitors(project_id,domain,note) VALUES(?,?,?)", (pid, d, body.note))
            recompute_positions(c, pid)
            c.commit()
            return project_out(c, proj(c, pid))

    @router.delete("/projects/{pid}/competitors/{cid}")
    def del_competitor(pid: int, cid: int, principal: dict = Depends(principal_dep)):
        editor(principal)
        with closing(connect(path)) as c:
            row = c.execute("SELECT domain FROM seo_competitors WHERE id=? AND project_id=?", (cid, pid)).fetchone()
            if row:
                c.execute("DELETE FROM seo_competitors WHERE id=?", (cid,))
                c.execute("DELETE FROM seo_positions WHERE domain=? AND keyword_id IN (SELECT id FROM seo_keywords WHERE project_id=?)",
                          (row["domain"], pid))
                c.commit()
            return project_out(c, proj(c, pid))

    # --- ключи
    @router.get("/projects/{pid}/keywords")
    def list_keywords(pid: int, principal: dict = Depends(principal_dep)):
        user(principal)
        with closing(connect(path)) as c:
            proj(c, pid)
            minus = minus_words(c, pid)
            rows = []
            for k in c.execute("SELECT * FROM seo_keywords WHERE project_id=? AND kind='track' "
                               "ORDER BY cluster, COALESCE(freq_exact,0) DESC", (pid,)):
                d = dict(k)
                d["tags"] = json.loads(d["tags"] or "[]")
                d["minus_hit"] = is_minus(k["phrase"], minus)
                rows.append(d)
            return {"keywords": rows, "minus": [dict(r) for r in c.execute("SELECT * FROM seo_minus WHERE project_id=? ORDER BY word", (pid,))]}

    @router.post("/projects/{pid}/keywords")
    def add_keywords(pid: int, body: KeywordsBulkIn, principal: dict = Depends(principal_dep)):
        editor(principal)
        with closing(connect(path)) as c:
            proj(c, pid)
            ks = [{"phrase": norm_phrase(x), "cluster": body.cluster, "priority": body.priority}
                  for x in body.phrases.splitlines() if norm_phrase(x)]
            n = apply_import(c, pid, {"keywords": ks})
            c.commit()
        return n

    @router.put("/projects/{pid}/keywords/{kid}")
    def update_keyword(pid: int, kid: int, body: KeywordIn, principal: dict = Depends(principal_dep)):
        editor(principal)
        with closing(connect(path)) as c:
            if not c.execute("SELECT 1 FROM seo_keywords WHERE id=? AND project_id=?", (kid, pid)).fetchone():
                raise HTTPException(status_code=404, detail="Ключ не найден")
            c.execute("UPDATE seo_keywords SET phrase=?, cluster=?, target_url=?, priority=?, tags=?, freq_exact=?, freq_phrase=?, "
                      "freq_broad=?, active=? WHERE id=?",
                      (norm_phrase(body.phrase), body.cluster, body.target_url, body.priority, json.dumps(body.tags, ensure_ascii=False),
                       body.freq_exact, body.freq_phrase, body.freq_broad, int(body.active), kid))
            c.commit()
        return {"ok": True}

    @router.delete("/projects/{pid}/keywords/{kid}")
    def delete_keyword(pid: int, kid: int, principal: dict = Depends(principal_dep)):
        editor(principal)
        with closing(connect(path)) as c:
            c.execute("DELETE FROM seo_keywords WHERE id=? AND project_id=?", (kid, pid))
            c.commit()
        return {"deleted": True}

    @router.post("/projects/{pid}/import")
    def import_file(pid: int, body: ImportIn, principal: dict = Depends(principal_dep)):
        editor(principal)
        try:
            data = base64.b64decode(body.data_base64.split(",")[-1])
            parsed = parse_import(body.filename, data)
        except HTTPException:
            raise
        except Exception as exc:  # noqa: BLE001
            raise HTTPException(status_code=422, detail=f"Не удалось прочитать файл: {exc}") from exc
        if not parsed["keywords"]:
            raise HTTPException(status_code=422, detail="В файле не нашлось ключей (нужна колонка «запрос»)")
        with closing(connect(path)) as c:
            proj(c, pid)
            n = apply_import(c, pid, parsed, body.import_serp_date, body.import_serp_region)
            c.commit()
        return {**n, "found": {k: len(v) for k, v in parsed.items()}}

    # --- отчёты
    @router.get("/projects/{pid}/positions")
    def get_positions(pid: int, engine: str = "yandex", region: int = 213, days: int = 14, domain: str = "",
                      cluster: str = "", priority: str = "", principal: dict = Depends(principal_dep)):
        user(principal)
        with closing(connect(path)) as c:
            return positions_table(c, pid, engine, region, max(1, min(days, 120)), domain or None, cluster, priority)

    @router.get("/projects/{pid}/visibility")
    def get_visibility(pid: int, engine: str = "yandex", region: int = 213, days: int = 30, principal: dict = Depends(principal_dep)):
        user(principal)
        with closing(connect(path)) as c:
            proj(c, pid)
            return visibility_series(c, pid, engine, region, max(1, min(days, 365)))

    @router.get("/projects/{pid}/keywords/{kid}/card")
    def get_card(pid: int, kid: int, engine: str = "yandex", region: int = 213, principal: dict = Depends(principal_dep)):
        user(principal)
        with closing(connect(path)) as c:
            return keyword_card(c, pid, kid, engine, region)

    @router.get("/projects/{pid}/export")
    def export(pid: int, view: str = "positions", fmt: str = "xlsx", engine: str = "yandex", region: int = 213, days: int = 30,
               principal: dict = Depends(principal_dep)):
        user(principal)
        with closing(connect(path)) as c:
            p = proj(c, pid)
            if view == "positions":
                t = positions_table(c, pid, engine, region, max(1, min(days, 120)))
                rows = [["Запрос", "Кластер", "Приоритет", "Точная частота", *t["dates"], "Изменение", "URL"]]
                rows += [[r["phrase"], r["cluster"], r["priority"], r["freq_exact"], *[x if x else "—" for x in r["positions"]],
                          r["delta"], r["url"]] for r in t["rows"]]
            elif view == "visibility":
                v = visibility_series(c, pid, engine, region, max(1, min(days, 365)))
                rows = [["Домен", "Дата", "ТОП-3, %", "ТОП-10, %", "Видимость, %"]]
                for s in v["series"]:
                    rows += [[s["domain"], d, pt["top3"], pt["top10"], pt["weighted"]] for d, pt in zip(v["dates"], s["points"])]
            elif view == "keywords":
                rows = [["Запрос", "Кластер", "Целевой URL", "Приоритет", "Широкая", "Фразовая", "Точная", "Теги", "Активен"]]
                rows += [[k["phrase"], k["cluster"], k["target_url"], k["priority"], k["freq_broad"], k["freq_phrase"], k["freq_exact"],
                          ", ".join(json.loads(k["tags"] or "[]")), "да" if k["active"] else "нет"]
                         for k in c.execute("SELECT * FROM seo_keywords WHERE project_id=? ORDER BY cluster, phrase", (pid,))]
            elif view == "tasks":
                rows = [["Начало", "Тип", "Дата съёма", "Запросов", "Расход, ₽", "Ошибок", "Заметка"]]
                rows += [[datetime.fromtimestamp(t["started_at"], MSK).strftime("%Y-%m-%d %H:%M"), t["kind"], t["date"], t["requests"],
                          t["cost"], t["errors"], t["note"]]
                         for t in c.execute("SELECT * FROM seo_tasks WHERE project_id=? ORDER BY id DESC", (pid,))]
            else:
                raise HTTPException(status_code=422, detail="view: positions | visibility | keywords | tasks")
        body, ctype, ext = export_bytes(rows, "csv" if fmt == "csv" else "xlsx", view)
        fname = f"seo-{p['domain']}-{view}-{today()}.{ext}"
        return Response(body, media_type=ctype, headers=disposition(fname))

    # --- настройки, съём, журнал
    @router.get("/projects/{pid}/settings")
    def get_proj_settings(pid: int, principal: dict = Depends(principal_dep)):
        user(principal)
        with closing(connect(path)) as c:
            proj(c, pid)
            st = get_settings(c, pid)
            return {"settings": st, "spent_month": month_spent(c), "spent_month_project": month_spent(c, pid),
                    "prices_source": "yandex.cloud/ru/docs/search-api/pricing; xmlriver — сверить на xmlriver.com"}

    @router.put("/projects/{pid}/settings")
    def put_proj_settings(pid: int, body: dict, principal: dict = Depends(principal_dep)):
        editor(principal)
        with closing(connect(path)) as c:
            proj(c, pid)
            try:
                put_settings(c, pid, body)
            except (TypeError, ValueError) as exc:
                raise HTTPException(status_code=422, detail=f"Неверное значение настройки: {exc}") from exc
            c.commit()
            return {"settings": get_settings(c, pid)}

    @router.post("/projects/{pid}/run")
    async def run_now(pid: int, body: RunIn, principal: dict = Depends(principal_dep)):
        """Съём сейчас — в фоне (синхронный съём сотни ключей дольше HTTP-таймаута); ход — в /tasks."""
        editor(principal)
        with closing(connect(path)) as c:
            proj(c, pid)
        lock = _locks.get(pid)
        if lock and lock.locked():
            raise HTTPException(status_code=409, detail="Съём по проекту уже идёт")

        async def job() -> None:
            try:
                res = await collect(path, pid, body.mode or None, "manual", body.keyword_ids or None)
                if res.get("ok"):
                    await maybe_alert(path, pid, today(), notify)
            except Exception as exc:  # noqa: BLE001
                print(f"[seo] съём {pid}: {type(exc).__name__}: {exc}", flush=True)
        asyncio.get_event_loop().create_task(job())
        return {"started": True}

    @router.get("/projects/{pid}/tasks")
    def get_tasks(pid: int, principal: dict = Depends(principal_dep)):
        user(principal)
        with closing(connect(path)) as c:
            proj(c, pid)
            st = get_settings(c, pid)
            pending = c.execute("SELECT COUNT(*) FROM seo_snapshots s JOIN seo_keywords k ON k.id=s.keyword_id "
                                "WHERE k.project_id=? AND s.status='pending'", (pid,)).fetchone()[0]
            errs = [dict(r) for r in c.execute(
                "SELECT s.date, s.engine, s.region, s.error, k.phrase FROM seo_snapshots s JOIN seo_keywords k ON k.id=s.keyword_id "
                "WHERE k.project_id=? AND s.status IN ('error','expired') ORDER BY s.id DESC LIMIT 30", (pid,))]
            return {"tasks": [dict(r) for r in c.execute("SELECT * FROM seo_tasks WHERE project_id=? ORDER BY id DESC LIMIT 100", (pid,))],
                    "pending": pending, "errors": errs, "spent_month": month_spent(c, pid), "budget": st["budget_rub"],
                    "alerts": [dict(r) for r in c.execute("SELECT * FROM seo_alerts WHERE project_id=? ORDER BY date DESC LIMIT 20", (pid,))]}

    @router.get("/projects/{pid}/snapshots/{sid}")
    def get_snapshot(pid: int, sid: int, principal: dict = Depends(principal_dep)):
        user(principal)
        with closing(connect(path)) as c:
            s = c.execute("SELECT s.* FROM seo_snapshots s JOIN seo_keywords k ON k.id=s.keyword_id WHERE s.id=? AND k.project_id=?",
                          (sid, pid)).fetchone()
            if not s:
                raise HTTPException(status_code=404, detail="Снимок не найден")
            return {**{k: s[k] for k in s.keys() if k != "raw"},
                    "items": [dict(r) for r in c.execute("SELECT * FROM seo_results WHERE snapshot_id=? ORDER BY position", (sid,))]}

    # этап 2: подбор запросов, gap-анализ, кластеризация, анализ ТОП и ТЗ (app/seo_semantics.py)
    from . import seo_semantics
    seo_semantics.register(router, path, principal_dep, user, editor, proj)
    # этап 3: ссылочный профиль (app/seo_links.py)
    from . import seo_links
    seo_links.register(router, path, principal_dep, user, editor, proj, notify)
    # этап 4: дашборд, Вебмастер, Метрика, недельный отчёт (app/seo_reports.py)
    from . import seo_reports
    seo_reports.register(router, path, principal_dep, user, editor, proj, notify)
    # подключение Яндекс ID из ЛК: токены Вебмастера и Метрики (app/seo_oauth.py)
    from . import seo_oauth
    seo_oauth.register(router, path, principal_dep, user, editor, proj, notify)
    # этап 5: аналитика, сезонность, прогноз, задачи, ответы ИИ (app/seo_insights.py); техаудит, изменения, переобход (app/seo_audit.py)
    from . import seo_insights, seo_audit
    seo_insights.register(router, path, principal_dep, user, editor, proj, notify)
    seo_audit.register(router, path, principal_dep, user, editor, proj, notify)
    # этап 6: эффект правок, ИИ → доноры, апдейты, досье конкурента, черновики, перелинковка, ассистент (app/seo_growth.py)
    from . import seo_growth
    seo_growth.register(router, path, principal_dep, user, editor, proj, notify)

    async def step(name: str, coro: Any, timeout: float) -> Any:
        """Шаг планировщика с таймаутом и логом: зависший шаг не останавливает весь цикл (2026-12-02)."""
        try:
            return await asyncio.wait_for(coro, timeout)
        except asyncio.TimeoutError:
            print(f"[seo] планировщик: «{name}» не уложился в {int(timeout)} с — пропущен", flush=True)
        except Exception as exc:  # noqa: BLE001
            print(f"[seo] планировщик: «{name}»: {type(exc).__name__}: {exc}", flush=True)
        return None

    async def scheduler() -> None:
        await asyncio.sleep(30)
        print("[seo] планировщик запущен", flush=True)
        while True:
            try:
                await step("опрос отложенных выдач", poll_pending(path), 900)
                with closing(connect(path)) as c:
                    projects = c.execute("SELECT id FROM seo_projects").fetchall()
                    plan = []
                    for p in projects:
                        st = get_settings(c, p["id"])
                        started = c.execute("SELECT 1 FROM seo_tasks WHERE project_id=? AND kind='daily' AND date=?",
                                            (p["id"], today())).fetchone()
                        if st["schedule"] and not started and now_msk().hour >= int(st["run_hour"]):
                            plan.append(p["id"])
                for pid in plan:
                    print(f"[seo] ежедневный съём, проект {pid}", flush=True)
                    res = await step(f"съём проекта {pid}", collect(path, pid, None, "daily"), 4 * 3600)
                    print(f"[seo] съём проекта {pid}: {res}", flush=True)
                for p in projects:
                    await step(f"алерты проекта {p['id']}", maybe_alert(path, p["id"], today(), notify), 300)
                if now_msk().hour >= 7:   # ссылки — днём: Вебмастер и проверка размещений, раз в сутки
                    for p in projects:
                        with closing(connect(path)) as c:
                            on = get_settings(c, p["id"])["links_daily"]
                        if on:
                            await step(f"ссылки проекта {p['id']}", seo_links.daily(path, p["id"], notify), 3600)
                        await step(f"отчёты проекта {p['id']}", seo_reports.daily(path, p["id"], notify), 1800)
                        await step(f"сайт проекта {p['id']}", seo_audit.daily(path, p["id"], notify), 1800)
                        await step(f"конкуренты проекта {p['id']}", seo_growth.daily(path, p["id"], notify), 3600)
            except Exception as exc:  # noqa: BLE001
                print(f"[seo] планировщик: {type(exc).__name__}: {exc}", flush=True)
            await asyncio.sleep(POLL_SECONDS)

    @router.on_event("startup")
    async def _start() -> None:
        # обработчик старта роутера срабатывает дважды (видно по логу 02.12) — второй цикл не запускаем
        if os.environ.get("SEO_SCHEDULER", "1") != "0" and not _bg_tasks:
            # сильная ссылка: задачу без ссылок asyncio может собрать сборщиком мусора (docs asyncio.create_task)
            _bg_tasks.add(asyncio.get_event_loop().create_task(scheduler()))

    return router
