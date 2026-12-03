"""SEO, этап 6 (2026-12-03): то, чего нет у похожих сервисов в РФ.

* Эффект правок: события (изменения страниц из мониторинга, отправка на переобход, закрытые задачи, заметки,
  опубликованные черновики) → позиции ключей этой страницы до и после, видимость, через сколько дней Яндекс
  показал новый title в выдаче (по заголовкам сохранённых снимков).
* Ответы ИИ → доноры: какие сайты генеративный поиск цитирует по нашим темам (есть ли там конкуренты, есть ли
  наша ссылка, доверие) и рекомендации «чего не хватает нашей странице» против цитируемых.
* Объяснение апдейта: что общего у выросших и упавших в ТОП-20 страниц (объём, FAQ, таблицы, разметка, видео,
  главные страницы, ключ в title, год в title) — краулер, без API.
* Досье конкурента: видимость, его страницы в нашей выдаче и где он нас обходит, доноры, реклама из Разведки,
  слежка за сайтом (новые и удалённые страницы sitemap, смена title/H1/кода у страниц из выдачи) с алертом,
  если новая страница попадает в наш кластер.
* ТЗ → черновик страницы (YandexGPT по данным «Анализа ТОП»), после публикации — переобход и отслеживание эффекта.
* Перелинковка: с каких страниц сайта поставить ссылку на страницу кластера и с каким анкором (по тексту страниц
  из техаудита и анкорам, которые уже есть).
* ИИ-ассистент: вопросы по данным проекта в ЛК; ответ строится только из собранных данных.
LLM — YandexGPT (Foundation Models API, тот же API-ключ и каталог, что у Search API; сервисному аккаунту нужна роль
ai.languageModels.user). Расход токенов пишется в журнал и учитывается в бюджете проекта.
"""
from __future__ import annotations

import asyncio
import json
import re
import sqlite3
import statistics
import time
from collections import Counter, defaultdict
from contextlib import closing
from datetime import date as Date, datetime, timedelta
from pathlib import Path
from typing import Any, Callable
from urllib.parse import urlsplit

import httpx
from fastapi import APIRouter, Depends, HTTPException
from fastapi.responses import Response
from pydantic import BaseModel, Field

from . import seo
from . import seo_providers as sp
from . import seo_semantics as sem

LLM_URL = "https://llm.api.cloud.yandex.net/foundationModels/v1/completion"
FIELD_NAMES = {"status": "код ответа", "final_url": "редирект", "title": "title", "description": "description", "h1": "H1",
               "canonical": "canonical", "robots": "meta robots", "text": "текст", "robots_txt": "robots.txt"}
# служебные страницы — плохие доноры для внутренних ссылок
SERVICE_PAGE = re.compile(r"/(terms|privacy|policy|offer|oferta|agreement|soglashenie|politika|personal|cookie-policy|contacts?|login|"
                          r"register|signup|auth|cart|checkout|404|sitemap|search)(/|$|\.)", re.I)
EVENT_KINDS = {"change": "изменение страницы", "recrawl": "отправлена на переобход", "task_done": "задача выполнена",
               "note": "заметка", "draft": "опубликован черновик"}
GROWTH_SCHEMA = """
CREATE TABLE IF NOT EXISTS seo_events (id INTEGER PRIMARY KEY AUTOINCREMENT,
    project_id INTEGER NOT NULL REFERENCES seo_projects(id) ON DELETE CASCADE, date TEXT NOT NULL, url TEXT NOT NULL DEFAULT '',
    kind TEXT NOT NULL, title TEXT NOT NULL DEFAULT '', detail TEXT NOT NULL DEFAULT '', created_at REAL NOT NULL);
CREATE TABLE IF NOT EXISTS seo_update_explain (project_id INTEGER NOT NULL REFERENCES seo_projects(id) ON DELETE CASCADE,
    date TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'running', result TEXT NOT NULL DEFAULT '{}', error TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL, PRIMARY KEY(project_id, date));
CREATE TABLE IF NOT EXISTS seo_comp_pages (project_id INTEGER NOT NULL REFERENCES seo_projects(id) ON DELETE CASCADE,
    domain TEXT NOT NULL, url TEXT NOT NULL, title TEXT NOT NULL DEFAULT '', h1 TEXT NOT NULL DEFAULT '', status INTEGER,
    in_sitemap INTEGER NOT NULL DEFAULT 0, in_serp INTEGER NOT NULL DEFAULT 0, first_seen TEXT NOT NULL, last_seen TEXT NOT NULL,
    removed INTEGER NOT NULL DEFAULT 0, checked_at REAL, PRIMARY KEY(project_id, domain, url));
CREATE TABLE IF NOT EXISTS seo_comp_changes (id INTEGER PRIMARY KEY AUTOINCREMENT,
    project_id INTEGER NOT NULL REFERENCES seo_projects(id) ON DELETE CASCADE, domain TEXT NOT NULL, date TEXT NOT NULL,
    url TEXT NOT NULL, kind TEXT NOT NULL, old TEXT, new TEXT, cluster TEXT NOT NULL DEFAULT '', created_at REAL NOT NULL);
CREATE TABLE IF NOT EXISTS seo_drafts (id INTEGER PRIMARY KEY AUTOINCREMENT,
    project_id INTEGER NOT NULL REFERENCES seo_projects(id) ON DELETE CASCADE, cluster TEXT NOT NULL DEFAULT '',
    analysis_id INTEGER, url TEXT NOT NULL DEFAULT '', status TEXT NOT NULL DEFAULT 'running', content TEXT NOT NULL DEFAULT '',
    meta TEXT NOT NULL DEFAULT '{}', tokens INTEGER NOT NULL DEFAULT 0, cost REAL NOT NULL DEFAULT 0, error TEXT NOT NULL DEFAULT '',
    published_at REAL, created_at REAL NOT NULL);
CREATE TABLE IF NOT EXISTS seo_chat (id INTEGER PRIMARY KEY AUTOINCREMENT,
    project_id INTEGER NOT NULL REFERENCES seo_projects(id) ON DELETE CASCADE, user_id INTEGER, role TEXT NOT NULL,
    text TEXT NOT NULL, tokens INTEGER NOT NULL DEFAULT 0, cost REAL NOT NULL DEFAULT 0, created_at REAL NOT NULL);
"""


def init_growth(path: Path) -> None:
    with closing(seo.connect(path)) as c:
        c.executescript(GROWTH_SCHEMA)
        if "reco" not in {r[1] for r in c.execute("PRAGMA table_info(seo_ai_checks)")}:
            c.execute("ALTER TABLE seo_ai_checks ADD COLUMN reco TEXT")
        c.commit()


def _p(c: sqlite3.Connection, pid: int) -> sqlite3.Row:
    p = c.execute("SELECT * FROM seo_projects WHERE id=?", (pid,)).fetchone()
    if not p:
        raise HTTPException(status_code=404, detail="Проект не найден")
    return p


def abs_url(p: sqlite3.Row | dict, u: str) -> str:
    u = (u or "").strip().split()[0] if (u or "").strip() else ""
    if not u:
        return ""
    if u.startswith("/"):
        return f"https://{p['domain']}{u}"
    return u if "//" in u else "https://" + u


def d_add(d: str, days: int) -> str:
    return (Date.fromisoformat(d) + timedelta(days=days)).isoformat()


# ---------- LLM (YandexGPT) ----------
class LLMError(RuntimeError):
    pass


async def llm(path: Path, pid: int, system: str, user: str, max_tokens: int = 2000, temperature: float = 0.3,
              note: str = "") -> tuple[str, int, float]:
    """Запрос к YandexGPT. Возвращает (текст, токены, стоимость ₽). Бюджет проекта проверяется заранее."""
    with closing(seo.connect(path)) as c:
        st = seo.get_settings(c, pid, reveal=True)
        left = seo.budget_left(c, pid)
    if not st.get("yc_folder_id") or not st.get("yc_api_key"):
        raise LLMError("Не заданы folder_id и API-ключ Yandex Cloud (Настройки SEO)")
    price = float(st.get("price_llm") or 1.2) / 1000
    if left is not None and left < price * (max_tokens + len(user) / 3):
        raise LLMError("Бюджет API на месяц исчерпан")
    model = (st.get("llm_model") or "yandexgpt/latest").strip("/")
    body = {"modelUri": f"gpt://{st['yc_folder_id']}/{model}",
            "completionOptions": {"stream": False, "temperature": temperature, "maxTokens": str(max_tokens)},
            "messages": [{"role": "system", "text": system}, {"role": "user", "text": user[:60000]}]}
    yc = sp.YandexCloudSearch(st["yc_folder_id"], st["yc_api_key"], deferred=False)
    async with httpx.AsyncClient(timeout=180) as cl:
        r = await cl.post(LLM_URL, json=body, headers={**yc._headers(), "x-folder-id": st["yc_folder_id"]})
    if r.status_code >= 400:
        hint = " — добавьте сервисному аккаунту роль ai.languageModels.user" if r.status_code in (401, 403) else ""
        raise LLMError(f"YandexGPT HTTP {r.status_code}: {r.text[:300]}{hint}")
    j = r.json().get("result") or r.json()
    alts = j.get("alternatives") or []
    text = ((alts[0].get("message") or {}).get("text") or "") if alts else ""
    tokens = int((j.get("usage") or {}).get("totalTokens") or 0)
    cost = round(tokens * price, 4)
    with closing(seo.connect(path)) as c:
        seo.log_api_call(c, pid, "llm", cost, tokens, note[:200])
        c.commit()
    return text.strip(), tokens, cost


# ---------- 2. эффект правок ----------
def log_event(c: sqlite3.Connection, pid: int, url: str, kind: str, title: str, detail: str = "", date: str | None = None) -> None:
    c.execute("INSERT INTO seo_events(project_id,date,url,kind,title,detail,created_at) VALUES(?,?,?,?,?,?,?)",
              (pid, date or seo.today(), url or "", kind, title[:300], detail[:1000], time.time()))


def events(c: sqlite3.Connection, pid: int, days: int = 180) -> list[dict[str, Any]]:
    since = d_add(seo.today(), -days)
    out = []
    grp: dict[tuple[str, str], list[sqlite3.Row]] = defaultdict(list)
    for r in c.execute("SELECT * FROM seo_changes WHERE project_id=? AND date>=? ORDER BY id", (pid, since)):
        grp[(r["date"], r["url"])].append(r)
    for (d, u), rows in grp.items():
        fields = [FIELD_NAMES.get(r["field"], r["field"]) for r in rows]
        title_new = next((r["new"] for r in rows if r["field"] == "title"), None)
        out.append({"id": f"c{rows[0]['id']}", "date": d, "url": u, "kind": "change", "title": "Изменилось: " + ", ".join(dict.fromkeys(fields)),
                    "detail": "; ".join(f"{FIELD_NAMES.get(r['field'], r['field'])}: «{str(r['old'] or '—')[:60]}» → «{str(r['new'] or '—')[:60]}»"
                                        for r in rows[:4]),
                    "important": any(r["important"] for r in rows), "new_title": title_new})
    for r in c.execute("SELECT * FROM seo_events WHERE project_id=? AND date>=? ORDER BY id", (pid, since)):
        out.append({"id": f"e{r['id']}", "date": r["date"], "url": r["url"], "kind": r["kind"], "title": r["title"],
                    "detail": r["detail"], "important": r["kind"] in ("task_done", "draft", "note"), "new_title": None})
    out.sort(key=lambda e: (e["date"], e["id"]), reverse=True)
    return out


def keywords_for_url(c: sqlite3.Connection, pid: int, url: str) -> list[sqlite3.Row]:
    p = _p(c, pid)
    key = sp.url_key(abs_url(p, url))
    if not key:
        return []
    cl_url = {r["code"]: sp.url_key(abs_url(p, r["url"])) for r in c.execute("SELECT code, url FROM seo_clusters WHERE project_id=?", (pid,))}
    ranking = {r["keyword_id"] for r in c.execute("SELECT DISTINCT keyword_id, url FROM seo_positions WHERE domain=? AND url!=''", (p["domain"],))
               if sp.url_key(r["url"]) == key}
    out = []
    for k in c.execute("SELECT * FROM seo_keywords WHERE project_id=? AND kind='track'", (pid,)):
        tgt = sp.url_key(abs_url(p, k["target_url"])) if k["target_url"] else cl_url.get(k["cluster"], "")
        if tgt == key or k["id"] in ranking:
            out.append(k)
    return out


def effect(c: sqlite3.Connection, pid: int, ev: dict[str, Any], engine: str, region: int) -> dict[str, Any]:
    p = _p(c, pid)
    kws = keywords_for_url(c, pid, ev["url"]) if ev.get("url") else []
    if not kws:
        return {"keywords": 0, "status": "нет ключей у страницы"}
    ids = [k["id"] for k in kws]
    marks = ",".join("?" * len(ids))
    D = ev["date"]
    rows = c.execute(f"SELECT keyword_id, date, position, url FROM seo_positions WHERE domain=? AND engine=? AND region=? "
                     f"AND keyword_id IN ({marks}) AND date BETWEEN ? AND ? ORDER BY date",
                     (p["domain"], engine, region, *ids, d_add(D, -14), d_add(D, 60))).fetchall()
    before: dict[int, int | None] = {}
    dates_after = sorted({r["date"] for r in rows if r["date"] > D})
    for r in rows:
        if r["date"] < D:
            before[r["keyword_id"]] = r["position"]
    if not before or not dates_after:
        return {"keywords": len(ids), "status": "рано — нет съёма после события" if before else "нет данных до события",
                "days_after": 0}
    target = next((d for d in dates_after if d >= d_add(D, 7)), dates_after[-1])
    after = {r["keyword_id"]: r["position"] for r in rows if r["date"] == target}
    common = [k for k in ids if k in before and k in after]
    if not common:
        return {"keywords": len(ids), "status": "нет общих ключей до и после", "days_after": 0}
    b = [before[k] or 101 for k in common]
    a = [after[k] or 101 for k in common]
    freq = {k["id"]: k["freq_exact"] for k in kws}
    vb = sp.visibility([(before[k], freq[k]) for k in common])
    va = sp.visibility([(after[k], freq[k]) for k in common])
    days_after = (Date.fromisoformat(target) - Date.fromisoformat(D)).days
    res = {"keywords": len(common), "after_date": target, "days_after": days_after,
           "avg_before": round(statistics.mean(b), 1), "avg_after": round(statistics.mean(a), 1),
           "delta": round(statistics.mean(b) - statistics.mean(a), 1),
           "improved": sum(1 for x, y in zip(b, a) if y < x), "worsened": sum(1 for x, y in zip(b, a) if y > x),
           "top10_before": sum(1 for x in b if x <= 10), "top10_after": sum(1 for x in a if x <= 10),
           "visibility_before": vb["weighted"], "visibility_after": va["weighted"],
           "status": "рано" if days_after < 3 else "в процессе" if days_after < 7 else "итог",
           "phrases": [k["phrase"] for k in kws if k["id"] in common][:5]}
    if ev.get("new_title"):
        res["index_days"] = title_index_days(c, pid, ev["url"], ev["new_title"], D, ids)
    return res


def _norm_title(t: str) -> str:
    return re.sub(r"[^a-zа-яё0-9]+", " ", (t or "").lower()).strip()[:40]


def title_index_days(c: sqlite3.Connection, pid: int, url: str, new_title: str, date: str, kids: list[int]) -> int | None:
    """Через сколько дней новый title появился в выдаче (по заголовкам наших результатов в снимках)."""
    key, want = sp.url_key(url), _norm_title(new_title)
    if not want:
        return None
    marks = ",".join("?" * len(kids))
    for r in c.execute(f"SELECT s.date, r.url, r.title FROM seo_snapshots s JOIN seo_results r ON r.snapshot_id=s.id "
                       f"WHERE s.keyword_id IN ({marks}) AND s.date>=? ORDER BY s.date", (*kids, date)):
        if sp.url_key(r["url"]) == key:
            t = _norm_title(r["title"])
            if t and (t.startswith(want[:25]) or want.startswith(t[:25])):
                return (Date.fromisoformat(r["date"]) - Date.fromisoformat(date)).days
    return None


def effects_report(c: sqlite3.Connection, pid: int, engine: str, region: int, days: int = 180) -> dict[str, Any]:
    evs = events(c, pid, days)
    out = []
    for e in evs[:80]:
        e = dict(e)
        e["effect"] = effect(c, pid, e, engine, region) if e["url"] else {"status": "без страницы"}
        out.append(e)
    done = [e["effect"] for e in out if e["effect"].get("status") == "итог" and e["effect"].get("keywords")]
    idx = [e["effect"]["index_days"] for e in out if e["effect"].get("index_days") is not None]
    return {"events": out, "by_date": {d: [e["title"] for e in out if e["date"] == d] for d in {e["date"] for e in out}},
            "summary": {"events": len(out), "with_result": len(done),
                        "positive": sum(1 for x in done if x["delta"] > 0), "negative": sum(1 for x in done if x["delta"] < 0),
                        "index_days_median": statistics.median(idx) if idx else None}}


# ---------- 3. ответы ИИ → доноры и рекомендации ----------
def ai_sources(c: sqlite3.Connection, pid: int) -> dict[str, Any]:
    from . import seo_links as sl
    p = _p(c, pid)
    comps = [r["domain"] for r in c.execute("SELECT domain FROM seo_competitors WHERE project_id=?", (pid,))]
    ours_hosts = {sp.norm_host(r["source_url"]) for r in c.execute("SELECT source_url FROM seo_backlinks WHERE project_id=? AND target_domain=?",
                                                                    (pid, p["domain"]))}
    ours_hosts |= {sp.norm_host(r["donor_url"]) for r in c.execute("SELECT donor_url FROM seo_link_placements WHERE project_id=?", (pid,))}
    tm = sl.trust_map(c, pid)
    agg: dict[str, dict[str, Any]] = {}
    rows = c.execute("SELECT * FROM seo_ai_checks WHERE project_id=? AND error='' AND id IN (SELECT MAX(id) FROM seo_ai_checks "
                     "WHERE project_id=? GROUP BY prompt)", (pid, pid)).fetchall()
    for r in rows:
        srcs = json.loads(r["sources"] or "[]")
        cited_comps = {d for d in comps for s in srcs if sp.domain_match(sp.norm_host(s["url"]), d)}
        for s in srcs:
            h = sp.norm_host(s["url"])
            if not h:
                continue
            d = sl.reg_domain(h)
            a = agg.setdefault(d, {"domain": d, "prompts": set(), "used": 0, "urls": [], "with_competitors": 0})
            a["prompts"].add(r["prompt"])
            a["used"] += bool(s.get("used"))
            if len(a["urls"]) < 3 and s["url"] not in a["urls"]:
                a["urls"].append(s["url"])
            a["with_competitors"] += bool(cited_comps - {d})
    out = []
    for a in agg.values():
        d = a["domain"]
        out.append({"domain": d, "prompts": len(a["prompts"]), "prompt_list": sorted(a["prompts"])[:5], "used": a["used"], "urls": a["urls"],
                    "is_ours": sl.same_site(d, p["domain"]), "is_competitor": any(sp.domain_match(d, x) or sp.domain_match(x, d) for x in comps),
                    "we_have_link": any(sl.same_site(h, d) for h in ours_hosts), "with_competitors": a["with_competitors"],
                    "trust": (tm.get(d) or {}).get("score")})
    out.sort(key=lambda x: (-x["prompts"], -x["used"]))
    return {"rows": out, "prompts": len(rows),
            "targets": [x for x in out if not x["is_ours"] and not x["is_competitor"] and not x["we_have_link"]][:30]}


def _features(res: dict[str, Any]) -> dict[str, Any]:
    pg, stt = res["page"], res["stats"]
    return {"words": stt["words"], "faq": bool(pg["faq"]), "tables": bool(pg["tables"]), "video": bool(pg["video"]),
            "schema": bool(pg["schema"]), "h2": len(pg["h2"]), "questions": len(pg["questions"]),
            "year": bool(re.search(r"20(2[4-9]|3\d)", (pg["title"] or "") + " " + " ".join(pg["h1"])))}


def compare_features(ours: dict[str, Any] | None, others: list[dict[str, Any]]) -> list[str]:
    """Рекомендации: чего у нашей страницы нет по сравнению с большинством страниц-образцов."""
    if not others:
        return ["Нет доступных страниц-образцов для сравнения"]
    n = len(others)
    tips = []
    share = lambda k: sum(1 for o in others if o[k]) / n  # noqa: E731
    names = {"faq": "блок FAQ (вопрос — ответ)", "tables": "таблицы (сравнение, тарифы, характеристики)",
             "video": "видео", "schema": "микроразметку Schema.org", "year": "актуальный год в title / H1"}
    for k, label in names.items():
        if share(k) >= 0.5 and not (ours or {}).get(k):
            tips.append(f"Добавить {label}: есть у {round(100 * share(k))} % страниц-образцов")
    med_w = statistics.median(o["words"] for o in others)
    if ours and ours["words"] < 0.7 * med_w:
        tips.append(f"Расширить текст: у образцов медиана {int(med_w)} слов, у нас {ours['words']}")
    med_h2 = statistics.median(o["h2"] for o in others)
    if ours and ours["h2"] < med_h2 - 1:
        tips.append(f"Больше подзаголовков H2: у образцов медиана {int(med_h2)}, у нас {ours['h2']}")
    med_q = statistics.median(o["questions"] for o in others)
    if ours and med_q >= 2 and ours["questions"] < med_q:
        tips.append(f"Подзаголовки-вопросы (как в поиске): у образцов медиана {int(med_q)}, у нас {ours['questions']}")
    if ours is None:
        tips.insert(0, "Нашу страницу не удалось скачать или у запроса нет целевой страницы")
    return tips or ["Структура нашей страницы не уступает цитируемым — работать над упоминаниями на сайтах-источниках"]


async def ai_recommend(path: Path, pid: int, check_id: int) -> dict[str, Any]:
    with closing(seo.connect(path)) as c:
        p = _p(c, pid)
        r = c.execute("SELECT * FROM seo_ai_checks WHERE id=? AND project_id=?", (check_id, pid)).fetchone()
        if not r:
            raise HTTPException(status_code=404, detail="Проверка не найдена")
        k = c.execute("SELECT * FROM seo_keywords WHERE project_id=? AND phrase=?", (pid, seo.norm_phrase(r["prompt"]))).fetchone()
        cl = c.execute("SELECT url FROM seo_clusters WHERE project_id=? AND code=?", (pid, k["cluster"])).fetchone() if k else None
        our_url = abs_url(p, (k["target_url"] if k and k["target_url"] else (cl["url"] if cl else "")) or "/")
    from . import seo_links as sl
    srcs = [s["url"] for s in json.loads(r["sources"] or "[]") if not sl.same_site(sp.norm_host(s["url"]), p["domain"])][:5]
    pages = await sem.analyze_urls(srcs + [our_url], r["prompt"])
    others = [_features(x) for x in pages[:-1] if x["ok"]]
    ours = _features(pages[-1]) if pages and pages[-1]["ok"] else None
    reco = {"our_url": our_url, "ours": ours, "sources_ok": len(others), "tips": compare_features(ours, others), "at": time.time()}
    with closing(seo.connect(path)) as c:
        c.execute("UPDATE seo_ai_checks SET reco=? WHERE id=?", (json.dumps(reco, ensure_ascii=False), check_id))
        c.commit()
    return reco


# ---------- 4. объяснение апдейта ----------
def update_moves(c: sqlite3.Connection, pid: int, date: str, engine: str, region: int) -> dict[str, Any]:
    p = _p(c, pid)
    prev = c.execute("SELECT MAX(s.date) FROM seo_snapshots s JOIN seo_keywords k ON k.id=s.keyword_id WHERE k.project_id=? AND k.kind='track' "
                     "AND s.engine=? AND s.region=? AND s.status='done' AND s.date<?", (pid, engine, region, date)).fetchone()[0]
    if not prev:
        return {"prev": None, "winners": [], "losers": [], "ours": []}

    def snap_map(d: str) -> dict[int, dict[str, tuple[int, str, str, str]]]:
        out: dict[int, dict[str, tuple]] = defaultdict(dict)
        for r in c.execute("SELECT s.keyword_id, r.position, r.url, r.domain, r.title FROM seo_snapshots s JOIN seo_keywords k ON k.id=s.keyword_id "
                           "JOIN seo_results r ON r.snapshot_id=s.id WHERE k.project_id=? AND k.kind='track' AND s.engine=? AND s.region=? "
                           "AND s.date=? AND s.status='done' AND r.position<=30", (pid, engine, region, d)):
            out[r["keyword_id"]].setdefault(sp.url_key(r["url"]), (r["position"], r["url"], r["domain"], r["title"]))
        return out
    a, b = snap_map(prev), snap_map(date)
    phrases = {k["id"]: k["phrase"] for k in c.execute("SELECT id, phrase FROM seo_keywords WHERE project_id=?", (pid,))}
    win: dict[str, dict[str, Any]] = {}
    lose: dict[str, dict[str, Any]] = {}
    ours = []
    for kid in set(a) & set(b):
        for key, (pos, url, dom, title) in b[kid].items():
            old = a[kid].get(key, (None,))[0]
            if pos <= 10 and (old is None or old - pos >= 3):
                d = (old or 31) - pos
                if key not in win or win[key]["delta"] < d:
                    win[key] = {"url": url, "domain": dom, "title": title, "keyword": phrases.get(kid, ""), "from": old, "to": pos, "delta": d}
        for key, (old, url, dom, title) in a[kid].items():
            pos = b[kid].get(key, (None,))[0]
            if old <= 10 and (pos is None or pos - old >= 3):
                d = (pos or 31) - old
                if key not in lose or lose[key]["delta"] < d:
                    lose[key] = {"url": url, "domain": dom, "title": title, "keyword": phrases.get(kid, ""), "from": old, "to": pos, "delta": d}
        for key, (pos, url, dom, _) in b[kid].items():
            if sp.domain_match(dom, p["domain"]):
                old = a[kid].get(key, (None,))[0]
                if old != pos:
                    ours.append({"keyword": phrases.get(kid, ""), "url": url, "from": old, "to": pos})
    return {"prev": prev, "winners": sorted(win.values(), key=lambda x: -x["delta"]), "losers": sorted(lose.values(), key=lambda x: -x["delta"]),
            "ours": sorted(ours, key=lambda x: (x["to"] or 99) - (x["from"] or 99))}


def _group_features(pages: list[dict[str, Any]], kw_by_url: dict[str, str]) -> dict[str, Any]:
    ok = [x for x in pages if x["ok"]]
    if not ok:
        return {"n": 0}
    f = [_features(x) for x in ok]
    home = [sp.url_key(x["url"]) == sp.norm_host(x["url"]) for x in ok]
    in_title = []
    for x in ok:
        kl = sem.content_lemmas(kw_by_url.get(x["url"], ""))
        tl = sem.content_lemmas(x["page"]["title"] or "")
        in_title.append(bool(kl) and len(kl & tl) / len(kl) >= 0.6)
    n = len(ok)
    return {"n": n, "words_median": int(statistics.median(x["words"] for x in f)),
            "faq": round(100 * sum(x["faq"] for x in f) / n), "tables": round(100 * sum(x["tables"] for x in f) / n),
            "video": round(100 * sum(x["video"] for x in f) / n), "schema": round(100 * sum(x["schema"] for x in f) / n),
            "year": round(100 * sum(x["year"] for x in f) / n), "home": round(100 * sum(home) / n),
            "key_in_title": round(100 * sum(in_title) / n), "h2_median": statistics.median(x["h2"] for x in f)}


def findings(w: dict[str, Any], l: dict[str, Any]) -> list[str]:
    if not w.get("n") or not l.get("n"):
        return ["Мало страниц для сравнения"]
    out = []
    labels = {"faq": "FAQ", "tables": "таблицы", "video": "видео", "schema": "микроразметка", "year": "год в title / H1",
              "home": "главные страницы", "key_in_title": "запрос в title"}
    for k, lab in labels.items():
        d = w[k] - l[k]
        if abs(d) >= 20:
            out.append(f"{lab}: у выросших {w[k]} %, у упавших {l[k]} % — " + ("выросшие чаще" if d > 0 else "выросшие реже"))
    if l["words_median"] and w["words_median"] / max(l["words_median"], 1) >= 1.3:
        out.append(f"Объём текста: у выросших медиана {w['words_median']} слов, у упавших {l['words_median']} — выросли более подробные")
    elif w["words_median"] and l["words_median"] / max(w["words_median"], 1) >= 1.3:
        out.append(f"Объём текста: у выросших медиана {w['words_median']} слов, у упавших {l['words_median']} — выросли более короткие")
    return out or ["Явной закономерности по структуре страниц нет — вероятно, апдейт по ссылочным или поведенческим факторам"]


async def explain_update(path: Path, pid: int, date: str, engine: str = "yandex", region: int | None = None) -> dict[str, Any]:
    with closing(seo.connect(path)) as c:
        p = _p(c, pid)
        region = region or seo.regions_of(p)[0]
        c.execute("INSERT OR REPLACE INTO seo_update_explain(project_id,date,status,created_at) VALUES(?,?, 'running', ?)", (pid, date, time.time()))
        c.commit()
        mv = update_moves(c, pid, date, engine, region)
    try:
        w, l = mv["winners"][:20], mv["losers"][:20]
        kw = {x["url"]: x["keyword"] for x in w + l}
        pw = await sem.analyze_urls([x["url"] for x in w], "") if w else []
        pl = await sem.analyze_urls([x["url"] for x in l], "") if l else []
        fw, fl = _group_features(pw, kw), _group_features(pl, kw)
        res = {"date": date, "prev": mv["prev"], "winners": mv["winners"][:40], "losers": mv["losers"][:40], "ours": mv["ours"][:40],
               "features": {"winners": fw, "losers": fl}, "findings": findings(fw, fl)}
        with closing(seo.connect(path)) as c:
            c.execute("UPDATE seo_update_explain SET status='done', result=? WHERE project_id=? AND date=?",
                      (json.dumps(res, ensure_ascii=False), pid, date))
            c.commit()
        return res
    except Exception as exc:  # noqa: BLE001
        with closing(seo.connect(path)) as c:
            c.execute("UPDATE seo_update_explain SET status='error', error=? WHERE project_id=? AND date=?", (str(exc)[:300], pid, date))
            c.commit()
        raise


# ---------- 5. досье конкурента и слежка за его сайтом ----------
def cluster_lemmas(c: sqlite3.Connection, pid: int) -> dict[str, set[str]]:
    out: dict[str, set[str]] = defaultdict(set)
    for k in c.execute("SELECT cluster, phrase FROM seo_keywords WHERE project_id=? AND kind='track' AND cluster!=''", (pid,)):
        out[k["cluster"]] |= sem.content_lemmas(k["phrase"])
    return out


def match_cluster(text: str, cls: dict[str, set[str]]) -> str:
    tl = sem.content_lemmas(text)
    best, score = "", 0.0
    for code, lem in cls.items():
        common = len(tl & lem)
        s = common / max(1, min(len(lem), 4))
        if common >= 2 and s > score:
            best, score = code, s
    return best if score >= 0.5 else ""


def intel_ads(domain: str, limit: int = 12) -> dict[str, Any]:
    """Реклама конкурента из Разведки (если модуль доступен): число креативов и примеры."""
    try:
        from . import seo_intel_bridge as bridge   # тонкая прослойка к базе Разведки (см. app/seo_intel_bridge.py)
    except Exception:  # noqa: BLE001
        return {"available": False}
    try:
        return {"available": True, **bridge.ads_for_domain(domain, limit)}
    except Exception as exc:  # noqa: BLE001
        return {"available": True, "error": str(exc)[:200], "total": 0, "items": []}


def dossier(c: sqlite3.Connection, pid: int, domain: str, engine: str, region: int) -> dict[str, Any]:
    from . import seo_links as sl
    p = _p(c, pid)
    domain = sp.norm_host(domain)
    vis = seo.visibility_series(c, pid, engine, region, 60)
    series = next((s for s in vis["series"] if s["domain"] == domain), None)
    ours_s = next((s for s in vis["series"] if s["domain"] == p["domain"]), None)
    snaps = sem.latest_snapshots(c, pid, region, engine, ("track",))
    kws = {k["id"]: k for k in c.execute("SELECT * FROM seo_keywords WHERE project_id=? AND kind='track'", (pid,))}
    pages: dict[str, dict[str, Any]] = {}
    beats, top10, poss = 0, 0, []
    for kid, s in snaps.items():
        items = sem.snapshot_items(c, s["id"], 100)
        theirs = next((it for it in items if sp.domain_match(it["domain"], domain)), None)
        ours = next((it for it in items if sp.domain_match(it["domain"], p["domain"])), None)
        if not theirs:
            continue
        poss.append(theirs["position"])
        top10 += theirs["position"] <= 10
        win = not ours or theirs["position"] < ours["position"]
        beats += win
        key = sp.url_key(theirs["url"])
        pg = pages.setdefault(key, {"url": theirs["url"], "title": theirs["title"], "keywords": [], "freq": 0})
        pg["keywords"].append({"phrase": kws[kid]["phrase"] if kid in kws else "", "pos": theirs["position"],
                               "ours": ours["position"] if ours else None, "beats": win})
        pg["freq"] += int((kws.get(kid) or {"freq_exact": 0})["freq_exact"] or 0)
    tm = sl.trust_map(c, pid)
    donors = Counter(sp.norm_host(r["source_url"]) for r in c.execute(
        "SELECT source_url FROM seo_backlinks WHERE project_id=? AND target_domain=? AND status='live'", (pid, domain)))
    changes = [dict(r) for r in c.execute("SELECT * FROM seo_comp_changes WHERE project_id=? AND domain=? ORDER BY id DESC LIMIT 100",
                                          (pid, domain))]
    site = c.execute("SELECT COUNT(*) n, SUM(in_sitemap) sm FROM seo_comp_pages WHERE project_id=? AND domain=? AND removed=0",
                     (pid, domain)).fetchone()
    new30 = c.execute("SELECT COUNT(*) FROM seo_comp_changes WHERE project_id=? AND domain=? AND kind='new_page' AND date>=?",   # не первый снимок
                      (pid, domain, d_add(seo.today(), -30))).fetchone()[0]
    return {"domain": domain, "dates": vis["dates"], "visibility": series, "ours_visibility": ours_s,
            "keywords_ranked": len(poss), "top10": top10, "avg_pos": round(statistics.mean(poss), 1) if poss else None,
            "beats_us": beats, "pages": sorted(pages.values(), key=lambda x: (-len(x["keywords"]), -x["freq"]))[:50],
            "donors": [{"host": h, "links": n, "trust": (tm.get(h) or {}).get("score")} for h, n in donors.most_common(20)],
            "donors_total": len(donors), "changes": changes,
            "site": {"pages": site["n"] or 0, "in_sitemap": site["sm"] or 0, "new_30d": new30}, "ads": intel_ads(domain)}


async def watch_competitors(path: Path, pid: int, notify: Callable | None = None, max_new_fetch: int = 15) -> dict[str, Any]:
    from . import seo_audit as sa
    with closing(seo.connect(path)) as c:
        p = _p(c, pid)
        st = seo.get_settings(c, pid, reveal=True)
        comps = [r["domain"] for r in c.execute("SELECT domain FROM seo_competitors WHERE project_id=?", (pid,))]
        cls = cluster_lemmas(c, pid)
        region = seo.regions_of(p)[0]
        snaps = sem.latest_snapshots(c, pid, region, "yandex", ("track",))
        serp_urls: dict[str, set[str]] = defaultdict(set)
        for s in snaps.values():
            for it in sem.snapshot_items(c, s["id"], 30):
                for d in comps:
                    if sp.domain_match(it["domain"], d):
                        serp_urls[d].add(it["url"])
    today = seo.today()
    alerts: list[str] = []
    stats = Counter()
    async with httpx.AsyncClient(headers={"User-Agent": sa.AUDIT_UA, "Accept-Language": "ru"}) as cl:
        for d in comps:
            with closing(seo.connect(path)) as c:
                known = {r["url"]: dict(r) for r in c.execute("SELECT * FROM seo_comp_pages WHERE project_id=? AND domain=?", (pid, d))}
            first_run = not known
            try:
                _, _, smap, _ = await sa.robots_and_sitemaps(cl, f"https://{d}")
            except Exception:  # noqa: BLE001
                smap = []
            smap_set = {u for u in smap if sp.domain_match(urlsplit(u).hostname or "", d)}
            new_pages = [u for u in smap_set if u not in known]
            removed = [u for u, r in known.items() if r["in_sitemap"] and not r["removed"] and u not in smap_set] if smap_set else []
            fetched: dict[str, dict[str, Any]] = {}
            for u in (new_pages[:max_new_fetch] if not first_run else []):
                fetched[u] = await sa.snapshot(cl, u, sp.norm_host(d))
                await asyncio.sleep(0.3)
            for u in list(serp_urls.get(d, set()))[:30]:
                fetched[u] = await sa.snapshot(cl, u, sp.norm_host(d))
                await asyncio.sleep(0.3)
            with closing(seo.connect(path)) as c:
                for u in smap_set:
                    c.execute("INSERT INTO seo_comp_pages(project_id,domain,url,in_sitemap,first_seen,last_seen) VALUES(?,?,?,1,?,?) "
                              "ON CONFLICT(project_id,domain,url) DO UPDATE SET in_sitemap=1, last_seen=excluded.last_seen, removed=0",
                              (pid, d, u, today, today))
                for u in removed:
                    c.execute("UPDATE seo_comp_pages SET removed=1 WHERE project_id=? AND domain=? AND url=?", (pid, d, u))
                    c.execute("INSERT INTO seo_comp_changes(project_id,domain,date,url,kind,old,new,created_at) VALUES(?,?,?,?,?,?,?,?)",
                              (pid, d, today, u, "removed_page", None, None, time.time()))
                    stats["removed"] += 1
                for u in (new_pages if not first_run else []):
                    snap = fetched.get(u, {})
                    cluster = match_cluster((snap.get("title") or "") + " " + (snap.get("h1") or ""), cls) if snap else ""
                    c.execute("INSERT INTO seo_comp_changes(project_id,domain,date,url,kind,old,new,cluster,created_at) VALUES(?,?,?,?,?,?,?,?,?)",
                              (pid, d, today, u, "new_page", None, snap.get("title") or "", cluster, time.time()))
                    stats["new"] += 1
                    if cluster:
                        alerts.append(f"🆕 {d} добавил страницу под кластер {cluster}: {snap.get('title') or u}\n{u}")
                for u, snap in fetched.items():
                    old = known.get(u)
                    in_serp = int(u in serp_urls.get(d, set()))
                    if old and in_serp and old.get("checked_at"):
                        for f in ("title", "h1", "status"):
                            ov, nv = old.get(f), snap.get(f)
                            if (ov or "") != (nv or "") and nv is not None:
                                c.execute("INSERT INTO seo_comp_changes(project_id,domain,date,url,kind,old,new,created_at) VALUES(?,?,?,?,?,?,?,?)",
                                          (pid, d, today, u, f, None if ov is None else str(ov)[:500], str(nv)[:500], time.time()))
                                stats["changed"] += 1
                                if f == "title":
                                    alerts.append(f"✏️ {d} сменил title страницы из нашей выдачи: «{str(ov)[:70]}» → «{str(nv)[:70]}»\n{u}")
                    c.execute("INSERT INTO seo_comp_pages(project_id,domain,url,title,h1,status,in_serp,first_seen,last_seen,checked_at) "
                              "VALUES(?,?,?,?,?,?,?,?,?,?) ON CONFLICT(project_id,domain,url) DO UPDATE SET title=excluded.title, h1=excluded.h1, "
                              "status=excluded.status, in_serp=excluded.in_serp, last_seen=excluded.last_seen, checked_at=excluded.checked_at",
                              (pid, d, u, snap.get("title") or "", snap.get("h1") or "", snap.get("status"), in_serp, today, today, time.time()))
                c.commit()
            stats["domains"] += 1
    if alerts:
        text = f"SEO · {p['domain']} · конкуренты ({len(alerts)}):\n\n" + "\n\n".join(alerts[:12])
        if st.get("tg_bot_token") and st.get("tg_chat"):
            try:
                await seo.send_telegram(st["tg_bot_token"], st["tg_chat"], text)
            except Exception as exc:  # noqa: BLE001
                print(f"[seo] telegram (конкуренты): {exc}", flush=True)
        if notify and p["created_by"]:
            try:
                notify(int(p["created_by"]), f"SEO: конкуренты {p['domain']}", f"{len(alerts)} изменений у конкурентов", "#/seo-dossier")
            except Exception:  # noqa: BLE001
                pass
    return {"ok": True, **{k: stats.get(k, 0) for k in ("domains", "new", "removed", "changed")}, "alerts": len(alerts)}


# ---------- 6. ТЗ → черновик страницы ----------
DRAFT_SYSTEM = ("Ты SEO-копирайтер. Пишешь полезные, конкретные тексты для страниц сайта на русском языке без воды и без выдуманных "
                "фактов, цен, отзывов и цифр. Структура — по ТЗ. Ключевые фразы вставляй естественно, без переспама.")


def draft_prompt(p: sqlite3.Row, tz: dict[str, Any], brand: str) -> str:
    lsi = ", ".join(x["lemma"] for x in tz.get("lsi", [])[:40])
    h2 = "\n".join("- " + h for h in tz.get("h2_common", [])[:15])
    qs = "\n".join("- " + q for q in tz.get("questions", [])[:10])
    ours = tz.get("ours") or {}
    return f"""Сайт: {p['domain']} ({brand or p['name']}). Страница: {ours.get('url') or '—'}.
Главный запрос: «{tz.get('keyword', '')}». Объём текста: около {tz.get('target_words') or 1000} слов.
Частые подзаголовки H2 у сайтов из ТОП-10:
{h2 or '- нет данных'}
Вопросы пользователей (из H2/H3 конкурентов):
{qs or '- нет данных'}
Слова, которые встречаются у большинства страниц ТОП (используй по смыслу): {lsi or '—'}
У {round(100 * (tz.get('share') or {}).get('faq', 0))} % страниц ТОП есть FAQ, у {round(100 * (tz.get('share') or {}).get('tables', 0))} % — таблицы.

Сделай черновик страницы в Markdown строго в таком виде:
TITLE: <до 65 символов, с главным запросом>
DESCRIPTION: <до 160 символов>
H1: <заголовок>
---
<текст страницы с подзаголовками ## и ###, списками и, если уместно, таблицей Markdown>
## Частые вопросы
### <вопрос>
<ответ>
(4–6 вопросов)
Не придумывай цены, сроки, статистику и названия клиентов — где нужны конкретные данные, поставь пометку [уточнить]."""


def parse_draft(text: str) -> dict[str, Any]:
    meta = {}
    for key in ("TITLE", "DESCRIPTION", "H1"):
        m = re.search(rf"^\s*{key}\s*:\s*(.+)$", text, re.M)
        meta[key.lower()] = m.group(1).strip() if m else ""
    body = text.split("\n---", 1)[1].strip() if "\n---" in text else text
    faq = re.findall(r"^###\s+(.+\?)\s*\n+([^#]+)", body.split("## Частые вопросы", 1)[1] if "## Частые вопросы" in body else "", re.M)
    schema = {"@context": "https://schema.org", "@type": "FAQPage", "mainEntity": [
        {"@type": "Question", "name": q.strip(), "acceptedAnswer": {"@type": "Answer", "text": " ".join(a.split())}} for q, a in faq]} if faq else None
    return {**meta, "body": body, "faq_schema": schema, "words": len(sem.tokens(body)), "todo": body.count("[уточнить]")}


async def make_draft(path: Path, pid: int, draft_id: int) -> None:
    with closing(seo.connect(path)) as c:
        d = c.execute("SELECT * FROM seo_drafts WHERE id=?", (draft_id,)).fetchone()
        p = _p(c, pid)
        st = seo.get_settings(c, pid)
        a = c.execute("SELECT * FROM seo_top_analysis WHERE id=? AND project_id=? AND status='done'", (d["analysis_id"], pid)).fetchone()
    try:
        if not a:
            raise LLMError("Нет готового «Анализа ТОП» по кластеру — запустите его во вкладке «Анализ ТОП и ТЗ»")
        tz = json.loads(a["result"] or "{}")
        brand = (st.get("brand_terms") or "").split(",")[0].strip()
        words = int(tz.get("target_words") or 1000)
        text, tokens, cost = await llm(path, pid, DRAFT_SYSTEM, draft_prompt(p, tz, brand), max_tokens=min(7000, int(words * 3) + 800),
                                       temperature=0.4, note=f"черновик: {tz.get('keyword', '')}")
        meta = parse_draft(text)
        with closing(seo.connect(path)) as c:
            c.execute("UPDATE seo_drafts SET status='done', content=?, meta=?, tokens=?, cost=?, url=? WHERE id=?",
                      (meta.pop("body"), json.dumps(meta, ensure_ascii=False), tokens, cost, (tz.get("ours") or {}).get("url") or d["url"], draft_id))
            c.commit()
    except Exception as exc:  # noqa: BLE001
        with closing(seo.connect(path)) as c:
            c.execute("UPDATE seo_drafts SET status='error', error=? WHERE id=?", (str(exc)[:500], draft_id))
            c.commit()


def draft_html(d: sqlite3.Row) -> str:
    """Черновик в HTML (для вставки в CMS): простое преобразование Markdown + JSON-LD FAQ."""
    import html as H
    meta = json.loads(d["meta"] or "{}")
    lines, out, in_list, in_table = d["content"].splitlines(), [], False, False
    for ln in lines:
        s = ln.rstrip()
        if s.startswith("|"):
            cells = [H.escape(x.strip()) for x in s.strip("|").split("|")]
            if all(re.fullmatch(r":?-{2,}:?", x) for x in cells):
                continue
            if not in_table:
                out.append("<table>")
                in_table = True
            out.append("<tr>" + "".join(f"<td>{x}</td>" for x in cells) + "</tr>")
            continue
        if in_table:
            out.append("</table>")
            in_table = False
        if re.match(r"^\s*[-*]\s+", s):
            if not in_list:
                out.append("<ul>")
                in_list = True
            item = re.sub(r"^\s*[-*]\s+", "", s)
            out.append(f"<li>{H.escape(item)}</li>")
            continue
        if in_list:
            out.append("</ul>")
            in_list = False
        m = re.match(r"^(#{2,4})\s+(.+)$", s)
        if m:
            lv = len(m.group(1))
            out.append(f"<h{lv}>{H.escape(m.group(2))}</h{lv}>")
        elif s.strip():
            out.append(f"<p>{H.escape(s)}</p>")
    if in_list:
        out.append("</ul>")
    if in_table:
        out.append("</table>")
    body = "\n".join(out)
    body = re.sub(r"\*\*(.+?)\*\*", r"<strong>\1</strong>", body)
    schema = f'\n<script type="application/ld+json">{json.dumps(meta["faq_schema"], ensure_ascii=False)}</script>' if meta.get("faq_schema") else ""
    return (f"<!-- title: {H.escape(meta.get('title', ''))} -->\n<!-- description: {H.escape(meta.get('description', ''))} -->\n"
            f"<h1>{H.escape(meta.get('h1', ''))}</h1>\n{body}{schema}\n")


# ---------- 7. перелинковка ----------
def linking(c: sqlite3.Connection, pid: int) -> dict[str, Any]:
    p = _p(c, pid)
    a = c.execute("SELECT id, started_at FROM seo_audits WHERE project_id=? AND status='done' ORDER BY id DESC LIMIT 1", (pid,)).fetchone()
    if not a:
        return {"audit": None, "targets": [], "summary": {}}
    pages: dict[str, dict[str, Any]] = {}
    for r in c.execute("SELECT url, data FROM seo_audit_pages WHERE audit_id=?", (a["id"],)):
        d = json.loads(r["data"])
        if d.get("status") == 200 and d.get("html_page") and not d.get("noindex") and not d.get("blocked"):
            pages[sp.url_key(d.get("final_url") or r["url"])] = d
    if not any("lemmas" in d for d in pages.values()):
        return {"audit": dict(a), "targets": [], "summary": {}, "need_rerun": True}
    # слова шаблона (меню, подвал, баннер cookie) есть почти на всех страницах — по ним тематику не сравниваем
    df = Counter(lm for d in pages.values() for lm in set(d.get("lemmas") or []))
    boiler = {lm for lm, n in df.items() if n > 0.9 * len(pages)} if len(pages) >= 10 else set()
    inbound: dict[str, list[tuple[str, str]]] = defaultdict(list)
    for key, d in pages.items():
        for to, anchor in d.get("out_links") or []:
            if to != key:
                inbound[to].append((key, anchor))
    from . import seo_insights as si
    gain = {r["cluster"]: r["gain"] for r in si.forecast(c, pid, "yandex", seo.regions_of(p)[0])["rows"]}
    targets = []
    for cl in c.execute("SELECT * FROM seo_clusters WHERE project_id=? AND url!=''", (pid,)):
        tkey = sp.url_key(abs_url(p, cl["url"]))
        kws = c.execute("SELECT phrase, freq_exact, priority FROM seo_keywords WHERE project_id=? AND cluster=? AND kind='track' "
                        "ORDER BY COALESCE(freq_exact,0) DESC", (pid, cl["code"])).fetchall()
        if not kws or tkey not in pages:
            continue
        lem = set().union(*(sem.content_lemmas(k["phrase"]) for k in kws)) - boiler
        if len(lem) < 2:
            lem = set().union(*(sem.content_lemmas(k["phrase"]) for k in kws))
        have = list(dict.fromkeys(inbound.get(tkey, [])))          # одна страница с одним анкором — один раз (меню повторяется)
        linked_from = {f for f, _ in have}
        used = Counter(x.lower() for _, x in have if x)
        phrases = [k["phrase"] for k in kws]
        exact_share = sum(n for a_, n in used.items() if a_ in {x.lower() for x in phrases}) / max(1, sum(used.values()))
        cands = []
        for key, d in pages.items():
            if key == tkey or key in linked_from or SERVICE_PAGE.search(key):
                continue
            pl = set(d.get("lemmas") or []) - boiler
            common = lem & pl
            score = len(common) / max(1, len(lem))
            if len(common) >= 2 and score >= 0.34:
                cands.append((score, len(inbound.get(key, [])), key, d))
        cands.sort(key=lambda x: (-x[0], -x[1]))
        sugg = []
        for i, (score, inl, key, d) in enumerate(cands[:6]):
            fresh = [x for x in phrases if x.lower() not in used] or phrases
            anchor = fresh[i % min(3, len(fresh))]
            if exact_share > 0.25:     # точных анкоров уже много — разбавляем
                anchor = ["подробнее о том, как ", "сервис: ", "читайте: "][i % 3] + anchor
            sugg.append({"from": d.get("final_url") or key, "from_title": d.get("title", ""), "score": round(score, 2),
                         "from_inlinks": inl, "anchor": anchor, "common": sorted(lem & set(d.get("lemmas") or []))[:8]})
        targets.append({"cluster": cl["code"], "name": cl["name"], "url": abs_url(p, cl["url"]), "inlinks": len(linked_from),
                        "anchors": used.most_common(6), "exact_share": round(100 * exact_share), "gain": gain.get(cl["code"], 0),
                        "priority": min((k["priority"] for k in kws), default="P3"), "suggestions": sugg})
    targets.sort(key=lambda t: (t["priority"], -t["gain"], t["inlinks"]))
    return {"audit": dict(a), "targets": targets,
            "summary": {"targets": len(targets), "weak": sum(1 for t in targets if t["inlinks"] <= 2),
                        "suggestions": sum(len(t["suggestions"]) for t in targets)}}


# ---------- 8. ИИ-ассистент ----------
ASSIST_SYSTEM = ("Ты SEO-аналитик проекта. Отвечай по-русски, коротко и по делу, только на основе данных из блока ДАННЫЕ. "
                 "Приводи конкретные цифры, даты, запросы и страницы. Если данных для ответа нет — так и скажи и подскажи, "
                 "какую вкладку или проверку запустить. Не придумывай. В конце — 1–3 конкретных действия.")


def assistant_context(c: sqlite3.Connection, pid: int, question: str) -> str:
    from . import seo_insights as si, seo_reports as sr, seo_audit as sa
    p = _p(c, pid)
    region = seo.regions_of(p)[0]
    ctx: dict[str, Any] = {"проект": {"домен": p["domain"], "регионы": p["regions"], "сегодня": seo.today()}}
    dist = si.distribution(c, pid, "yandex", region)
    ctx["распределение"] = {"дата": dist["date"], "ключей": dist["total"], **dist["cumulative"], "средняя": dist["avg_pos"],
                            "кластеры": [{k: x[k] for k in ("cluster", "name", "keywords", "avg_pos", "top10", "visibility")} for x in dist["clusters"][:20]]}
    cmp = si.compare(c, pid, "yandex", region)
    moved = [r for r in cmp["rows"] if r["delta"]][:15]
    ctx["изменения_позиций"] = {"было": cmp["d1"], "стало": cmp["d2"], "итог": cmp["summary"],
                                "ключи": [{"запрос": r["phrase"], "кластер": r["cluster"], "было": r["pos1"], "стало": r["pos2"]} for r in moved]}
    tg = si.target_report(c, pid, "yandex", region)
    ctx["целевые_страницы"] = {"итог": tg["summary"], "не_та_страница": [{"запрос": r["phrase"], "целевая": r["target"], "в_выдаче": r["url"]}
                                                                         for r in tg["rows"] if r["status"] == "mismatch"][:8]}
    vol = si.volatility(c, pid, "yandex", region, 30)["points"][-7:]
    ctx["апдейты"] = vol
    ctx["события_и_эффект"] = [{"дата": e["date"], "страница": e["url"], "что": e["title"], "эффект": e["effect"]}
                               for e in effects_report(c, pid, "yandex", region, 60)["events"][:10]]
    ctx["прогноз"] = [{k: r[k] for k in ("cluster", "name", "freq", "now", "potential", "gain")} for r in si.forecast(c, pid, "yandex", region)["rows"][:8]]
    ctx["кандидаты_в_конкуренты"] = [{k: r[k] for k in ("domain", "keywords", "share")} for r in si.competitor_suggestions(c, pid, "yandex", region)["rows"][:5]]
    ai = si.ai_report(c, pid)
    ctx["ответы_ии"] = {"проверено": ai["checked"], "бренд_%": ai["brand_share"], "наш_сайт_%": ai["ours_share"], "конкуренты": ai["competitors"][:5]}
    au = sa.audit_report(c, pid)
    ctx["техаудит"] = {"страниц": (au.get("audit") or {}).get("pages"), "проблемы": [(i["label"], i["pages"]) for i in au.get("issues", [])[:10]]}
    ctx["изменения_конкурентов"] = [dict(r) for r in c.execute(
        "SELECT domain, date, kind, url, new, cluster FROM seo_comp_changes WHERE project_id=? ORDER BY id DESC LIMIT 10", (pid,))]
    d = sr.dashboard(c, pid, region)
    ctx["вебмастер"] = {"недели": d["webmaster"]["weeks"][-4:], "сводка": d["webmaster"]["summary"]}
    ctx["ссылки"] = d["links"]
    ctx["расход"] = {"месяц": d["spend"]["month"], "бюджет": d["spend"]["budget"]}
    codes = {r["code"] for r in c.execute("SELECT code FROM seo_clusters WHERE project_id=?", (pid,))}
    asked = {x.upper() for x in re.findall(r"\b[A-ZА-Я]\d{2}\b", question.upper()) if x.upper() in codes}
    if asked:
        t = seo.positions_table(c, pid, "yandex", region, 7)
        ctx["кластер_подробно"] = {"даты": t["dates"], "ключи": [{"запрос": r["phrase"], "кластер": r["cluster"], "позиции": r["positions"], "страница": r["url"]}
                                                                  for r in t["rows"] if r["cluster"] in asked][:40]}
    return json.dumps(ctx, ensure_ascii=False, default=str)


async def ask(path: Path, pid: int, user_id: int, question: str) -> dict[str, Any]:
    with closing(seo.connect(path)) as c:
        ctx = assistant_context(c, pid, question)
        hist = c.execute("SELECT role, text FROM seo_chat WHERE project_id=? AND user_id=? ORDER BY id DESC LIMIT 6", (pid, user_id)).fetchall()[::-1]
        c.execute("INSERT INTO seo_chat(project_id,user_id,role,text,created_at) VALUES(?,?,?,?,?)", (pid, user_id, "user", question[:2000], time.time()))
        c.commit()
    convo = "\n".join(f"{'Пользователь' if h['role'] == 'user' else 'Ассистент'}: {h['text'][:1500]}" for h in hist)
    user_msg = f"ДАННЫЕ (JSON):\n{ctx}\n\n" + (f"ПРЕДЫДУЩИЙ РАЗГОВОР:\n{convo}\n\n" if convo else "") + f"ВОПРОС: {question}"
    try:
        text, tokens, cost = await llm(path, pid, ASSIST_SYSTEM, user_msg, max_tokens=1500, temperature=0.2, note="ассистент")
    except LLMError as exc:
        text, tokens, cost = f"Не получилось ответить: {exc}", 0, 0.0
    with closing(seo.connect(path)) as c:
        cid = c.execute("INSERT INTO seo_chat(project_id,user_id,role,text,tokens,cost,created_at) VALUES(?,?,?,?,?,?,?)",
                        (pid, user_id, "assistant", text, tokens, cost, time.time())).lastrowid
        c.commit()
    return {"id": cid, "answer": text, "tokens": tokens, "cost": cost}


# ---------- ежедневно ----------
async def daily(path: Path, pid: int, notify: Callable | None = None) -> None:
    with closing(seo.connect(path)) as c:
        if c.execute("SELECT 1 FROM seo_tasks WHERE project_id=? AND kind='growth_daily' AND date=?", (pid, seo.today())).fetchone():
            return
        st = seo.get_settings(c, pid)
        task = sem._task(c, pid, "growth_daily", "ежедневно: слежка за конкурентами")
    note = "слежка за конкурентами выключена"
    if st.get("comp_watch"):
        r = await watch_competitors(path, pid, notify)
        note = f"конкуренты: доменов {r.get('domains', 0)}, новых страниц {r.get('new', 0)}, удалено {r.get('removed', 0)}, изменений {r.get('changed', 0)}"
    with closing(seo.connect(path)) as c:
        sem._finish(c, task, 0, 0, 0, note)


# ---------- API ----------
class NoteIn(BaseModel):
    date: str = Field(default="", max_length=10)
    url: str = Field(default="", max_length=1000)
    title: str = Field(min_length=2, max_length=300)
    detail: str = Field(default="", max_length=1000)


class DraftIn(BaseModel):
    analysis_id: int


class AskIn(BaseModel):
    question: str = Field(min_length=2, max_length=2000)


class DateIn(BaseModel):
    date: str = Field(pattern=r"^\d{4}-\d{2}-\d{2}$")


def register(router: APIRouter, path: Path, principal_dep: Callable, user: Callable, editor: Callable, proj: Callable,
             notify: Callable | None = None) -> None:
    init_growth(path)

    def need_user(principal: dict = Depends(principal_dep)) -> dict:
        user(principal)
        return principal

    def need_editor(principal: dict = Depends(principal_dep)) -> dict:
        editor(principal)
        return principal

    locks: dict[tuple[int, str], asyncio.Lock] = {}

    def bg(pid: int, kind: str, factory: Callable[[], Any]) -> dict[str, Any]:
        lock = locks.setdefault((pid, kind), asyncio.Lock())
        if lock.locked():
            raise HTTPException(status_code=409, detail="Эта задача по проекту уже идёт")

        async def job() -> None:
            async with lock:
                try:
                    await factory()
                except Exception as exc:  # noqa: BLE001
                    print(f"[seo] {kind}, проект {pid}: {type(exc).__name__}: {exc}", flush=True)
        asyncio.get_event_loop().create_task(job())
        return {"started": True}

    def reg(p: sqlite3.Row, region: int) -> int:
        return region or seo.regions_of(p)[0]

    @router.get("/projects/{pid}/effects")
    def get_effects(pid: int, engine: str = "yandex", region: int = 0, days: int = 180, principal: dict = Depends(need_user)):
        with closing(seo.connect(path)) as c:
            p = proj(c, pid)
            return effects_report(c, pid, engine, reg(p, region), max(7, min(days, 365)))

    @router.post("/projects/{pid}/events")
    def add_note(pid: int, body: NoteIn, principal: dict = Depends(need_editor)):
        with closing(seo.connect(path)) as c:
            p = proj(c, pid)
            log_event(c, pid, abs_url(p, body.url) if body.url else "", "note", body.title, body.detail, body.date or None)
            c.commit()
        return {"ok": True}

    @router.delete("/projects/{pid}/events/{eid}")
    def del_note(pid: int, eid: int, principal: dict = Depends(need_editor)):
        with closing(seo.connect(path)) as c:
            c.execute("DELETE FROM seo_events WHERE id=? AND project_id=? AND kind='note'", (eid, pid))
            c.commit()
        return {"deleted": True}

    @router.get("/projects/{pid}/ai-sources")
    def get_ai_sources(pid: int, principal: dict = Depends(need_user)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
            return ai_sources(c, pid)

    @router.post("/projects/{pid}/ai-visibility/{cid}/recommend")
    async def post_reco(pid: int, cid: int, principal: dict = Depends(need_editor)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
        return await ai_recommend(path, pid, cid)

    @router.get("/projects/{pid}/updates/{date}")
    def get_explain(pid: int, date: str, principal: dict = Depends(need_user)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
            r = c.execute("SELECT * FROM seo_update_explain WHERE project_id=? AND date=?", (pid, date)).fetchone()
            return {"status": r["status"], "error": r["error"], **json.loads(r["result"] or "{}")} if r else {"status": "none"}

    @router.post("/projects/{pid}/updates/explain")
    async def post_explain(pid: int, body: DateIn, principal: dict = Depends(need_editor)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
        return bg(pid, "explain", lambda: explain_update(path, pid, body.date))

    @router.get("/projects/{pid}/dossier")
    def get_dossier(pid: int, domain: str, engine: str = "yandex", region: int = 0, principal: dict = Depends(need_user)):
        with closing(seo.connect(path)) as c:
            p = proj(c, pid)
            return dossier(c, pid, domain, engine, reg(p, region))

    @router.get("/projects/{pid}/competitor-changes")
    def get_comp_changes(pid: int, days: int = 30, principal: dict = Depends(need_user)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
            return {"changes": [dict(r) for r in c.execute("SELECT * FROM seo_comp_changes WHERE project_id=? AND date>=? ORDER BY id DESC LIMIT 500",
                                                            (pid, d_add(seo.today(), -max(1, min(days, 365)))))]}

    @router.post("/projects/{pid}/competitors/watch")
    async def post_watch(pid: int, principal: dict = Depends(need_editor)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
        return bg(pid, "comp_watch", lambda: watch_competitors(path, pid, notify))

    @router.get("/projects/{pid}/drafts")
    def list_drafts(pid: int, principal: dict = Depends(need_user)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
            out = []
            for r in c.execute("SELECT * FROM seo_drafts WHERE project_id=? ORDER BY id DESC LIMIT 50", (pid,)):
                d = dict(r)
                d["meta"] = json.loads(d["meta"] or "{}")
                out.append(d)
            ready = [{"id": r["id"], "cluster": r["cluster"], "keyword": json.loads(r["result"] or "{}").get("keyword", ""),
                      "target_words": r["target_words"]}
                     for r in c.execute("SELECT * FROM seo_top_analysis WHERE project_id=? AND status='done' ORDER BY id DESC LIMIT 50", (pid,))]
            st = seo.get_settings(c, pid)
            return {"items": out, "analyses": ready, "price_per_1000": float(st.get("price_llm") or 1.2)}

    @router.post("/projects/{pid}/drafts")
    async def post_draft(pid: int, body: DraftIn, principal: dict = Depends(need_editor)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
            a = c.execute("SELECT * FROM seo_top_analysis WHERE id=? AND project_id=? AND status='done'", (body.analysis_id, pid)).fetchone()
            if not a:
                raise HTTPException(status_code=422, detail="Анализ ТОП не найден или не готов")
            did = c.execute("INSERT INTO seo_drafts(project_id,cluster,analysis_id,created_at) VALUES(?,?,?,?)",
                            (pid, a["cluster"], a["id"], time.time())).lastrowid
            c.commit()
        bg(pid, f"draft{did}", lambda: make_draft(path, pid, did))
        return {"id": did}

    @router.get("/projects/{pid}/drafts/{did}/download")
    def download_draft(pid: int, did: int, fmt: str = "md", principal: dict = Depends(need_user)):
        with closing(seo.connect(path)) as c:
            d = c.execute("SELECT * FROM seo_drafts WHERE id=? AND project_id=? AND status='done'", (did, pid)).fetchone()
            if not d:
                raise HTTPException(status_code=404, detail="Черновик не найден")
        meta = json.loads(d["meta"] or "{}")
        if fmt == "html":
            return Response(draft_html(d), media_type="text/html; charset=utf-8", headers=seo.disposition(f"draft-{d['cluster']}-{did}.html"))
        md = f"Title: {meta.get('title', '')}\nDescription: {meta.get('description', '')}\n\n# {meta.get('h1', '')}\n\n{d['content']}\n"
        return Response(md, media_type="text/markdown; charset=utf-8", headers=seo.disposition(f"draft-{d['cluster']}-{did}.md"))

    @router.post("/projects/{pid}/drafts/{did}/published")
    def draft_published(pid: int, did: int, principal: dict = Depends(need_editor)):
        """Черновик опубликован: событие для «Эффекта правок» и страница — в переобход с решением «отправлять»."""
        from . import seo_audit as sa
        with closing(seo.connect(path)) as c:
            p = proj(c, pid)
            d = c.execute("SELECT * FROM seo_drafts WHERE id=? AND project_id=?", (did, pid)).fetchone()
            if not d:
                raise HTTPException(status_code=404, detail="Черновик не найден")
            url = abs_url(p, d["url"])
            c.execute("UPDATE seo_drafts SET published_at=? WHERE id=?", (time.time(), did))
            if url:
                log_event(c, pid, url, "draft", f"Опубликован черновик кластера {d['cluster']}")
                sa.add_recrawl_candidate(c, pid, url, "черновик")
                c.execute("UPDATE seo_recrawl SET decision='send' WHERE project_id=? AND url=?", (pid, url))
            c.commit()
        return {"ok": True, "url": url}

    @router.delete("/projects/{pid}/drafts/{did}")
    def del_draft(pid: int, did: int, principal: dict = Depends(need_editor)):
        with closing(seo.connect(path)) as c:
            c.execute("DELETE FROM seo_drafts WHERE id=? AND project_id=?", (did, pid))
            c.commit()
        return {"deleted": True}

    @router.get("/projects/{pid}/linking")
    def get_linking(pid: int, principal: dict = Depends(need_user)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
            return linking(c, pid)

    @router.get("/projects/{pid}/assistant")
    def get_chat(pid: int, principal: dict = Depends(need_user)):
        uid = user(principal)
        with closing(seo.connect(path)) as c:
            proj(c, pid)
            return {"messages": [dict(r) for r in c.execute("SELECT id, role, text, tokens, cost, created_at FROM seo_chat WHERE project_id=? AND user_id=? "
                                                            "ORDER BY id DESC LIMIT 40", (pid, uid))][::-1]}

    @router.post("/projects/{pid}/assistant")
    async def post_chat(pid: int, body: AskIn, principal: dict = Depends(need_user)):
        uid = user(principal)
        with closing(seo.connect(path)) as c:
            proj(c, pid)
        return await ask(path, pid, uid, body.question.strip())

    @router.delete("/projects/{pid}/assistant")
    def clear_chat(pid: int, principal: dict = Depends(need_user)):
        uid = user(principal)
        with closing(seo.connect(path)) as c:
            c.execute("DELETE FROM seo_chat WHERE project_id=? AND user_id=?", (pid, uid))
            c.commit()
        return {"deleted": True}
