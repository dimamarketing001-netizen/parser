"""SEO, этап 3 (2026-12-01): ссылочный профиль.

* Свои входящие ссылки — Яндекс Вебмастер API v4 (OAuth-токен со скоупом webmaster:hostinfo, живёт 6 мес.):
  примеры внешних ссылок (до 100 за запрос), история общего числа ссылок (LINKS_TOTAL_COUNT), битые внутренние
  ссылки. «Битые входящие» API не отдаёт — считаем сами: внешняя ссылка ведёт на нашу страницу с кодом ≥ 400.
* Доноры конкурентов — адаптеры BacklinkProvider:
    - mentions: Search API (синхронно) — "домен" ~~ site:домен и бренд ~~ site:домен (оператор -site: Search API игнорирует) → страницы-кандидаты,
      краулер проверяет, есть ли на них ссылка на конкурента;
    - платный API (Ahrefs / Majestic / Serpstat) — подключается ключом (пока не настроен);
    - Common Crawl (граф хостов, WAT) — квартальная пакетная задача (в плане).
* Проверка ссылки краулером: код донора, есть ли ссылка на цель, анкор, rel (follow / nofollow / ugc / sponsored),
  noindex (meta и X-Robots-Tag), запрет в robots.txt, редирект, индексация донора (Search API, запрос url:).
* Наши размещения: live / lost / redirect, дата проверки, алерт в Telegram при потере.
* Анкоры: точные / разбавленные / бренд / URL / безанкорные; подсветка, если точных больше 25 %.
"""
from __future__ import annotations

import asyncio
import json
import re
import sqlite3
import time
from collections import Counter, defaultdict
from contextlib import closing
from pathlib import Path
from typing import Any, Callable
from urllib.parse import urljoin, urlsplit

import httpx
from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field

from . import seo
from . import seo_providers as sp
from . import seo_semantics as sem

WM_BASE = "https://api.webmaster.yandex.net/v4"
WM_PAGE = 100
WM_MAX = 3000                  # столько примеров ссылок забираем за синхронизацию
CHECK_PAUSE = 0.4
CHECK_PARALLEL = 8             # проверок донорских страниц одновременно (разные сайты)
CHECK_TIMEOUT = 12             # секунд на страницу донора
MENTIONS_PER_COMP = 40         # страниц-кандидатов на конкурента
EXACT_LIMIT = 0.25             # доля точных анкоров, выше которой — предупреждение
GENERIC_ANCHORS = {"здесь", "тут", "сайт", "ссылка", "подробнее", "читать", "далее", "перейти", "источник", "click", "here",
                   "link", "more", "по ссылке", "на сайте", "этот сайт", "по этой ссылке", "узнать больше", "читать далее", "источник:"}
LINKS_SCHEMA = """
CREATE TABLE IF NOT EXISTS seo_backlinks (
    id INTEGER PRIMARY KEY AUTOINCREMENT, project_id INTEGER NOT NULL REFERENCES seo_projects(id) ON DELETE CASCADE,
    target_domain TEXT NOT NULL, source_url TEXT NOT NULL, target_url TEXT NOT NULL DEFAULT '', anchor TEXT,
    rel TEXT NOT NULL DEFAULT '', status TEXT NOT NULL DEFAULT 'unknown', source TEXT NOT NULL DEFAULT '',
    http_code INTEGER, noindex INTEGER, robots_blocked INTEGER, discovery_date TEXT, first_seen TEXT NOT NULL,
    last_seen TEXT NOT NULL, checked_at REAL, UNIQUE(project_id, target_domain, source_url, target_url));
CREATE INDEX IF NOT EXISTS ix_seo_bl_target ON seo_backlinks(project_id, target_domain);
CREATE TABLE IF NOT EXISTS seo_link_history (project_id INTEGER NOT NULL, date TEXT NOT NULL, total INTEGER, source TEXT NOT NULL,
    PRIMARY KEY(project_id, date, source));
CREATE TABLE IF NOT EXISTS seo_broken (
    project_id INTEGER NOT NULL, kind TEXT NOT NULL, source_url TEXT NOT NULL, destination_url TEXT NOT NULL,
    http_code INTEGER, reason TEXT NOT NULL DEFAULT '', discovery_date TEXT, checked_at REAL,
    PRIMARY KEY(project_id, kind, source_url, destination_url));
CREATE TABLE IF NOT EXISTS seo_link_placements (
    id INTEGER PRIMARY KEY AUTOINCREMENT, project_id INTEGER NOT NULL REFERENCES seo_projects(id) ON DELETE CASCADE,
    donor_url TEXT NOT NULL, target_url TEXT NOT NULL DEFAULT '', anchor TEXT NOT NULL DEFAULT '', price REAL,
    placed_at TEXT, status TEXT NOT NULL DEFAULT 'new', http_code INTEGER, rel TEXT NOT NULL DEFAULT '',
    found_anchor TEXT, noindex INTEGER, robots_blocked INTEGER, indexed INTEGER, checked_at REAL, note TEXT NOT NULL DEFAULT '',
    alerted INTEGER NOT NULL DEFAULT 0, created_at REAL NOT NULL);
CREATE TABLE IF NOT EXISTS seo_donor_trust (project_id INTEGER NOT NULL REFERENCES seo_projects(id) ON DELETE CASCADE,
    host TEXT NOT NULL, score INTEGER, label TEXT NOT NULL DEFAULT '', data TEXT NOT NULL DEFAULT '{}', checked_at REAL NOT NULL,
    PRIMARY KEY(project_id, host));
"""
# ---------- 15a. доверие к донору (аналог Checktrust по открытым признакам) ----------
SPAM_RE = re.compile(r"(казино|casino|ставк[аи] на спорт|букмекер|1xbet|vavada|pin-?up|порно|porn|xxx|viagra|виагр|эскорт|"
                     r"микрозайм|займ без|кредит без|ставки онлайн|слоты|slots|joycasino|азино)", re.I)
SELL_RE = re.compile(r"(размещение статей|разместить статью|гостевой пост|прайс на размещение|купить ссылк|продажа ссылок|"
                     r"sape|miralinks|gogetlinks|collaborator\.pro|размещение ссылок)", re.I)
WAYBACK_CDX = "https://web.archive.org/cdx/search/cdx"


def trust_score(f: dict[str, Any]) -> tuple[int, str, list[str]]:
    """Оценка 0–100 по признакам: возраст, тематика, исходящие, спам, продажа ссылок, доступность, noindex."""
    s, why = 50, []
    age = f.get("age_years")
    if age is None:
        why.append("возраст неизвестен")
    elif age >= 5:
        s += 15
        why.append(f"сайту {age} лет (+15)")
    elif age >= 2:
        s += 8
        why.append(f"сайту {age} года (+8)")
    elif age < 1:
        s -= 10
        why.append("сайт моложе года (−10)")
    topic = float(f.get("topic") or 0)
    s += round(25 * topic)
    why.append(f"тематика совпадает на {round(100 * topic)} % (+{round(25 * topic)})")
    out = int(f.get("out_hosts") or 0)
    if out > 150:
        s -= 30
        why.append(f"{out} внешних доменов в ссылках на странице — похоже на линкопомойку (−30)")
    elif out > 60:
        s -= 15
        why.append(f"{out} внешних доменов в ссылках (−15)")
    elif out <= 20:
        s += 5
        why.append(f"мало исходящих ссылок ({out}) (+5)")
    if int(f.get("spam") or 0) >= 2:
        s -= 25
        why.append("спам-тематика: казино, ставки, займы и т. п. (−25)")
    if f.get("sells_links"):
        s -= 10
        why.append("на сайте продают размещение ссылок (−10)")
    if f.get("http_error"):
        s -= 30
        why.append("донор отдаёт ошибку (−30)")
    if f.get("noindex"):
        s -= 10
        why.append("страница закрыта noindex (−10)")
    if f.get("https"):
        s += 3
    s = max(0, min(100, s))
    return s, ("надёжный" if s >= 65 else "средний" if s >= 40 else "рискованный"), why


async def wayback_age(cl: httpx.AsyncClient, host: str) -> float | None:
    try:
        r = await cl.get(WAYBACK_CDX, params={"url": host, "limit": 1, "output": "json", "fl": "timestamp"}, timeout=20)
        rows = r.json() if r.status_code == 200 else []
    except (httpx.HTTPError, ValueError):
        return None
    if len(rows) < 2 or not rows[1]:
        return None
    ts = str(rows[1][0])
    try:
        first = time.mktime(time.strptime(ts[:8], "%Y%m%d"))
    except ValueError:
        return None
    return round((time.time() - first) / (365.25 * 86400), 1)


async def check_donor(cl: httpx.AsyncClient, host: str, page_url: str, project_lemmas: set[str]) -> dict[str, Any]:
    f: dict[str, Any] = {"host": host, "page": page_url}
    url = page_url or f"https://{host}/"
    try:
        r = await cl.get(url, timeout=CHECK_TIMEOUT, follow_redirects=True)
        f["http_code"] = r.status_code
        f["https"] = str(r.url).startswith("https://")
        f["http_error"] = r.status_code >= 400
        html_text = r.text[:sem.CRAWL_MAX_BYTES] if r.status_code < 400 else ""
    except httpx.HTTPError as exc:
        f.update(http_error=True, error=type(exc).__name__)
        html_text = ""
    if html_text:
        from bs4 import BeautifulSoup
        soup = BeautifulSoup(html_text, "html.parser")
        f["noindex"] = any("noindex" in (m.get("content") or "").lower()
                           for m in soup.find_all("meta", attrs={"name": re.compile("^(robots|yandex)$", re.I)}))
        hosts = set()
        for a in soup.find_all("a", href=True):
            h = urlsplit(urljoin(url, a["href"])).hostname or ""
            if h and not same_site(h, host):
                hosts.add(reg_domain(h))
        f["out_hosts"] = len(hosts)
        for t in soup(["script", "style", "noscript"]):
            t.decompose()
        text = " ".join(soup.get_text(" ").split())[:200_000]
        lem = await asyncio.to_thread(lambda: {sem.lemma(w)[0] for w in sem.tokens(text)[:20000]})
        f["topic"] = round(len(project_lemmas & lem) / len(project_lemmas), 2) if project_lemmas else 0
        f["spam"] = len(set(m.lower() for m in SPAM_RE.findall(text)))
        f["sells_links"] = bool(SELL_RE.search(text))
    f["age_years"] = await wayback_age(cl, host)
    score, label, why = trust_score(f)
    return {**f, "score": score, "label": label, "why": why}


async def run_trust(path: Path, pid: int, limit: int = 50, hosts: list[str] | None = None) -> dict[str, Any]:
    """Доверие к донорам: возможности (доноры конкурентов) и наши доноры — по одной странице на хост."""
    with closing(seo.connect(path)) as c:
        p = c.execute("SELECT * FROM seo_projects WHERE id=?", (pid,)).fetchone()
        cand: dict[str, str] = {}
        for o in opportunities(c, pid):
            cand.setdefault(o["donor"], o["pages"][0] if o["pages"] else "")
        for r in c.execute("SELECT source_url FROM seo_backlinks WHERE project_id=? AND target_domain=?", (pid, p["domain"])):
            cand.setdefault(sp.norm_host(r["source_url"]), r["source_url"])
        for r in c.execute("SELECT donor_url FROM seo_link_placements WHERE project_id=?", (pid,)):
            cand.setdefault(sp.norm_host(r["donor_url"]), r["donor_url"])
        if hosts:
            want = {sp.norm_host(h) for h in hosts}
            cand = {h: u for h, u in cand.items() if h in want} or {h: "" for h in want}
        fresh = {r["host"] for r in c.execute("SELECT host FROM seo_donor_trust WHERE project_id=? AND checked_at>?",
                                               (pid, time.time() - 30 * 86400))}
        todo = [(h, u) for h, u in cand.items() if hosts or h not in fresh][:max(1, limit)]
        lem: set[str] = set()
        for k in c.execute("SELECT phrase FROM seo_keywords WHERE project_id=? AND kind='track'", (pid,)):
            lem |= sem.content_lemmas(k["phrase"])
        task = sem._task(c, pid, "links_trust", f"доверие к донорам: {len(todo)}")
    done = 0
    sem_ = asyncio.Semaphore(CHECK_PARALLEL)
    async with httpx.AsyncClient(headers={"User-Agent": sem.CRAWL_UA, "Accept-Language": "ru"}) as cl:
        async def one(h: str, u: str) -> None:
            nonlocal done
            async with sem_:
                res = await check_donor(cl, h, u, lem)
                with closing(seo.connect(path)) as c:
                    c.execute("INSERT OR REPLACE INTO seo_donor_trust(project_id,host,score,label,data,checked_at) VALUES(?,?,?,?,?,?)",
                              (pid, h, res["score"], res["label"], json.dumps(res, ensure_ascii=False), time.time()))
                    c.commit()
                done += 1
        await asyncio.gather(*(one(h, u) for h, u in todo))
    with closing(seo.connect(path)) as c:
        sem._finish(c, task, 0, 0, 0, f"оценено доноров: {done}")
    return {"ok": True, "checked": done}


def trust_map(c: sqlite3.Connection, pid: int) -> dict[str, dict[str, Any]]:
    out = {}
    for r in c.execute("SELECT * FROM seo_donor_trust WHERE project_id=?", (pid,)):
        d = json.loads(r["data"] or "{}")
        out[r["host"]] = {"score": r["score"], "label": r["label"], "why": d.get("why", []), "age_years": d.get("age_years"),
                          "out_hosts": d.get("out_hosts"), "topic": d.get("topic"), "checked_at": r["checked_at"]}
    return out


def init_links(path: Path) -> None:
    with closing(seo.connect(path)) as c:
        c.executescript(LINKS_SCHEMA)
        c.commit()


# ---------- Вебмастер ----------
def reg_domain(host: str) -> str:
    """Регистрируемый домен: последние 2 метки (3 — для зон вида msk.ru / com.ru / spb.ru)."""
    parts = sp.norm_host(host).split(".")
    if len(parts) >= 3 and ".".join(parts[-2:]) in {"msk.ru", "spb.ru", "com.ru", "org.ru", "net.ru", "pp.ru", "co.uk", "com.ua"}:
        return ".".join(parts[-3:])
    return ".".join(parts[-2:])


def same_site(host: str, domain: str) -> bool:
    """Хост — тот же сайт, что домен (сам домен, его поддомены или соседние поддомены одного регистрируемого домена)."""
    return sp.domain_match(host, domain) or reg_domain(host) == reg_domain(domain)


class WebmasterError(RuntimeError):
    pass


class Webmaster:
    """Яндекс Вебмастер API v4. Заголовок — Authorization: OAuth <токен>."""

    def __init__(self, token: str, http: httpx.AsyncClient | None = None):
        if not token:
            raise WebmasterError("Не задан OAuth-токен Вебмастера (Настройки SEO → Ссылки)")
        self.token, self._http, self.user_id = token.strip(), http, None

    async def get(self, path: str, params: Any = None) -> dict[str, Any]:
        cl = self._http or httpx.AsyncClient(timeout=40)
        try:
            r = await cl.get(WM_BASE + path, params=params, headers={"Authorization": f"OAuth {self.token}", "Accept": "application/json"})
        finally:
            if self._http is None:
                await cl.aclose()
        try:
            j = r.json()
        except ValueError:
            j = {}
        if r.status_code >= 400:
            code = j.get("error_code") or r.status_code
            raise WebmasterError(f"Вебмастер {code}: {j.get('error_message') or r.text[:200]}")
        return j

    async def post(self, path: str, body: dict[str, Any]) -> dict[str, Any]:
        cl = self._http or httpx.AsyncClient(timeout=40)
        try:
            r = await cl.post(WM_BASE + path, json=body, headers={"Authorization": f"OAuth {self.token}", "Accept": "application/json"})
        finally:
            if self._http is None:
                await cl.aclose()
        try:
            j = r.json()
        except ValueError:
            j = {}
        if r.status_code >= 400:
            code = j.get("error_code") or r.status_code
            raise WebmasterError(f"Вебмастер {code}: {j.get('error_message') or r.text[:200]}")
        return j

    async def uid(self) -> int:
        if self.user_id is None:
            self.user_id = int((await self.get("/user"))["user_id"])
        return self.user_id

    async def host_id(self, domain: str) -> str:
        hosts = (await self.get(f"/user/{await self.uid()}/hosts")).get("hosts") or []
        cand = [h for h in hosts if sp.norm_host(h.get("ascii_host_url") or "") == sp.norm_host(domain)]
        if not cand:
            raise WebmasterError(f"Сайт {domain} не добавлен в Вебмастер этого аккаунта")
        cand.sort(key=lambda h: (not h.get("verified"), "https" not in (h.get("ascii_host_url") or ""),
                                 "www." in (h.get("ascii_host_url") or "")))
        if not cand[0].get("verified"):
            raise WebmasterError(f"Права на {domain} в Вебмастере не подтверждены")
        return cand[0]["host_id"]

    async def external_links(self, host_id: str, limit_total: int = WM_MAX) -> tuple[int, list[dict[str, Any]]]:
        out, total, offset = [], 0, 0
        while offset < limit_total:
            j = await self.get(f"/user/{await self.uid()}/hosts/{host_id}/links/external/samples", {"offset": offset, "limit": WM_PAGE})
            total = int(j.get("count") or 0)
            links = j.get("links") or []
            out += links
            offset += WM_PAGE
            if not links or offset >= total:
                break
            await asyncio.sleep(0.3)
        return total, out

    async def history(self, host_id: str) -> list[dict[str, Any]]:
        j = await self.get(f"/user/{await self.uid()}/hosts/{host_id}/links/external/history", {"indicator": "LINKS_TOTAL_COUNT"})
        return (j.get("indicators") or {}).get("LINKS_TOTAL_COUNT") or []

    async def broken_internal(self, host_id: str, limit_total: int = 1000) -> list[dict[str, Any]]:
        out, offset = [], 0
        while offset < limit_total:
            j = await self.get(f"/user/{await self.uid()}/hosts/{host_id}/links/internal/broken/samples", {"offset": offset, "limit": WM_PAGE})
            links = j.get("links") or []
            out += links
            offset += WM_PAGE
            if not links or offset >= int(j.get("count") or 0):
                break
            await asyncio.sleep(0.3)
        return out


class BacklinkProvider:
    """Платный источник ссылок (Ahrefs / Majestic / Serpstat): включается ключом в настройках — пока не подключён."""
    name = "paid"

    def __init__(self, provider: str, key: str):
        if not provider or not key:
            raise WebmasterError("Платный источник ссылок не настроен")
        raise WebmasterError(f"Адаптер «{provider}» ещё не реализован — нужен ключ и тариф с API")


# ---------- проверка ссылки краулером ----------
def find_link(html: str, page_url: str, target_domain: str, target_url: str = "") -> dict[str, Any]:
    """Ищем на странице ссылку на target_domain (или конкретно target_url): анкор, rel, noindex."""
    from bs4 import BeautifulSoup
    soup = BeautifulSoup(html, "html.parser")
    noindex = any("noindex" in (m.get("content") or "").lower()
                  for m in soup.find_all("meta", attrs={"name": re.compile("^(robots|yandex)$", re.I)}))
    want = sp.url_key(target_url) if target_url else ""
    found = []
    for a in soup.find_all("a", href=True):
        href = urljoin(page_url, a["href"].strip())
        if not href.startswith("http"):
            continue
        host = urlsplit(href).hostname or ""
        if not sp.domain_match(host, target_domain):
            continue
        if want and sp.url_key(href) != want:
            continue
        text = " ".join(a.get_text(" ").split())
        if not text:
            img = a.find("img")
            text = f"[картинка] {img.get('alt') or ''}".strip() if img else ""
        rel = {x.lower() for x in (a.get("rel") or [])}
        kind = "sponsored" if "sponsored" in rel else "ugc" if "ugc" in rel else "nofollow" if "nofollow" in rel else "follow"
        found.append({"href": href, "anchor": text[:300], "rel": kind})
    best = next((f for f in found if f["rel"] == "follow"), found[0] if found else None)
    return {"found": bool(found), "count": len(found), "link": best, "noindex": noindex}


async def check_link(cl: httpx.AsyncClient, donor_url: str, target_domain: str, target_url: str = "") -> dict[str, Any]:
    res: dict[str, Any] = {"status": "unknown", "http_code": None, "anchor": None, "rel": "", "noindex": None,
                           "robots_blocked": None, "final_url": donor_url}
    if not await sem.allowed(cl, donor_url):
        res.update(status="unknown", robots_blocked=1)
        return res
    res["robots_blocked"] = 0
    try:
        r = await cl.get(donor_url, timeout=CHECK_TIMEOUT, follow_redirects=True)
    except httpx.HTTPError as exc:
        res.update(status="lost", note=f"донор не ответил: {type(exc).__name__}")
        return res
    res["http_code"] = r.status_code
    res["final_url"] = str(r.url)
    if r.status_code >= 400:
        res["status"] = "lost"
        return res
    if not sp.domain_match(urlsplit(str(r.url)).hostname or "", urlsplit(donor_url).hostname or ""):
        res["status"] = "redirect"
        return res
    xr = (r.headers.get("x-robots-tag") or "").lower()
    info = await asyncio.to_thread(find_link, r.text[:sem.CRAWL_MAX_BYTES], str(r.url), target_domain, target_url)
    res["noindex"] = int(info["noindex"] or "noindex" in xr)
    if info["found"]:
        res.update(status="live", anchor=info["link"]["anchor"], rel=info["link"]["rel"])
    else:
        res["status"] = "lost"
    return res


async def is_indexed(settings: dict[str, Any], url: str) -> bool | None:
    """Индексация донора — Search API, запрос url:… (синхронно; стоимость как у обычного запроса)."""
    try:
        y = sp.YandexCloudSearch(settings["yc_folder_id"], settings["yc_api_key"], deferred=False)
        _, res = await y.submit(f"url:{url}", 225, 10, "desktop")
        return any(sp.url_key(it.url) == sp.url_key(url) for it in res.items) or bool(res.items)
    except (sp.SerpError, httpx.HTTPError):
        return None


# ---------- анкоры ----------
def brand_terms(project: sqlite3.Row | dict, extra: str = "") -> set[str]:
    label = sp.norm_host(project["domain"]).split(".")[0]
    terms = {label, str(project["name"]).lower()}
    terms |= {t.strip().lower() for t in (extra or "").split(",") if t.strip()}
    return {t for t in terms if len(t) >= 3}


def classify_anchor(anchor: str | None, keyword_phrases: set[str], keyword_lemmas: set[str], brand: set[str]) -> str:
    a = " ".join(str(anchor or "").lower().replace("ё", "е").split())
    if not a or a.startswith("[картинка]") and len(a) <= 12:
        return "безанкорные"
    if re.match(r"^(https?://|www\.)", a) or re.fullmatch(r"[a-zа-я0-9.-]+\.[a-zа-я]{2,}(/\S*)?", a):
        return "URL"
    if any(b in a for b in brand):
        return "бренд"
    if seo.norm_phrase(a) in keyword_phrases:
        return "точные"
    if a in GENERIC_ANCHORS or len(sem.tokens(a)) == 0:
        return "безанкорные"
    if sem.content_lemmas(a) & keyword_lemmas:
        return "разбавленные"
    return "безанкорные"


def anchors_report(c: sqlite3.Connection, pid: int) -> dict[str, Any]:
    p = c.execute("SELECT * FROM seo_projects WHERE id=?", (pid,)).fetchone()
    st = seo.get_settings(c, pid)
    phrases = {r["phrase"].replace("ё", "е") for r in c.execute("SELECT phrase FROM seo_keywords WHERE project_id=? AND kind='track'", (pid,))}
    lem: set[str] = set()
    for ph in phrases:
        lem |= sem.content_lemmas(ph)
    brand = brand_terms(p, st.get("brand_terms") or "")
    rows = [dict(r) for r in c.execute("SELECT source_url, target_url, anchor, rel, 'webmaster' src FROM seo_backlinks "
                                       "WHERE project_id=? AND target_domain=? AND status='live' AND anchor IS NOT NULL", (pid, p["domain"]))]
    rows += [{"source_url": r["donor_url"], "target_url": r["target_url"], "anchor": r["found_anchor"] or r["anchor"], "rel": r["rel"],
              "src": "размещение"} for r in c.execute("SELECT * FROM seo_link_placements WHERE project_id=? AND status='live'", (pid,))]
    for r in rows:
        r["type"] = classify_anchor(r["anchor"], phrases, lem, brand)
    by_type = Counter(r["type"] for r in rows)
    n = len(rows)
    dist = [{"type": t, "count": by_type.get(t, 0), "share": round(by_type.get(t, 0) / n, 3) if n else 0}
            for t in ("точные", "разбавленные", "бренд", "URL", "безанкорные")]
    by_page: dict[str, Counter] = defaultdict(Counter)
    for r in rows:
        by_page[sp.url_key(r["target_url"]) or p["domain"]][r["type"]] += 1
    pages = [{"page": pg, "total": sum(cn.values()), "exact_share": round(cn["точные"] / sum(cn.values()), 3),
              "warn": cn["точные"] / sum(cn.values()) > EXACT_LIMIT, **{t: cn.get(t, 0) for t in ("точные", "разбавленные", "бренд", "URL", "безанкорные")}}
             for pg, cn in by_page.items()]
    pages.sort(key=lambda x: -x["total"])
    exact = by_type.get("точные", 0) / n if n else 0
    return {"total": n, "distribution": dist, "exact_share": round(exact, 3), "warn": exact > EXACT_LIMIT,
            "pages": pages[:50], "anchors": [{"anchor": r["anchor"], "type": r["type"], "source_url": r["source_url"], "rel": r["rel"],
                                               "src": r["src"]} for r in rows[:500]], "brand_terms": sorted(brand)}


# ---------- задачи ----------
def upsert_backlink(c: sqlite3.Connection, pid: int, target_domain: str, source_url: str, target_url: str, source: str,
                    discovery_date: str | None = None) -> None:
    d = seo.today()
    c.execute("INSERT INTO seo_backlinks(project_id,target_domain,source_url,target_url,source,discovery_date,first_seen,last_seen) "
              "VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(project_id,target_domain,source_url,target_url) DO UPDATE SET last_seen=excluded.last_seen, "
              "discovery_date=COALESCE(seo_backlinks.discovery_date, excluded.discovery_date)",
              (pid, target_domain, source_url[:1000], target_url[:1000], source, discovery_date, d, d))


async def url_codes(urls: list[str]) -> dict[str, int]:
    """HTTP-код наших страниц (HEAD, при 403/405 — GET); 0 — не ответила."""
    codes: dict[str, int] = {}
    async with httpx.AsyncClient(headers={"User-Agent": sem.CRAWL_UA}) as cl:
        for u in urls:
            try:
                r = await cl.head(u, timeout=15, follow_redirects=True)
                if r.status_code in (403, 405):
                    r = await cl.get(u, timeout=20, follow_redirects=True)
                codes[u] = r.status_code
            except httpx.HTTPError:
                codes[u] = 0
            await asyncio.sleep(0.15)
    return codes


async def sync_webmaster(path: Path, pid: int, check_broken: bool = True) -> dict[str, Any]:
    with closing(seo.connect(path)) as c:
        p = c.execute("SELECT * FROM seo_projects WHERE id=?", (pid,)).fetchone()
        st = seo.get_settings(c, pid, reveal=True)
        task = sem._task(c, pid, "links", "синхронизация ссылок из Вебмастера")
    try:
        wm = Webmaster(st.get("wm_token") or "")
        hid = await wm.host_id(p["domain"])
        total, links = await wm.external_links(hid)
        hist = await wm.history(hid)
        broken_int = await wm.broken_internal(hid) if check_broken else []
    except (WebmasterError, httpx.HTTPError) as exc:
        with closing(seo.connect(path)) as c:
            sem._finish(c, task, 0, 0, 1, str(exc)[:500])
        return {"ok": False, "error": str(exc)}
    with closing(seo.connect(path)) as c:
        for l in links:
            upsert_backlink(c, pid, p["domain"], l.get("source_url") or "", l.get("destination_url") or "", "webmaster",
                            (l.get("discovery_date") or "")[:10] or None)
        for h in hist:
            c.execute("INSERT OR REPLACE INTO seo_link_history(project_id,date,total,source) VALUES(?,?,?,?)",
                      (pid, str(h.get("date", ""))[:10], int(float(h.get("value") or 0)), "webmaster"))
        c.execute("INSERT OR REPLACE INTO seo_link_history(project_id,date,total,source) VALUES(?,?,?,?)", (pid, seo.today(), total, "webmaster"))
        c.execute("DELETE FROM seo_broken WHERE project_id=? AND kind='internal'", (pid,))
        for l in broken_int:
            c.execute("INSERT OR REPLACE INTO seo_broken(project_id,kind,source_url,destination_url,reason,discovery_date,checked_at) "
                      "VALUES(?,?,?,?,?,?,?)", (pid, "internal", l.get("source_url") or "", l.get("destination_url") or "",
                                                "Вебмастер: битая внутренняя ссылка", (l.get("discovery_date") or "")[:10], time.time()))
        c.commit()
    # битые входящие: внешняя ссылка ведёт на нашу страницу, которая отвечает ошибкой
    broken_in = 0
    if check_broken:
        codes = await url_codes(sorted({l.get("destination_url") for l in links if l.get("destination_url")})[:500])
        with closing(seo.connect(path)) as c:
            c.execute("DELETE FROM seo_broken WHERE project_id=? AND kind='incoming'", (pid,))
            for l in links:
                code = codes.get(l.get("destination_url"))
                if code is not None and (code == 0 or code >= 400):
                    broken_in += 1
                    c.execute("INSERT OR REPLACE INTO seo_broken(project_id,kind,source_url,destination_url,http_code,reason,discovery_date,checked_at) "
                              "VALUES(?,?,?,?,?,?,?,?)", (pid, "incoming", l.get("source_url") or "", l.get("destination_url") or "", code,
                                                          "наша страница не отвечает" if code == 0 else f"наша страница отдаёт {code}",
                                                          (l.get("discovery_date") or "")[:10], time.time()))
            c.commit()
    note = f"ссылок в Вебмастере {total}, забрано {len(links)}, битых входящих {broken_in}, битых внутренних {len(broken_int)}"
    with closing(seo.connect(path)) as c:
        sem._finish(c, task, 0, 0, 0, note)
    return {"ok": True, "total": total, "fetched": len(links), "broken_incoming": broken_in, "broken_internal": len(broken_int)}


async def check_backlinks(path: Path, pid: int, target: str = "ours", limit: int = 300) -> dict[str, Any]:
    """Пройти краулером ссылки (наши или конкурентов): анкор, rel, код, noindex. Сначала — давно не проверенные."""
    with closing(seo.connect(path)) as c:
        p = c.execute("SELECT * FROM seo_projects WHERE id=?", (pid,)).fetchone()
        q = "SELECT * FROM seo_backlinks WHERE project_id=? AND target_domain" + ("=?" if target == "ours" else "!=?")
        rows = c.execute(q + " ORDER BY COALESCE(checked_at,0) LIMIT ?", (pid, p["domain"], limit)).fetchall()
        task = sem._task(c, pid, "links", f"проверка ссылок ({'наших' if target == 'ours' else 'конкурентов'}): {len(rows)}")
    stats = Counter()
    async with httpx.AsyncClient(headers={"User-Agent": sem.CRAWL_UA, "Accept-Language": "ru"}) as cl:
        for r in rows:
            res = await check_link(cl, r["source_url"], r["target_domain"])
            stats[res["status"]] += 1
            with closing(seo.connect(path)) as c:
                c.execute("UPDATE seo_backlinks SET status=?, anchor=COALESCE(?,anchor), rel=?, http_code=?, noindex=?, robots_blocked=?, "
                          "checked_at=?, last_seen=CASE WHEN ?='live' THEN ? ELSE last_seen END WHERE id=?",
                          (res["status"], res["anchor"], res["rel"], res["http_code"], res["noindex"], res["robots_blocked"],
                           time.time(), res["status"], seo.today(), r["id"]))
                c.commit()
            await asyncio.sleep(CHECK_PAUSE)
    with closing(seo.connect(path)) as c:
        sem._finish(c, task, 0, 0, 0, "проверено: " + ", ".join(f"{k} {v}" for k, v in stats.items()))
    return {"ok": True, "checked": len(rows), **stats}


async def scan_competitors(path: Path, pid: int, depth: int = 50, verify: bool = True) -> dict[str, Any]:
    """Доноры конкурентов через упоминания: Search API ("домен" ~~ site:домен; бренд ~~ site:домен) → краулер проверяет ссылку."""
    with closing(seo.connect(path)) as c:
        p = c.execute("SELECT * FROM seo_projects WHERE id=?", (pid,)).fetchone()
        st = seo.get_settings(c, pid, reveal=True)
        comps = [r["domain"] for r in c.execute("SELECT domain FROM seo_competitors WHERE project_id=?", (pid,))]
        task = sem._task(c, pid, "links", f"поиск доноров {len(comps)} конкурентов через упоминания")
    try:
        y = sp.YandexCloudSearch(st["yc_folder_id"], st["yc_api_key"], deferred=False)
    except sp.SerpError as exc:
        with closing(seo.connect(path)) as c:
            sem._finish(c, task, 0, 0, 1, str(exc))
        return {"ok": False, "error": str(exc)}
    unit = float(st.get("price_yandex_sync") or 480) / 1000
    calls, cost, found, notes = 0, 0.0, 0, []
    cands: dict[tuple[str, str], str] = {}
    for d in comps:
        label = d.split(".")[0]
        for q in (f'"{d}" ~~ site:{d}', f'{label} ~~ site:{d}'):
            with closing(seo.connect(path)) as c:
                left = seo.budget_left(c, pid)
            if left is not None and left < unit:
                notes.append("Бюджет исчерпан")
                break
            try:
                _, res = await y.submit(q, 225, depth, "desktop")
            except (sp.SerpError, httpx.HTTPError) as exc:
                notes.append(str(exc)[:150])
                continue
            calls += 1
            cost += unit
            with closing(seo.connect(path)) as c:
                seo.log_api_call(c, pid, "yandex_sync", unit, 1, "упоминания: " + q)
                c.commit()
            per = sum(1 for k in cands if k[0] == d)
            for it in res.items:
                if per >= MENTIONS_PER_COMP:
                    break
                if not same_site(it.domain, d) and not same_site(it.domain, p["domain"]) and (d, it.url) not in cands:
                    cands[(d, it.url)] = it.domain
                    per += 1
            await asyncio.sleep(seo.SUBMIT_PAUSE)
    if verify and cands:
        sema = asyncio.Semaphore(CHECK_PARALLEL)

        async def one(cl: httpx.AsyncClient, d: str, url: str) -> None:
            nonlocal found
            async with sema:
                try:
                    res = await asyncio.wait_for(check_link(cl, url, d), CHECK_TIMEOUT * 2)
                except asyncio.TimeoutError:
                    return
            if res["status"] == "live":
                found += 1
                with closing(seo.connect(path)) as c:
                    upsert_backlink(c, pid, d, url, "", "mentions")
                    c.execute("UPDATE seo_backlinks SET status='live', anchor=?, rel=?, http_code=?, noindex=?, robots_blocked=0, checked_at=? "
                              "WHERE project_id=? AND target_domain=? AND source_url=? AND target_url=''",
                              (res["anchor"], res["rel"], res["http_code"], res["noindex"], time.time(), pid, d, url[:1000]))
                    c.commit()
        async with httpx.AsyncClient(headers={"User-Agent": sem.CRAWL_UA, "Accept-Language": "ru"}, timeout=CHECK_TIMEOUT) as cl:
            await asyncio.gather(*(one(cl, d, url) for (d, url) in cands))
    with closing(seo.connect(path)) as c:
        sem._finish(c, task, calls, cost, 0, "; ".join(notes) or f"страниц-кандидатов {len(cands)}, со ссылкой на конкурента {found}")
    return {"ok": True, "queries": calls, "candidates": len(cands), "links": found, "cost": round(cost, 2)}


def opportunities(c: sqlite3.Connection, pid: int) -> list[dict[str, Any]]:
    """Доноры конкурентов, которых нет у нас: хост донора, сколько конкурентов на нём, страницы."""
    p = c.execute("SELECT * FROM seo_projects WHERE id=?", (pid,)).fetchone()
    ours = {sp.norm_host(r["source_url"]) for r in c.execute("SELECT source_url FROM seo_backlinks WHERE project_id=? AND target_domain=?",
                                                              (pid, p["domain"]))}
    ours |= {sp.norm_host(r["donor_url"]) for r in c.execute("SELECT donor_url FROM seo_link_placements WHERE project_id=?", (pid,))}
    agg: dict[str, dict[str, Any]] = {}
    for r in c.execute("SELECT * FROM seo_backlinks WHERE project_id=? AND target_domain!=? AND status='live'", (pid, p["domain"])):
        h = sp.norm_host(r["source_url"])
        if h in ours or same_site(h, r["target_domain"]) or same_site(h, p["domain"]):
            continue
        a = agg.setdefault(h, {"donor": h, "competitors": set(), "pages": set(), "follow": 0, "noindex": 0})
        a["competitors"].add(r["target_domain"])
        a["pages"].add(r["source_url"])
        a["follow"] += r["rel"] == "follow"
        a["noindex"] += bool(r["noindex"])
    out = [{"donor": a["donor"], "n_competitors": len(a["competitors"]), "competitors": sorted(a["competitors"]),
            "pages": sorted(a["pages"])[:10], "links": len(a["pages"]), "follow": a["follow"], "noindex": a["noindex"]} for a in agg.values()]
    out.sort(key=lambda x: (-x["n_competitors"], -x["follow"], -x["links"]))
    return out


async def check_placements(path: Path, pid: int, ids: list[int] | None = None, notify: Callable | None = None) -> dict[str, Any]:
    with closing(seo.connect(path)) as c:
        p = c.execute("SELECT * FROM seo_projects WHERE id=?", (pid,)).fetchone()
        st = seo.get_settings(c, pid, reveal=True)
        q = "SELECT * FROM seo_link_placements WHERE project_id=?" + (f" AND id IN ({','.join('?' * len(ids))})" if ids else "")
        rows = c.execute(q, (pid, *(ids or []))).fetchall()
    lost_now, stats = [], Counter()
    async with httpx.AsyncClient(headers={"User-Agent": sem.CRAWL_UA, "Accept-Language": "ru"}) as cl:
        for r in rows:
            res = await check_link(cl, r["donor_url"], p["domain"], r["target_url"] or "")
            idx = await is_indexed(st, r["donor_url"]) if st.get("links_idx_check") else None
            if idx is not None:
                with closing(seo.connect(path)) as c:
                    seo.log_api_call(c, pid, "yandex_sync", float(st.get("price_yandex_sync") or 480) / 1000, 1, "индексация: " + r["donor_url"])
                    c.commit()
            stats[res["status"]] += 1
            was_live = r["status"] in ("live", "new")
            if res["status"] in ("lost", "redirect") and was_live and not r["alerted"]:
                lost_now.append((r, res))
            with closing(seo.connect(path)) as c:
                c.execute("UPDATE seo_link_placements SET status=?, http_code=?, rel=?, found_anchor=?, noindex=?, robots_blocked=?, indexed=?, "
                          "checked_at=?, alerted=CASE WHEN ?='live' THEN 0 ELSE alerted END WHERE id=?",
                          (res["status"], res["http_code"], res["rel"], res["anchor"], res["noindex"], res["robots_blocked"],
                           None if idx is None else int(idx), time.time(), res["status"], r["id"]))
                c.commit()
            await asyncio.sleep(CHECK_PAUSE)
    if lost_now:
        text = f"SEO · {p['domain']} · потеряны ссылки ({len(lost_now)}):\n" + "\n".join(
            f"⛔ {r['donor_url']} → {r['target_url'] or p['domain']} ({res['status']}, HTTP {res['http_code'] or '—'})" for r, res in lost_now)
        if st.get("tg_bot_token") and st.get("tg_chat"):
            try:
                await seo.send_telegram(st["tg_bot_token"], st["tg_chat"], text)
            except Exception as exc:  # noqa: BLE001
                print(f"[seo] telegram (ссылки): {exc}", flush=True)
        if notify and p["created_by"]:
            try:
                notify(int(p["created_by"]), f"SEO: потеряны ссылки {p['domain']}", f"{len(lost_now)} размещений", "#/seo-placements")
            except Exception:  # noqa: BLE001
                pass
        with closing(seo.connect(path)) as c:
            c.executemany("UPDATE seo_link_placements SET alerted=1 WHERE id=?", [(r["id"],) for r, _ in lost_now])
            c.commit()
    return {"ok": True, "checked": len(rows), "lost_alerts": len(lost_now), **stats}


async def daily(path: Path, pid: int, notify: Callable | None = None) -> None:
    """Раз в сутки: Вебмастер (если есть токен) и проверка наших размещений."""
    with closing(seo.connect(path)) as c:
        if c.execute("SELECT 1 FROM seo_tasks WHERE project_id=? AND kind='links_daily' AND date=?", (pid, seo.today())).fetchone():
            return
        st = seo.get_settings(c, pid, reveal=True)
        sem._finish(c, sem._task(c, pid, "links_daily", "ежедневно: Вебмастер и размещения"), 0, 0, 0, "запущено")
    if st.get("wm_token"):
        await sync_webmaster(path, pid)
    await check_placements(path, pid, None, notify)


# ---------- API ----------
class PlacementIn(BaseModel):
    donor_url: str = Field(min_length=8, max_length=1000)
    target_url: str = Field(default="", max_length=1000)
    anchor: str = Field(default="", max_length=300)
    price: float | None = Field(default=None, ge=0)
    placed_at: str = Field(default="", max_length=10)
    note: str = Field(default="", max_length=500)


class ScanIn(BaseModel):
    depth: int = Field(default=50, ge=10, le=100)


class TrustIn(BaseModel):
    limit: int = Field(default=50, ge=1, le=300)
    hosts: list[str] = Field(default_factory=list, max_length=300)


def register(router: APIRouter, path: Path, principal_dep: Callable, user: Callable, editor: Callable, proj: Callable,
             notify: Callable | None = None) -> None:
    init_links(path)

    def need_user(principal: dict = Depends(principal_dep)) -> dict:
        user(principal)
        return principal

    def need_editor(principal: dict = Depends(principal_dep)) -> dict:
        editor(principal)
        return principal

    locks: dict[int, asyncio.Lock] = {}

    def bg(pid: int, factory: Callable[[], Any]) -> dict[str, Any]:
        lock = locks.setdefault(pid, asyncio.Lock())
        if lock.locked():
            raise HTTPException(status_code=409, detail="Задача по ссылкам уже идёт — ход в «Журнале»")

        async def job() -> None:
            async with lock:
                try:
                    await factory()
                except Exception as exc:  # noqa: BLE001
                    print(f"[seo] ссылки, проект {pid}: {type(exc).__name__}: {exc}", flush=True)
        asyncio.get_event_loop().create_task(job())
        return {"started": True}

    @router.get("/projects/{pid}/links/overview")
    def overview(pid: int, principal: dict = Depends(need_user)):
        with closing(seo.connect(path)) as c:
            p = proj(c, pid)
            st = seo.get_settings(c, pid)
            cnt = lambda q, *a: c.execute(q, a).fetchone()[0]  # noqa: E731
            dom = p["domain"]
            hist = [dict(r) for r in c.execute("SELECT date, total FROM seo_link_history WHERE project_id=? ORDER BY date", (pid,))]
            return {
                "has_token": bool(st.get("wm_token")),
                "ours": {"total": cnt("SELECT COUNT(*) FROM seo_backlinks WHERE project_id=? AND target_domain=?", pid, dom),
                         "donors": cnt("SELECT COUNT(DISTINCT substr(source_url, instr(source_url,'//')+2)) FROM seo_backlinks "
                                       "WHERE project_id=? AND target_domain=?", pid, dom),
                         "live": cnt("SELECT COUNT(*) FROM seo_backlinks WHERE project_id=? AND target_domain=? AND status='live'", pid, dom),
                         "lost": cnt("SELECT COUNT(*) FROM seo_backlinks WHERE project_id=? AND target_domain=? AND status='lost'", pid, dom),
                         "unchecked": cnt("SELECT COUNT(*) FROM seo_backlinks WHERE project_id=? AND target_domain=? AND checked_at IS NULL", pid, dom),
                         "new_30d": cnt("SELECT COUNT(*) FROM seo_backlinks WHERE project_id=? AND target_domain=? AND first_seen>=date('now','-30 day')", pid, dom)},
                "competitors": cnt("SELECT COUNT(*) FROM seo_backlinks WHERE project_id=? AND target_domain!=? AND status='live'", pid, dom),
                "broken": {"incoming": cnt("SELECT COUNT(*) FROM seo_broken WHERE project_id=? AND kind='incoming'", pid),
                           "internal": cnt("SELECT COUNT(*) FROM seo_broken WHERE project_id=? AND kind='internal'", pid)},
                "placements": {r["status"]: r["n"] for r in c.execute("SELECT status, COUNT(*) n FROM seo_link_placements WHERE project_id=? GROUP BY status", (pid,))},
                "history": hist,
                "last": [dict(r) for r in c.execute("SELECT * FROM seo_tasks WHERE project_id=? AND kind LIKE 'links%' ORDER BY id DESC LIMIT 5", (pid,))],
            }

    @router.get("/projects/{pid}/links/list")
    def links_list(pid: int, scope: str = "ours", status: str = "", principal: dict = Depends(need_user)):
        with closing(seo.connect(path)) as c:
            p = proj(c, pid)
            q = "SELECT * FROM seo_backlinks WHERE project_id=? AND target_domain" + ("=?" if scope == "ours" else "!=?")
            args: list[Any] = [pid, p["domain"]]
            if status:
                q += " AND status=?"
                args.append(status)
            return {"rows": [dict(r) for r in c.execute(q + " ORDER BY COALESCE(discovery_date, first_seen) DESC LIMIT 5000", args)]}

    @router.get("/projects/{pid}/links/broken")
    def broken(pid: int, principal: dict = Depends(need_user)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
            return {"rows": [dict(r) for r in c.execute("SELECT * FROM seo_broken WHERE project_id=? ORDER BY kind, discovery_date DESC", (pid,))]}

    @router.get("/projects/{pid}/links/anchors")
    def anchors(pid: int, principal: dict = Depends(need_user)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
            return anchors_report(c, pid)

    @router.get("/projects/{pid}/links/opportunities")
    def opps(pid: int, principal: dict = Depends(need_user)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
            tm = trust_map(c, pid)
            rows = opportunities(c, pid)
            for r in rows:
                r["trust"] = tm.get(r["donor"])
            return {"rows": rows}

    @router.get("/projects/{pid}/links/trust")
    def get_trust(pid: int, principal: dict = Depends(need_user)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
            return {"hosts": trust_map(c, pid)}

    @router.post("/projects/{pid}/links/trust")
    async def post_trust(pid: int, body: TrustIn, principal: dict = Depends(need_editor)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
        return bg(pid, lambda: run_trust(path, pid, body.limit, body.hosts or None))

    @router.post("/projects/{pid}/links/sync")
    async def sync(pid: int, principal: dict = Depends(need_editor)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
            if not seo.get_settings(c, pid, reveal=True).get("wm_token"):
                raise HTTPException(status_code=422, detail="Добавьте OAuth-токен Вебмастера в Настройках SEO")
        return bg(pid, lambda: sync_webmaster(path, pid))

    @router.post("/projects/{pid}/links/check")
    async def check(pid: int, target: str = "ours", principal: dict = Depends(need_editor)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
        return bg(pid, lambda: check_backlinks(path, pid, "ours" if target == "ours" else "competitors"))

    @router.post("/projects/{pid}/links/scan-competitors")
    async def scan(pid: int, body: ScanIn, principal: dict = Depends(need_editor)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
            if not c.execute("SELECT 1 FROM seo_competitors WHERE project_id=?", (pid,)).fetchone():
                raise HTTPException(status_code=422, detail="Сначала добавьте конкурентов")
        return bg(pid, lambda: scan_competitors(path, pid, body.depth))

    @router.get("/projects/{pid}/links/placements")
    def placements(pid: int, principal: dict = Depends(need_user)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
            return {"rows": [dict(r) for r in c.execute("SELECT * FROM seo_link_placements WHERE project_id=? ORDER BY id DESC", (pid,))]}

    @router.post("/projects/{pid}/links/placements")
    def add_placement(pid: int, body: PlacementIn, principal: dict = Depends(need_editor)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
            pl = c.execute("INSERT INTO seo_link_placements(project_id,donor_url,target_url,anchor,price,placed_at,note,created_at) "
                           "VALUES(?,?,?,?,?,?,?,?)", (pid, body.donor_url.strip(), body.target_url.strip(), body.anchor.strip(), body.price,
                                                      body.placed_at or seo.today(), body.note, time.time())).lastrowid
            c.commit()
        asyncio.get_event_loop().create_task(check_placements(path, pid, [pl], notify))
        return {"id": pl}

    @router.put("/projects/{pid}/links/placements/{plid}")
    def put_placement(pid: int, plid: int, body: PlacementIn, principal: dict = Depends(need_editor)):
        with closing(seo.connect(path)) as c:
            n = c.execute("UPDATE seo_link_placements SET donor_url=?, target_url=?, anchor=?, price=?, placed_at=?, note=? WHERE id=? AND project_id=?",
                          (body.donor_url.strip(), body.target_url.strip(), body.anchor.strip(), body.price, body.placed_at, body.note, plid, pid)).rowcount
            c.commit()
        if not n:
            raise HTTPException(status_code=404, detail="Размещение не найдено")
        return {"ok": True}

    @router.delete("/projects/{pid}/links/placements/{plid}")
    def del_placement(pid: int, plid: int, principal: dict = Depends(need_editor)):
        with closing(seo.connect(path)) as c:
            c.execute("DELETE FROM seo_link_placements WHERE id=? AND project_id=?", (plid, pid))
            c.commit()
        return {"deleted": True}

    @router.post("/projects/{pid}/links/placements/check")
    async def check_pl(pid: int, principal: dict = Depends(need_editor)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
        return bg(pid, lambda: check_placements(path, pid, None, notify))
