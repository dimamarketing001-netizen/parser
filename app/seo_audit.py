"""SEO, этап 5 (2026-12-02): технический аудит, мониторинг изменений страниц, индексация, переобход.

* Аудит краулером своего сайта: robots.txt, sitemap (вкл. индекс sitemap), обход от главной и из sitemap
  (до audit_max_pages, по умолчанию 300; robots.txt соблюдается; 4 потока, пауза). По каждой странице — код,
  цепочка редиректов, время, размер, title / description / H1, canonical, meta robots и X-Robots-Tag, объём текста,
  картинки без alt, внутренние ссылки. Проблемы — с важностью (критично / важно / заметка), дубли title и
  description, страницы из sitemap с noindex / запретом / не-200, «сироты» (в sitemap, но без входящих ссылок),
  проверки сайта: robots.txt и sitemap есть, http → https и www → без www склеены, несуществующая страница отдаёт 404.
* Мониторинг изменений (ежедневно): главная, URL кластеров и целевые URL ключей, robots.txt — код, адрес после
  редиректов, title, description, H1, canonical, meta robots, объём и хеш текста. Важные изменения — алерт.
* Индексация: страницы в поиске из Вебмастера (search-urls/in-search/samples), когда данные сайта загружены.
* Переобход (Вебмастер recrawl/queue, суточная квота): список страниц (sitemap, аудит, кластеры, изменённые) с
  решением «отправлять / не отправлять / авто». Авто — отправлять, если страница изменилась после прошлой отправки
  и отдаёт 200 без noindex. Опция recrawl_auto — отправлять автоматически каждый день в пределах квоты.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import re
import sqlite3
import statistics
import time
import urllib.robotparser
import xml.etree.ElementTree as ET
from collections import Counter, defaultdict, deque
from contextlib import closing
from pathlib import Path
from typing import Any, Callable
from urllib.parse import urldefrag, urljoin, urlsplit

import httpx
from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field

from . import seo
from . import seo_links as sl
from . import seo_providers as sp
from . import seo_semantics as sem

AUDIT_UA = "Mozilla/5.0 (compatible; SEO-Audit/1.0; internal)"
AUDIT_PARALLEL = 4
AUDIT_PAUSE = 0.2
AUDIT_TIMEOUT = 20
MAX_DEPTH = 6
SITEMAP_MAX = 5000
SKIP_EXT = re.compile(r"\.(jpe?g|png|gif|webp|svg|ico|pdf|zip|rar|7z|gz|mp4|mp3|webm|avi|mov|docx?|xlsx?|pptx?|css|js|json|xml|txt|woff2?|ttf|eot)$", re.I)
SEVERITY = {"critical": "критично", "warning": "важно", "notice": "заметка"}
ISSUES = {   # код → (важность, текст)
    "http_error": ("critical", "Страница отдаёт ошибку (4xx/5xx)"),
    "fetch_error": ("critical", "Страница не скачалась (таймаут/соединение)"),
    "redirect": ("notice", "Ссылка ведёт на редирект"),
    "redirect_chain": ("warning", "Цепочка из 2+ редиректов"),
    "no_title": ("critical", "Нет title"),
    "title_long": ("notice", "Title длиннее 70 символов"),
    "title_short": ("notice", "Title короче 10 символов"),
    "dup_title": ("warning", "Title совпадает с другими страницами"),
    "no_description": ("warning", "Нет meta description"),
    "dup_description": ("notice", "Description совпадает с другими страницами"),
    "no_h1": ("warning", "Нет H1"),
    "multi_h1": ("notice", "Несколько H1"),
    "canonical_other": ("notice", "Canonical указывает на другую страницу"),
    "noindex": ("notice", "Страница закрыта noindex"),
    "noindex_in_sitemap": ("warning", "В sitemap, но закрыта noindex"),
    "blocked_in_sitemap": ("warning", "В sitemap, но запрещена в robots.txt"),
    "bad_in_sitemap": ("warning", "В sitemap, но отдаёт не 200"),
    "not_in_sitemap": ("notice", "Нет в sitemap"),
    "orphan": ("notice", "Нет входящих внутренних ссылок (только в sitemap)"),
    "slow": ("notice", "Ответ дольше 1,5 с"),
    "heavy": ("notice", "HTML больше 2 МБ"),
    "thin": ("notice", "Мало текста (< 150 слов)"),
    "img_alt": ("notice", "Картинки без alt"),
    "mixed_content": ("warning", "Ресурсы по http на https-странице"),
}
WATCH_FIELDS = ("status", "final_url", "title", "description", "h1", "canonical", "robots", "words")
IMPORTANT = {"status", "final_url", "robots", "canonical", "title", "h1", "text", "robots_txt"}

AUDIT_SCHEMA = """
CREATE TABLE IF NOT EXISTS seo_audits (id INTEGER PRIMARY KEY AUTOINCREMENT,
    project_id INTEGER NOT NULL REFERENCES seo_projects(id) ON DELETE CASCADE, started_at REAL NOT NULL, finished_at REAL,
    status TEXT NOT NULL DEFAULT 'running', pages INTEGER NOT NULL DEFAULT 0, max_pages INTEGER NOT NULL DEFAULT 300,
    summary TEXT NOT NULL DEFAULT '{}', site TEXT NOT NULL DEFAULT '{}', error TEXT NOT NULL DEFAULT '');
CREATE TABLE IF NOT EXISTS seo_audit_pages (audit_id INTEGER NOT NULL REFERENCES seo_audits(id) ON DELETE CASCADE,
    url TEXT NOT NULL, data TEXT NOT NULL DEFAULT '{}', issues TEXT NOT NULL DEFAULT '[]', PRIMARY KEY(audit_id, url));
CREATE TABLE IF NOT EXISTS seo_watch (project_id INTEGER NOT NULL REFERENCES seo_projects(id) ON DELETE CASCADE,
    url TEXT NOT NULL, data TEXT NOT NULL DEFAULT '{}', checked_at REAL, changed_at REAL, PRIMARY KEY(project_id, url));
CREATE TABLE IF NOT EXISTS seo_changes (id INTEGER PRIMARY KEY AUTOINCREMENT,
    project_id INTEGER NOT NULL REFERENCES seo_projects(id) ON DELETE CASCADE, date TEXT NOT NULL, url TEXT NOT NULL,
    field TEXT NOT NULL, old TEXT, new TEXT, important INTEGER NOT NULL DEFAULT 0, created_at REAL NOT NULL);
CREATE TABLE IF NOT EXISTS seo_indexed (project_id INTEGER NOT NULL REFERENCES seo_projects(id) ON DELETE CASCADE,
    url TEXT NOT NULL, title TEXT NOT NULL DEFAULT '', last_access TEXT, synced_at REAL NOT NULL, PRIMARY KEY(project_id, url));
CREATE TABLE IF NOT EXISTS seo_recrawl (project_id INTEGER NOT NULL REFERENCES seo_projects(id) ON DELETE CASCADE,
    url TEXT NOT NULL, decision TEXT NOT NULL DEFAULT 'auto', sources TEXT NOT NULL DEFAULT '[]', last_sent REAL,
    task_id TEXT, state TEXT NOT NULL DEFAULT '', error TEXT NOT NULL DEFAULT '', updated_at REAL NOT NULL,
    PRIMARY KEY(project_id, url));
"""


def init_audit(path: Path) -> None:
    with closing(seo.connect(path)) as c:
        c.executescript(AUDIT_SCHEMA)
        c.commit()


def text_hash(text: str) -> str:
    return hashlib.md5(" ".join(text.split()).lower().encode("utf-8")).hexdigest()


def parse_html(html: str, url: str, host: str) -> dict[str, Any]:
    """Быстрый разбор страницы для аудита (без trafilatura)."""
    from bs4 import BeautifulSoup
    soup = BeautifulSoup(html, "html.parser")
    title = " ".join((soup.title.get_text(" ") if soup.title else "").split())
    md = soup.find("meta", attrs={"name": re.compile("^description$", re.I)})
    desc = " ".join((md.get("content") or "").split()) if md else ""
    robots = ",".join(sorted({(m.get("content") or "").lower().replace(" ", "") for m in
                              soup.find_all("meta", attrs={"name": re.compile("^(robots|yandex)$", re.I)}) if m.get("content")}))
    can = soup.find("link", rel=lambda v: v and "canonical" in [x.lower() for x in (v if isinstance(v, list) else [v])])
    canonical = urljoin(url, can.get("href").strip()) if can and can.get("href") else ""
    h1 = [" ".join(h.get_text(" ").split()) for h in soup.find_all("h1")][:5]
    imgs = soup.find_all("img")
    # alt="" — законная пометка декоративной картинки (и пикселя счётчика); ошибка — только картинка совсем без alt
    no_alt = sum(1 for i in imgs if i.get("alt") is None)
    mixed = url.startswith("https://") and any((t.get("src") or "").startswith("http://")
                                               for t in soup.find_all(["img", "script", "iframe"]))
    def internal(a: Any) -> str:
        href = a["href"].strip()
        if href.startswith(("mailto:", "tel:", "javascript:", "#")):
            return ""
        absu = urldefrag(urljoin(url, href))[0]
        return absu if absu.startswith("http") and sp.norm_host(urlsplit(absu).hostname or "") == host else ""
    links = [u for u in (internal(a) for a in soup.find_all("a", href=True)) if u]      # для обхода — все ссылки
    for t in soup(["script", "style", "noscript", "svg"]):
        t.decompose()
    text = " ".join(soup.get_text(" ").split())
    toks = sem.tokens(text)
    # тематика страницы — без меню, шапки и подвала (иначе у всех страниц одинаковые слова из навигации)
    for t in soup(["nav", "header", "footer", "aside"]):
        t.decompose()
    for t in soup.find_all(attrs={"class": re.compile(r"(^|[\s_-])(menu|nav|navbar|footer|header|cookie|breadcrumbs?)([\s_-]|$)", re.I)}):
        t.decompose()
    anchors = []   # для перелинковки — только ссылки из содержимого (сквозное меню не в счёт): куда ведёт и с каким анкором
    for a in soup.find_all("a", href=True):
        u = internal(a)
        if u and len(anchors) < 400:
            anchors.append([sp.url_key(u), " ".join(a.get_text(" ").split())[:80]])
    body_toks = sem.tokens(" ".join(soup.get_text(" ").split())) or toks
    lem = Counter(lm for lm, stop in (sem.lemma(w) for w in body_toks[:6000]) if not stop and len(lm) > 2)
    lem = [w for w, _ in lem.most_common(250)]
    return {"title": title, "description": desc, "h1": h1, "canonical": canonical, "robots": robots,
            "words": len(toks), "text_hash": text_hash(text), "images": len(imgs), "img_no_alt": no_alt,
            "mixed": mixed, "links": list(dict.fromkeys(links)), "out_links": anchors, "lemmas": lem}


async def fetch(cl: httpx.AsyncClient, url: str, max_redirects: int = 5) -> dict[str, Any]:
    """GET с ручными редиректами: код, цепочка, итоговый адрес, время, тело (HTML)."""
    chain, cur, t0 = [], url, time.monotonic()
    for _ in range(max_redirects + 1):
        try:
            r = await cl.get(cur, timeout=AUDIT_TIMEOUT, follow_redirects=False)
        except httpx.HTTPError as exc:
            return {"url": url, "status": None, "error": type(exc).__name__, "chain": chain, "final_url": cur,
                    "ms": round(1000 * (time.monotonic() - t0))}
        if r.status_code in (301, 302, 303, 307, 308) and r.headers.get("location"):
            chain.append({"url": cur, "status": r.status_code})
            cur = urljoin(cur, r.headers["location"])
            continue
        ctype = r.headers.get("content-type", "")
        body = r.text[:sem.CRAWL_MAX_BYTES] if "html" in ctype or not ctype else ""
        return {"url": url, "status": r.status_code, "chain": chain, "final_url": cur, "ctype": ctype.split(";")[0],
                "bytes": len(r.content), "ms": round(1000 * (time.monotonic() - t0)), "html": body,
                "xrobots": (r.headers.get("x-robots-tag") or "").lower()}
    return {"url": url, "status": None, "error": "слишком много редиректов", "chain": chain, "final_url": cur, "ms": 0}


async def robots_and_sitemaps(cl: httpx.AsyncClient, base: str) -> tuple[urllib.robotparser.RobotFileParser | None, str, list[str], dict[str, Any]]:
    site: dict[str, Any] = {}
    rp, robots_txt = None, ""
    try:
        r = await cl.get(base + "/robots.txt", timeout=15, follow_redirects=True)
        site["robots_status"] = r.status_code
        if r.status_code == 200 and "<html" not in r.text[:500].lower():
            robots_txt = r.text[:50000]
            rp = urllib.robotparser.RobotFileParser()
            rp.parse(robots_txt.splitlines())
    except httpx.HTTPError:
        site["robots_status"] = None
    maps = [m.strip() for m in re.findall(r"(?im)^\s*sitemap:\s*(\S+)", robots_txt)] or [base + "/sitemap.xml"]
    urls: list[str] = []
    seen_maps: set[str] = set()
    queue = deque(maps)
    while queue and len(urls) < SITEMAP_MAX and len(seen_maps) < 50:
        m = queue.popleft()
        if m in seen_maps:
            continue
        seen_maps.add(m)
        try:
            r = await cl.get(m, timeout=20, follow_redirects=True)
            if r.status_code != 200:
                continue
            root = ET.fromstring(r.content)
        except (httpx.HTTPError, ET.ParseError):
            continue
        tag = root.tag.split("}")[-1]
        locs = [(e.text or "").strip() for e in root.iter() if e.tag.split("}")[-1] == "loc"]
        if tag == "sitemapindex":
            queue.extend(locs)
        else:
            urls += locs
    site.update(sitemaps=sorted(seen_maps), sitemap_urls=len(urls), has_robots=bool(robots_txt),
                has_sitemap=bool(urls))
    return rp, robots_txt, list(dict.fromkeys(urls))[:SITEMAP_MAX], site


async def site_checks(cl: httpx.AsyncClient, domain: str) -> dict[str, Any]:
    """Склейка зеркал и код несуществующей страницы."""
    out: dict[str, Any] = {}
    main = f"https://{domain}/"
    for name, u in (("http", f"http://{domain}/"), ("www", f"https://www.{domain}/")):
        r = await fetch(cl, u)
        out[name] = {"status": r.get("status"), "final_url": r.get("final_url"), "ok": sp.url_key(r.get("final_url") or "") ==
                     sp.url_key(main) and bool(r.get("chain"))}
    r = await fetch(cl, f"https://{domain}/seo-audit-404-check-{int(time.time())}")
    out["not_found"] = {"status": r.get("status"), "ok": r.get("status") in (404, 410)}
    return out


def page_issues(d: dict[str, Any]) -> list[str]:
    iss = []
    st = d.get("status")
    if st is None:
        return ["fetch_error"]
    if st >= 400:
        iss.append("http_error")
    if d.get("chain"):
        iss.append("redirect_chain" if len(d["chain"]) >= 2 else "redirect")
    if st == 200 and d.get("html_page"):
        t = d.get("title") or ""
        if not t:
            iss.append("no_title")
        elif len(t) > 70:
            iss.append("title_long")
        elif len(t) < 10:
            iss.append("title_short")
        if not d.get("description"):
            iss.append("no_description")
        if not d.get("h1"):
            iss.append("no_h1")
        elif len(d["h1"]) > 1:
            iss.append("multi_h1")
        if d.get("canonical") and sp.url_key(d["canonical"]) != sp.url_key(d["final_url"]):
            iss.append("canonical_other")
        if d.get("noindex"):
            iss.append("noindex")
        if (d.get("ms") or 0) > 1500:
            iss.append("slow")
        if (d.get("bytes") or 0) > 2_000_000:
            iss.append("heavy")
        if (d.get("words") or 0) < 150:
            iss.append("thin")
        if d.get("img_no_alt"):
            iss.append("img_alt")
        if d.get("mixed"):
            iss.append("mixed_content")
    return iss


async def run_audit(path: Path, pid: int, max_pages: int | None = None) -> dict[str, Any]:
    with closing(seo.connect(path)) as c:
        p = c.execute("SELECT * FROM seo_projects WHERE id=?", (pid,)).fetchone()
        st = seo.get_settings(c, pid)
        max_pages = max(10, min(int(max_pages or st.get("audit_max_pages") or 300), 2000))
        aid = c.execute("INSERT INTO seo_audits(project_id,started_at,max_pages) VALUES(?,?,?)", (pid, time.time(), max_pages)).lastrowid
        task = sem._task(c, pid, "audit", f"техаудит: до {max_pages} страниц")
    host = sp.norm_host(p["domain"])
    base = f"https://{host}"
    pages: dict[str, dict[str, Any]] = {}
    inlinks: Counter = Counter()
    try:
        async with httpx.AsyncClient(headers={"User-Agent": AUDIT_UA, "Accept-Language": "ru"}) as cl:
            rp, robots_txt, smap, site = await robots_and_sitemaps(cl, base)
            site.update(await site_checks(cl, host))
            in_smap = {sp.url_key(u) for u in smap}
            queue: deque[tuple[str, int]] = deque([(base + "/", 0)] + [(u, 1) for u in smap if sp.norm_host(u) == host])
            seen: set[str] = set()
            sem_ = asyncio.Semaphore(AUDIT_PARALLEL)

            async def one(url: str, depth: int) -> None:
                async with sem_:
                    blocked = rp is not None and not rp.can_fetch(AUDIT_UA, url)
                    d: dict[str, Any] = {"url": url, "depth": depth, "blocked": blocked, "in_sitemap": sp.url_key(url) in in_smap}
                    if blocked:
                        pages[url] = d
                        return
                    r = await fetch(cl, url)
                    html = r.pop("html", "") or ""
                    d.update(r)
                    if html and d.get("status") == 200:
                        info = await asyncio.to_thread(parse_html, html, d["final_url"], host)
                        links = info.pop("links")
                        d.update(info, html_page=True, links_out=len(links))
                        d["noindex"] = "noindex" in (info["robots"] + "," + d.get("xrobots", ""))
                        for lk in links:
                            if lk != d["final_url"]:
                                inlinks[sp.url_key(lk)] += 1
                            k = sp.url_key(lk)
                            if k not in seen and not SKIP_EXT.search(urlsplit(lk).path) and depth < MAX_DEPTH:
                                seen.add(k)
                                queue.append((lk, depth + 1))
                    pages[url] = d
                    await asyncio.sleep(AUDIT_PAUSE)

            for u, _ in list(queue):
                seen.add(sp.url_key(u))
            while queue and len(pages) < max_pages:
                batch = []
                while queue and len(batch) < AUDIT_PARALLEL * 2 and len(pages) + len(batch) < max_pages:
                    batch.append(queue.popleft())
                await asyncio.gather(*(one(u, dp) for u, dp in batch))
        # проблемы, дубли, сироты
        titles = Counter(d.get("title") for d in pages.values() if d.get("title") and d.get("status") == 200)
        descs = Counter(d.get("description") for d in pages.values() if d.get("description") and d.get("status") == 200)
        summary: Counter = Counter()
        codes: Counter = Counter()
        with closing(seo.connect(path)) as c:
            for url, d in pages.items():
                iss = [] if d.get("blocked") else page_issues(d)
                if d.get("title") and titles[d["title"]] > 1:
                    iss.append("dup_title")
                if d.get("description") and descs[d["description"]] > 1:
                    iss.append("dup_description")
                if d["in_sitemap"]:
                    if d.get("blocked"):
                        iss.append("blocked_in_sitemap")
                    elif d.get("noindex"):
                        iss.append("noindex_in_sitemap")
                    elif d.get("status") and d["status"] != 200 or d.get("chain"):
                        iss.append("bad_in_sitemap")
                    if not inlinks.get(sp.url_key(url)) and sp.url_key(url) != host:
                        iss.append("orphan")
                elif d.get("status") == 200 and d.get("html_page") and not d.get("noindex") and smap:
                    iss.append("not_in_sitemap")
                d["inlinks"] = inlinks.get(sp.url_key(url), 0)
                codes[str(d.get("status") or ("robots" if d.get("blocked") else "—"))] += 1
                for i in iss:
                    summary[i] += 1
                c.execute("INSERT OR REPLACE INTO seo_audit_pages(audit_id,url,data,issues) VALUES(?,?,?,?)",
                          (aid, url, json.dumps({k: v for k, v in d.items() if k != "html"}, ensure_ascii=False, default=str),
                           json.dumps(iss)))
            site["robots_txt_lines"] = len(robots_txt.splitlines())
            sev = Counter()
            for code, n in summary.items():
                sev[ISSUES[code][0]] += n
            c.execute("UPDATE seo_audits SET finished_at=?, status='done', pages=?, summary=?, site=? WHERE id=?",
                      (time.time(), len(pages), json.dumps({"issues": dict(summary), "severity": dict(sev), "codes": dict(codes)}),
                       json.dumps(site, ensure_ascii=False, default=str), aid))
            # кандидаты на переобход: страницы sitemap и 200 из аудита
            for url, d in pages.items():
                if d.get("status") == 200 and d.get("html_page"):
                    add_recrawl_candidate(c, pid, d["final_url"], "аудит" if not d["in_sitemap"] else "sitemap")
            sem._finish(c, task, 0, 0, 0, f"страниц {len(pages)}, проблем {sum(summary.values())}")
        return {"ok": True, "audit_id": aid, "pages": len(pages)}
    except Exception as exc:  # noqa: BLE001
        with closing(seo.connect(path)) as c:
            c.execute("UPDATE seo_audits SET finished_at=?, status='error', error=?, pages=? WHERE id=?",
                      (time.time(), f"{type(exc).__name__}: {exc}"[:500], len(pages), aid))
            sem._finish(c, task, 0, 0, 1, f"ошибка: {exc}"[:300])
        raise


def audit_report(c: sqlite3.Connection, pid: int, aid: int | None = None) -> dict[str, Any]:
    a = c.execute("SELECT * FROM seo_audits WHERE project_id=? " + ("AND id=? " if aid else "") + "ORDER BY id DESC LIMIT 1",
                  (pid, aid) if aid else (pid,)).fetchone()
    history = [dict(r) for r in c.execute("SELECT id, started_at, finished_at, status, pages, summary FROM seo_audits "
                                          "WHERE project_id=? ORDER BY id DESC LIMIT 10", (pid,))]
    for h in history:
        h["severity"] = json.loads(h.pop("summary") or "{}").get("severity", {})
    if not a:
        return {"audit": None, "history": history, "issues": [], "pages": []}
    indexed = {sp.url_key(r["url"]) for r in c.execute("SELECT url FROM seo_indexed WHERE project_id=?", (pid,))}
    pages = []
    for r in c.execute("SELECT * FROM seo_audit_pages WHERE audit_id=?", (a["id"],)):
        d = json.loads(r["data"])
        iss = json.loads(r["issues"])
        pages.append({"url": r["url"], "status": d.get("status"), "final_url": d.get("final_url"), "title": d.get("title", ""),
                      "h1": (d.get("h1") or [""])[0] if d.get("h1") else "", "words": d.get("words"), "ms": d.get("ms"),
                      "depth": d.get("depth"), "inlinks": d.get("inlinks"), "in_sitemap": d.get("in_sitemap"),
                      "noindex": d.get("noindex"), "blocked": d.get("blocked"), "canonical": d.get("canonical", ""),
                      "indexed": (sp.url_key(d.get("final_url") or r["url"]) in indexed) if indexed else None,
                      "issues": iss, "worst": min((["critical", "warning", "notice"].index(ISSUES[i][0]) for i in iss), default=3)})
    pages.sort(key=lambda x: (x["worst"], -len(x["issues"]), x["url"]))
    s = json.loads(a["summary"] or "{}")
    issues = [{"code": k, "severity": ISSUES[k][0], "label": ISSUES[k][1], "pages": n} for k, n in (s.get("issues") or {}).items()]
    issues.sort(key=lambda x: (["critical", "warning", "notice"].index(x["severity"]), -x["pages"]))
    return {"audit": {k: a[k] for k in a.keys() if k not in ("summary", "site")}, "summary": s, "site": json.loads(a["site"] or "{}"),
            "issues": issues, "pages": pages, "history": history, "indexed_known": bool(indexed),
            "indexed_count": len(indexed)}


# ---------- мониторинг изменений ----------
def watch_urls(c: sqlite3.Connection, pid: int) -> list[str]:
    p = c.execute("SELECT * FROM seo_projects WHERE id=?", (pid,)).fetchone()
    host = sp.norm_host(p["domain"])
    urls = [f"https://{host}/"]
    for r in c.execute("SELECT url FROM seo_clusters WHERE project_id=? AND url!='' UNION SELECT target_url FROM seo_keywords "
                       "WHERE project_id=? AND kind='track' AND target_url!=''", (pid, pid)):
        # в URL кластера бывают пояснения: «/products/consent/ (блок шаблонов)», «/x/ + карточка на wordpress.org»
        u = (r[0].strip().split() or [""])[0]
        if not u:
            continue
        if u.startswith("/"):
            u = f"https://{host}{u}"
        elif "//" not in u:
            u = "https://" + u
        if sp.domain_match(urlsplit(u).hostname or "", host):
            urls.append(u)
    out, seen = [], set()
    for u in urls:
        if sp.url_key(u) not in seen:
            seen.add(sp.url_key(u))
            out.append(u)
    return out[:300]


async def snapshot(cl: httpx.AsyncClient, url: str, host: str) -> dict[str, Any]:
    r = await fetch(cl, url)
    html = r.pop("html", "") or ""
    d = {"status": r.get("status"), "final_url": r.get("final_url") or url}
    if html and r.get("status") == 200:
        info = await asyncio.to_thread(parse_html, html, d["final_url"], host)
        d.update(title=info["title"], description=info["description"], h1=" | ".join(info["h1"]), canonical=info["canonical"],
                 robots=",".join(x for x in (info["robots"], r.get("xrobots", "")) if x), words=info["words"],
                 text_hash=info["text_hash"])
    return d


def diff(old: dict[str, Any], new: dict[str, Any]) -> list[tuple[str, Any, Any, bool]]:
    out = []
    for f in WATCH_FIELDS:
        if f == "words":
            continue
        if (old.get(f) or "") != (new.get(f) or "") and not (f == "final_url" and sp.url_key(old.get(f) or "") == sp.url_key(new.get(f) or "")):
            out.append((f, old.get(f), new.get(f), f in IMPORTANT))
    if old.get("text_hash") and new.get("text_hash") and old["text_hash"] != new["text_hash"]:
        ow, nw = int(old.get("words") or 0), int(new.get("words") or 0)
        big = ow and abs(nw - ow) / ow >= 0.1
        out.append(("text", f"{ow} слов", f"{nw} слов", bool(big)))
    return out


async def check_changes(path: Path, pid: int, notify: Callable | None = None) -> dict[str, Any]:
    with closing(seo.connect(path)) as c:
        p = c.execute("SELECT * FROM seo_projects WHERE id=?", (pid,)).fetchone()
        st = seo.get_settings(c, pid, reveal=True)
        urls = watch_urls(c, pid)
        old = {r["url"]: json.loads(r["data"] or "{}") for r in c.execute("SELECT url, data FROM seo_watch WHERE project_id=?", (pid,))}
    host = sp.norm_host(p["domain"])
    changes: list[tuple[str, str, Any, Any, bool]] = []
    new_data: dict[str, dict[str, Any]] = {}
    async with httpx.AsyncClient(headers={"User-Agent": AUDIT_UA, "Accept-Language": "ru"}) as cl:
        for u in urls:
            new_data[u] = await snapshot(cl, u, host)
            if u in old and old[u]:
                changes += [(u, *x) for x in diff(old[u], new_data[u])]
            await asyncio.sleep(AUDIT_PAUSE)
        rob = f"https://{host}/robots.txt"
        try:
            r = await cl.get(rob, timeout=15, follow_redirects=True)
            rtxt = r.text[:20000] if r.status_code == 200 else f"HTTP {r.status_code}"
        except httpx.HTTPError as exc:
            rtxt = f"ошибка {type(exc).__name__}"
        new_data[rob] = {"robots_txt": rtxt, "text_hash": text_hash(rtxt)}
        if rob in old and old[rob].get("text_hash") and old[rob]["text_hash"] != new_data[rob]["text_hash"]:
            changes.append((rob, "robots_txt", old[rob].get("robots_txt", "")[:2000], rtxt[:2000], True))
    now = time.time()
    with closing(seo.connect(path)) as c:
        for u, d in new_data.items():
            changed = any(x[0] == u for x in changes)
            if u != rob:
                add_recrawl_candidate(c, pid, d.get("final_url") or u, "страница кластера")
            c.execute("INSERT INTO seo_watch(project_id,url,data,checked_at,changed_at) VALUES(?,?,?,?,?) ON CONFLICT(project_id,url) "
                      "DO UPDATE SET data=excluded.data, checked_at=excluded.checked_at, "
                      "changed_at=CASE WHEN ? THEN excluded.checked_at ELSE seo_watch.changed_at END",
                      (pid, u, json.dumps(d, ensure_ascii=False), now, now if changed else None, int(changed)))
        for u, f, o, n, imp in changes:
            c.execute("INSERT INTO seo_changes(project_id,date,url,field,old,new,important,created_at) VALUES(?,?,?,?,?,?,?,?)",
                      (pid, seo.today(), u, f, None if o is None else str(o)[:3000], None if n is None else str(n)[:3000], int(imp), now))
            if f != "robots_txt":
                add_recrawl_candidate(c, pid, u, "изменилась")
        c.commit()
    imp = [x for x in changes if x[4]]
    if imp:
        names = {"status": "код ответа", "final_url": "адрес (редирект)", "robots": "meta robots", "canonical": "canonical",
                 "title": "title", "h1": "H1", "text": "текст", "robots_txt": "robots.txt", "description": "description"}
        text = f"SEO · {p['domain']} · изменения страниц ({len(imp)}):\n" + "\n".join(
            f"• {u.replace('https://', '')}: {names.get(f, f)} — «{str(o or '—')[:80]}» → «{str(n or '—')[:80]}»"
            for u, f, o, n, _ in imp[:15])
        if st.get("tg_bot_token") and st.get("tg_chat"):
            try:
                await seo.send_telegram(st["tg_bot_token"], st["tg_chat"], text)
            except Exception as exc:  # noqa: BLE001
                print(f"[seo] telegram (изменения): {exc}", flush=True)
        if notify and p["created_by"]:
            try:
                notify(int(p["created_by"]), f"SEO: изменились страницы {p['domain']}", f"{len(imp)} важных изменений", "#/seo-changes")
            except Exception:  # noqa: BLE001
                pass
    return {"ok": True, "urls": len(new_data), "changes": len(changes), "important": len(imp), "first_run": not old}


# ---------- индексация и переобход (Вебмастер) ----------
def add_recrawl_candidate(c: sqlite3.Connection, pid: int, url: str, source: str) -> None:
    row = c.execute("SELECT sources FROM seo_recrawl WHERE project_id=? AND url=?", (pid, url)).fetchone()
    srcs = set(json.loads(row["sources"])) if row else set()
    srcs.add(source)
    c.execute("INSERT INTO seo_recrawl(project_id,url,sources,updated_at) VALUES(?,?,?,?) ON CONFLICT(project_id,url) "
              "DO UPDATE SET sources=excluded.sources, updated_at=excluded.updated_at",
              (pid, url, json.dumps(sorted(srcs), ensure_ascii=False), time.time()))


async def wm_host(path: Path, pid: int) -> tuple[sl.Webmaster, str, int]:
    with closing(seo.connect(path)) as c:
        p = c.execute("SELECT * FROM seo_projects WHERE id=?", (pid,)).fetchone()
        st = seo.get_settings(c, pid, reveal=True)
    wm = sl.Webmaster(st.get("wm_token") or "")
    hid = await wm.host_id(p["domain"])
    return wm, hid, await wm.uid()


async def sync_indexing(path: Path, pid: int, limit_total: int = 5000) -> dict[str, Any]:
    wm, hid, uid = await wm_host(path, pid)
    out, offset = [], 0
    while offset < limit_total:
        j = await wm.get(f"/user/{uid}/hosts/{hid}/search-urls/in-search/samples", {"offset": offset, "limit": 100})
        items = j.get("samples") or []
        out += items
        offset += 100
        if not items or offset >= int(j.get("count") or 0):
            break
        await asyncio.sleep(0.3)
    now = time.time()
    with closing(seo.connect(path)) as c:
        c.execute("DELETE FROM seo_indexed WHERE project_id=?", (pid,))
        c.executemany("INSERT OR REPLACE INTO seo_indexed(project_id,url,title,last_access,synced_at) VALUES(?,?,?,?,?)",
                      [(pid, s.get("url") or "", s.get("title") or "", s.get("last_access"), now) for s in out if s.get("url")])
        c.commit()
    return {"ok": True, "in_search": len(out)}


def recrawl_list(c: sqlite3.Connection, pid: int) -> list[dict[str, Any]]:
    """Список страниц с решением и признаком «к отправке» (для auto — изменилась после прошлой отправки и в порядке)."""
    watch = {sp.url_key(r["url"]): r for r in c.execute("SELECT * FROM seo_watch WHERE project_id=?", (pid,))}
    a = c.execute("SELECT id FROM seo_audits WHERE project_id=? AND status='done' ORDER BY id DESC LIMIT 1", (pid,)).fetchone()
    audit = {}
    if a:
        for r in c.execute("SELECT url, data FROM seo_audit_pages WHERE audit_id=?", (a["id"],)):
            d = json.loads(r["data"])
            audit[sp.url_key(d.get("final_url") or r["url"])] = d
    out = []
    for r in c.execute("SELECT * FROM seo_recrawl WHERE project_id=? ORDER BY url", (pid,)):
        k = sp.url_key(r["url"])
        w, d = watch.get(k), audit.get(k, {})
        wd = json.loads(w["data"]) if w else {}
        status = wd.get("status") or d.get("status")
        noindex = "noindex" in (wd.get("robots") or "") or bool(d.get("noindex"))
        changed_at = w["changed_at"] if w else None
        bad = (status is not None and status != 200) or noindex or bool(d.get("blocked"))
        reason = "не 200 / noindex / запрет robots" if bad else ""
        due = False
        if r["decision"] == "send":
            due = not bad and (not r["last_sent"] or (changed_at or 0) > (r["last_sent"] or 0))
        elif r["decision"] == "auto":
            due = not bad and bool(changed_at) and (changed_at or 0) > (r["last_sent"] or 0)
        out.append({"url": r["url"], "decision": r["decision"], "sources": json.loads(r["sources"]), "status": status,
                    "noindex": noindex, "changed_at": changed_at, "last_sent": r["last_sent"], "state": r["state"],
                    "error": r["error"], "task_id": r["task_id"], "due": due, "reason": reason})
    return out


async def recrawl_quota(path: Path, pid: int) -> dict[str, Any]:
    wm, hid, uid = await wm_host(path, pid)
    j = await wm.get(f"/user/{uid}/hosts/{hid}/recrawl/quota")
    return {"daily_quota": j.get("daily_quota"), "remainder": j.get("quota_remainder")}


async def recrawl_send(path: Path, pid: int, urls: list[str] | None = None) -> dict[str, Any]:
    """Отправить страницы на переобход: urls — явно выбранные (кроме «не отправлять»), иначе — все «к отправке»."""
    with closing(seo.connect(path)) as c:
        lst = recrawl_list(c, pid)
    if urls:
        want = {sp.url_key(u) for u in urls}
        todo = [r for r in lst if sp.url_key(r["url"]) in want and r["decision"] != "skip"]
    else:
        todo = [r for r in lst if r["due"]]
    if not todo:
        return {"ok": True, "sent": 0, "note": "нечего отправлять"}
    wm, hid, uid = await wm_host(path, pid)
    q = await wm.get(f"/user/{uid}/hosts/{hid}/recrawl/quota")
    left = int(q.get("quota_remainder") or 0)
    sent, errors, note = 0, 0, ""
    for r in todo:
        if left <= 0:
            note = f"суточная квота исчерпана — отправлено {sent}, остальное завтра"
            break
        try:
            j = await wm.post(f"/user/{uid}/hosts/{hid}/recrawl/queue", {"url": r["url"]})
            state, err, tid = "IN_PROGRESS", "", j.get("task_id")
            sent += 1
            left -= 1
            with closing(seo.connect(path)) as c:      # событие для «Эффекта правок»
                from . import seo_growth
                seo_growth.log_event(c, pid, r["url"], "recrawl", "Отправлена на переобход в Вебмастер")
                c.commit()
        except sl.WebmasterError as exc:
            state, err, tid = "ERROR", str(exc)[:300], None
            errors += 1
            if "QUOTA" in str(exc).upper():
                note = "суточная квота исчерпана"
                break
        with closing(seo.connect(path)) as c:
            c.execute("UPDATE seo_recrawl SET last_sent=CASE WHEN ?='' THEN ? ELSE last_sent END, task_id=COALESCE(?, task_id), "
                      "state=?, error=?, updated_at=? WHERE project_id=? AND url=?",
                      (err, time.time(), tid, state, err, time.time(), pid, r["url"]))
            c.commit()
        await asyncio.sleep(0.3)
    return {"ok": True, "sent": sent, "errors": errors, "note": note, "quota_left": left}


async def recrawl_refresh(path: Path, pid: int) -> dict[str, Any]:
    """Статусы задач переобхода из очереди Вебмастера (за 14 дней)."""
    wm, hid, uid = await wm_host(path, pid)
    j = await wm.get(f"/user/{uid}/hosts/{hid}/recrawl/queue", {"limit": 100})
    tasks = j.get("tasks") or []
    with closing(seo.connect(path)) as c:
        for t in tasks:
            c.execute("UPDATE seo_recrawl SET state=?, updated_at=? WHERE project_id=? AND (task_id=? OR url=?)",
                      (t.get("state") or "", time.time(), pid, t.get("task_id"), t.get("url")))
        c.commit()
    return {"ok": True, "tasks": len(tasks)}


async def daily(path: Path, pid: int, notify: Callable | None = None) -> None:
    """Раз в сутки: мониторинг изменений; индексация и переобход — когда есть токен и данные сайта в Вебмастере."""
    with closing(seo.connect(path)) as c:
        if c.execute("SELECT 1 FROM seo_tasks WHERE project_id=? AND kind='site_daily' AND date=?", (pid, seo.today())).fetchone():
            return
        st = seo.get_settings(c, pid, reveal=True)
        task = sem._task(c, pid, "site_daily", "ежедневно: изменения страниц, индексация, переобход")
    notes = []
    if st.get("watch_daily"):
        r = await check_changes(path, pid, notify)
        notes.append(f"изменения: страниц {r['urls']}, изменений {r['changes']} (важных {r['important']})")
    if st.get("wm_token"):
        try:
            # Пока Вебмастер не загрузил данные сайта (HOST_NOT_LOADED), индексации нет, а переобход уже работает
            try:
                r = await sync_indexing(path, pid)
                notes.append(f"в поиске {r['in_search']} страниц")
            except sl.WebmasterError as exc:
                notes.append(f"индексация: {str(exc)[:120]}")
            if st.get("recrawl_auto"):
                r = await recrawl_send(path, pid)
                notes.append(f"переобход: отправлено {r['sent']}" + (f" ({r['note']})" if r.get("note") else ""))
            await recrawl_refresh(path, pid)
        except (sl.WebmasterError, httpx.HTTPError) as exc:
            notes.append(f"Вебмастер: {str(exc)[:150]}")
    with closing(seo.connect(path)) as c:
        sem._finish(c, task, 0, 0, 0, "; ".join(notes) or "мониторинг выключен")


# ---------- API ----------
class AuditIn(BaseModel):
    max_pages: int = Field(default=0, ge=0, le=2000)


class DecisionIn(BaseModel):
    urls: list[str] = Field(min_length=1, max_length=2000)
    decision: str = Field(pattern="^(auto|send|skip)$")


class UrlsIn(BaseModel):
    urls: list[str] = Field(default_factory=list, max_length=2000)


class AddUrlsIn(BaseModel):
    text: str = Field(min_length=4, max_length=200_000)


def register(router: APIRouter, path: Path, principal_dep: Callable, user: Callable, editor: Callable, proj: Callable,
             notify: Callable | None = None) -> None:
    init_audit(path)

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
            raise HTTPException(status_code=409, detail="Эта задача по проекту уже идёт — ход в «Журнале»")

        async def job() -> None:
            async with lock:
                try:
                    await factory()
                except Exception as exc:  # noqa: BLE001
                    print(f"[seo] {kind}, проект {pid}: {type(exc).__name__}: {exc}", flush=True)
        asyncio.get_event_loop().create_task(job())
        return {"started": True}

    async def wm_call(coro: Any) -> Any:
        try:
            return await coro
        except (sl.WebmasterError, httpx.HTTPError) as exc:
            raise HTTPException(status_code=422, detail=str(exc)[:300]) from exc

    @router.get("/projects/{pid}/audit")
    def get_audit(pid: int, audit_id: int = 0, principal: dict = Depends(need_user)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
            r = audit_report(c, pid, audit_id or None)
            r["labels"] = {k: {"severity": v[0], "label": v[1]} for k, v in ISSUES.items()}
            return r

    @router.post("/projects/{pid}/audit")
    async def start_audit(pid: int, body: AuditIn, principal: dict = Depends(need_editor)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
        return bg(pid, "audit", lambda: run_audit(path, pid, body.max_pages or None))

    @router.get("/projects/{pid}/changes")
    def get_changes(pid: int, days: int = 30, principal: dict = Depends(need_user)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
            since = time.time() - max(1, min(days, 365)) * 86400
            return {"changes": [dict(r) for r in c.execute("SELECT * FROM seo_changes WHERE project_id=? AND created_at>=? "
                                                          "ORDER BY id DESC LIMIT 500", (pid, since))],
                    "watched": [{"url": r["url"], "checked_at": r["checked_at"], "changed_at": r["changed_at"],
                                 **{k: v for k, v in json.loads(r["data"] or "{}").items() if k in ("status", "title", "words")}}
                                for r in c.execute("SELECT * FROM seo_watch WHERE project_id=? ORDER BY url", (pid,))]}

    @router.post("/projects/{pid}/changes/check")
    async def changes_now(pid: int, principal: dict = Depends(need_editor)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
        return bg(pid, "watch", lambda: check_changes(path, pid, notify))

    @router.post("/projects/{pid}/indexing/sync")
    async def indexing_now(pid: int, principal: dict = Depends(need_editor)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
        return await wm_call(sync_indexing(path, pid))

    @router.get("/projects/{pid}/recrawl")
    async def get_recrawl(pid: int, principal: dict = Depends(need_user)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
            st = seo.get_settings(c, pid)
            rows = recrawl_list(c, pid)
        quota, wm_error = None, ""
        if st.get("wm_token"):
            try:
                quota = await recrawl_quota(path, pid)
            except (sl.WebmasterError, httpx.HTTPError) as exc:
                wm_error = str(exc)[:300]
        else:
            wm_error = "Яндекс ID не подключён (Настройки SEO)"
        return {"rows": rows, "quota": quota, "wm_error": wm_error, "auto": bool(st.get("recrawl_auto"))}

    @router.put("/projects/{pid}/recrawl/decision")
    def put_decision(pid: int, body: DecisionIn, principal: dict = Depends(need_editor)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
            n = 0
            for u in body.urls:
                n += c.execute("UPDATE seo_recrawl SET decision=?, updated_at=? WHERE project_id=? AND url=?",
                               (body.decision, time.time(), pid, u)).rowcount
            c.commit()
        return {"updated": n}

    @router.post("/projects/{pid}/recrawl/urls")
    def add_urls(pid: int, body: AddUrlsIn, principal: dict = Depends(need_editor)):
        with closing(seo.connect(path)) as c:
            p = proj(c, pid)
            n = 0
            for line in body.text.split():
                u = line.strip()
                if u.startswith("/"):
                    u = f"https://{p['domain']}{u}"
                if u.startswith("http") and sp.domain_match(urlsplit(u).hostname or "", p["domain"]):
                    add_recrawl_candidate(c, pid, u, "вручную")
                    c.execute("UPDATE seo_recrawl SET decision='send' WHERE project_id=? AND url=? AND decision='auto'", (pid, u))
                    n += 1
            c.commit()
        return {"added": n}

    @router.post("/projects/{pid}/recrawl/send")
    async def send_now(pid: int, body: UrlsIn, principal: dict = Depends(need_editor)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
        return await wm_call(recrawl_send(path, pid, body.urls or None))

    @router.post("/projects/{pid}/recrawl/refresh")
    async def refresh_now(pid: int, principal: dict = Depends(need_editor)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
        return await wm_call(recrawl_refresh(path, pid))
