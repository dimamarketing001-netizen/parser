"""SEO, этап 2 (2026-12-01): семантика конкурентов и кластеризация.

* Подбор запросов: подсказки Яндекса (JSON-эндпоинт suggest, вежливая пауза) с хвостами (пробел, а–я, «как», «что»,
  «для», «бесплатно», «пример», «код») + Wordstat API (GetTop: популярные и похожие запросы). Найденное — в пул
  (seo_keywords.kind='pool'): ежедневно не снимается, в отслеживаемые переводится кнопкой.
* Частоты Wordstat API: широкая (фраза), фразовая ("фраза"), точная ("!слово !слово") — по 1 запросу GetTop на вид.
* Gap-анализ: пул прогоняется через Search API (по бюджету) → «запросы конкурента, которых нет у нас» (конкурент
  в ТОП-10, мы — нет или ниже 30) и индекс «домен → сколько запросов в ТОП-10» (подсказка новых конкурентов).
* Кластеризация по выдаче: hard/soft, порог общих URL (по умолчанию 4 из 10), главный запрос (макс. точная частота),
  рекомендуемый URL, конфликты (запросы кластера ведут на разные наши страницы).
* Анализ ТОП для ТЗ: страницы ТОП-10 скачиваются HTTP-краулером (robots.txt соблюдается), основной текст —
  trafilatura, леммы — pymorphy3; объём, H1–H3, FAQ, таблицы, видео, микроразметка, LSI, плотность ключа,
  классическая и академическая тошнота; экспорт ТЗ в XLSX/DOCX.

Платные вызовы (Wordstat, Search API) проверяют бюджет проекта и пишутся в seo_api_calls / seo_snapshots.
"""
from __future__ import annotations

import asyncio
import io
import json
import math
import re
import sqlite3
import statistics
import time
import urllib.robotparser
from collections import Counter
from contextlib import closing
from pathlib import Path
from typing import Any, Callable
from urllib.parse import urljoin, urlsplit

import httpx
from fastapi import APIRouter, Depends, HTTPException
from fastapi.responses import Response
from pydantic import BaseModel, Field

from . import seo
from . import seo_providers as sp

WORDSTAT_TOP_URL = "https://searchapi.api.cloud.yandex.net/v2/wordstat/topRequests"
SUGGEST_URL = "https://suggest.yandex.ru/suggest-ff.cgi"
SUGGEST_PAUSE = 0.35
WORDSTAT_PAUSE = 0.12          # квота 10 запросов в секунду
TAILS = [""] + list("абвгдежзиклмнопрстуфхцчшэюя") + ["как", "что", "для", "бесплатно", "пример", "код"]
CRAWL_UA = "Mozilla/5.0 (compatible; SEO-TopAnalyzer/1.0; internal)"
CRAWL_MAX_BYTES = 3_000_000
STOP_POS = {"PREP", "CONJ", "PRCL", "INTJ", "NPRO", "PRED", "NUMR"}
# служебные и общие слова, которые pymorphy относит к знаменательным частям речи — в LSI не нужны
STOP_LEMMAS = set("""быть мочь который каждый свой весь этот тот такой один раз также еще уже очень если или как так это
можно нужно другой самый наш ваш его ее их сам иметь стать есть хотеть год день время человек вид часть
какой любой многий некоторый всякий иной данный ряд случай сейчас здесь там тут где когда потом затем просто
лишь только более менее около после перед между через без для при про над под из от до ваше наше
очень например вообще именно вполне почти совсем всегда никогда снова опять сразу""".split())
WORD_RE = re.compile(r"[a-zа-яё][a-zа-яё\-]*", re.I)

_sem_locks: dict[int, asyncio.Lock] = {}


# ---------- провайдеры ----------
class YandexWordstat:
    """FrequencyProvider: Wordstat API (Yandex Search API v2, GetTop). Ключ и каталог — те же, что у Search API."""
    name = "wordstat"

    def __init__(self, folder_id: str, api_key: str, http: httpx.AsyncClient | None = None):
        if not folder_id or not api_key:
            raise sp.SerpError("Не заданы folder_id и API-ключ Yandex Cloud (Настройки SEO)")
        self.yc = sp.YandexCloudSearch(folder_id, api_key, deferred=False, http=http)
        self.folder_id = folder_id

    async def top(self, phrase: str, regions: list[int] | None = None, num: int = 50) -> dict[str, Any]:
        body = {"phrase": phrase[:400], "numPhrases": str(max(1, min(num, 250))), "devices": ["DEVICE_ALL"],
                "folderId": self.folder_id}
        if regions:
            body["regions"] = [str(r) for r in regions]
        return await self.yc._post(WORDSTAT_TOP_URL, body)

    @staticmethod
    def operators(phrase: str) -> tuple[str, str, str]:
        """Широкая / "фразовая" / "!точная" — операторы Wordstat."""
        words = phrase.split()
        return phrase, f'"{phrase}"', '"' + " ".join("!" + w for w in words) + '"'

    async def frequencies(self, phrase: str, regions: list[int] | None = None) -> tuple[int | None, int | None, int | None]:
        out = []
        for q in self.operators(phrase):
            j = await self.top(q, regions, 1)
            out.append(int(j["totalCount"]) if str(j.get("totalCount", "")).isdigit() else None)
            await asyncio.sleep(WORDSTAT_PAUSE)
        return out[0], out[1], out[2]


async def suggest(part: str, region: int = 213, http: httpx.AsyncClient | None = None) -> list[str]:
    """Подсказки Яндекса по началу запроса (JSON: [part, [подсказки, …]])."""
    cl = http or httpx.AsyncClient(timeout=20)
    try:
        r = await cl.get(SUGGEST_URL, params={"part": part, "uil": "ru", "v": 3, "sn": 10, "lr": region},
                         headers={"User-Agent": CRAWL_UA})
    finally:
        if http is None:
            await cl.aclose()
    if r.status_code != 200:
        return []
    try:
        data = r.json()
    except ValueError:
        return []
    items = data[1] if isinstance(data, list) and len(data) > 1 and isinstance(data[1], list) else []
    out = []
    for it in items:
        s = it if isinstance(it, str) else (it[1] if isinstance(it, list) and len(it) > 1 and isinstance(it[1], str) else "")
        s = seo.norm_phrase(s)
        if s:
            out.append(s)
    return out


# ---------- чистые функции ----------
_morph = None


def morph():
    global _morph
    if _morph is None:
        import pymorphy3
        _morph = pymorphy3.MorphAnalyzer()
    return _morph


_lemma_cache: dict[str, tuple[str, bool]] = {}


def lemma(word: str) -> tuple[str, bool]:
    """(лемма, стоп-слово?)"""
    w = word.lower().replace("ё", "е")
    if w in _lemma_cache:
        return _lemma_cache[w]
    if re.fullmatch(r"[a-z\-]+", w):
        res = (w, len(w) < 3)
    else:
        p = morph().parse(w)[0]
        nf = p.normal_form.replace("ё", "е")
        res = (nf, (p.tag.POS in STOP_POS) or len(w) < 3 or nf in STOP_LEMMAS)
    if len(_lemma_cache) < 300_000:
        _lemma_cache[w] = res
    return res


def tokens(text: str) -> list[str]:
    return WORD_RE.findall((text or "").lower())


def content_lemmas(phrase: str) -> set[str]:
    return {l for l, stop in (lemma(w) for w in tokens(phrase)) if not stop}


def text_stats(text: str, key_phrase: str) -> dict[str, Any]:
    words = tokens(text)
    n = len(words)
    lem = Counter()
    for w in words:
        l, stop = lemma(w)
        if not stop:
            lem[l] += 1
    key_lemmas = {lemma(w)[0] for w in tokens(key_phrase) if not lemma(w)[1]}
    key_occ = sum(lem[k] for k in key_lemmas)
    norm_text = " ".join(words)
    exact = len(re.findall(r"(?<!\w)" + re.escape(" ".join(tokens(key_phrase))) + r"(?!\w)", norm_text)) if key_phrase else 0
    top = lem.most_common(10)
    return {"words": n, "lemmas": dict(lem), "key_occ": key_occ, "key_exact": exact,
            "key_density": round(key_occ / n, 4) if n else 0.0,
            "nausea_classic": round(math.sqrt(top[0][1]), 2) if top else 0.0,
            # академическая тошнота: доля 10 самых частых значимых лемм в объёме текста, %
            "nausea_academic": round(100 * sum(c for _, c in top) / n, 1) if n else 0.0}


def parse_page(html: str, url: str) -> dict[str, Any]:
    """Структура страницы: title, description, H1–H3, таблицы, видео, FAQ, микроразметка, основной текст."""
    from bs4 import BeautifulSoup
    soup = BeautifulSoup(html, "html.parser")
    for t in soup(["script", "style", "noscript", "svg"]):
        if t.name == "script" and (t.get("type") or "").lower() == "application/ld+json":
            continue
        t.decompose()
    title = " ".join((soup.title.get_text(" ") if soup.title else "").split())
    md = soup.find("meta", attrs={"name": re.compile("^description$", re.I)})
    desc = " ".join((md.get("content") or "").split()) if md else ""
    hs = {lvl: [" ".join(h.get_text(" ").split()) for h in soup.find_all(lvl)] for lvl in ("h1", "h2", "h3")}
    types: list[str] = []
    for s in soup.find_all("script", attrs={"type": re.compile("ld\\+json", re.I)}):
        try:
            data = json.loads(s.string or s.get_text() or "{}")
        except ValueError:
            continue
        stack = data if isinstance(data, list) else [data]
        while stack:
            x = stack.pop()
            if isinstance(x, dict):
                t = x.get("@type")
                types += t if isinstance(t, list) else ([t] if t else [])
                stack += [v for v in x.values() if isinstance(v, (dict, list))]
            elif isinstance(x, list):
                stack += x
    types += [str(e.get("itemtype")).rstrip("/").split("/")[-1] for e in soup.find_all(attrs={"itemtype": True})]
    video = bool(soup.find("video")) or any(re.search(r"youtube|youtu\.be|rutube|vk\.com/video|vimeo|dzen\.ru/(video|embed)",
                                                       f.get("src") or "") for f in soup.find_all("iframe"))
    questions = [h for h in hs["h2"] + hs["h3"] if h.endswith("?")]
    faq = "FAQPage" in types or len(questions) >= 3 or len(soup.find_all("details")) >= 3
    try:
        import trafilatura
        main = trafilatura.extract(html, include_comments=False, include_tables=True, url=url) or ""
    except Exception:  # noqa: BLE001
        main = ""
    if len(tokens(main)) < 50:
        main = " ".join(soup.get_text(" ").split())
    return {"title": title, "description": desc, "h1": hs["h1"][:3], "h2": hs["h2"][:40], "h3": hs["h3"][:60],
            "tables": len(soup.find_all("table")), "video": video, "faq": faq, "questions": questions[:20],
            "schema": sorted({str(t) for t in types if t}), "text": main}


def cluster_keywords(items: list[dict[str, Any]], threshold: int = 4, method: str = "soft") -> list[list[dict[str, Any]]]:
    """items: {id, phrase, freq, urls:set}. Сначала частые: каждый запрос — в кластер, где общих URL ≥ threshold
    (soft — с главным запросом кластера, hard — со всеми запросами кластера), иначе — новый кластер."""
    order = sorted(items, key=lambda x: (-(x.get("freq") or 0), x["phrase"]))
    clusters: list[list[dict[str, Any]]] = []
    for it in order:
        best, best_score = None, -1
        for cl in clusters:
            if method == "hard":
                scores = [len(it["urls"] & m["urls"]) for m in cl]
                ok, score = min(scores) >= threshold, sum(scores) / len(scores)
            else:
                score = len(it["urls"] & cl[0]["urls"])
                ok = score >= threshold
            if ok and score > best_score:
                best, best_score = cl, score
        if best is None:
            clusters.append([it])
        else:
            best.append(it)
    return clusters


# ---------- доступ к данным ----------
def latest_snapshots(c: sqlite3.Connection, pid: int, region: int, engine: str = "yandex",
                     kinds: tuple[str, ...] = ("track", "pool")) -> dict[int, sqlite3.Row]:
    """keyword_id → последний готовый снимок (регион/поисковик)."""
    marks = ",".join("?" * len(kinds))
    rows = c.execute(f"""SELECT s.* FROM seo_snapshots s JOIN seo_keywords k ON k.id=s.keyword_id
        WHERE k.project_id=? AND k.kind IN ({marks}) AND s.region=? AND s.engine=? AND s.status='done'
        AND s.date=(SELECT MAX(s2.date) FROM seo_snapshots s2 WHERE s2.keyword_id=s.keyword_id AND s2.region=s.region
                    AND s2.engine=s.engine AND s2.status='done')""", (pid, *kinds, region, engine)).fetchall()
    return {r["keyword_id"]: r for r in rows}


def snapshot_items(c: sqlite3.Connection, sid: int, top: int = 10) -> list[dict[str, Any]]:
    return [dict(r) for r in c.execute("SELECT position, url, domain, title FROM seo_results WHERE snapshot_id=? AND position<=? "
                                       "ORDER BY position", (sid, top))]


def gap_report(c: sqlite3.Connection, pid: int, region: int, engine: str = "yandex", competitor: str = "",
               max_ours: int = 30) -> dict[str, Any]:
    doms = seo.project_domains(c, pid)
    ours, comps = doms[0], doms[1:]
    if competitor:
        comps = [d for d in comps if d == sp.norm_host(competitor)]
    kws = {k["id"]: k for k in c.execute("SELECT * FROM seo_keywords WHERE project_id=?", (pid,))}
    snaps = latest_snapshots(c, pid, region, engine)
    rows, dom_index = [], Counter()
    dom_pos: dict[str, list[int]] = {}
    for kid, s in snaps.items():
        items = [dict(r) for r in c.execute("SELECT position, url, domain FROM seo_results WHERE snapshot_id=? ORDER BY position", (s["id"],))]
        pos = sp.positions_for(items, doms)
        for it in items:
            if it["position"] <= 10:
                d = sp.norm_host(it["domain"])
                dom_index[d] += 1
                dom_pos.setdefault(d, []).append(it["position"])
        our = pos[ours][0]
        comp_top = {d: pos[d][0] for d in comps if pos[d][0] and pos[d][0] <= 10}
        if comp_top and (our is None or our > max_ours):
            k = kws[kid]
            rows.append({"id": kid, "phrase": k["phrase"], "kind": k["kind"], "cluster": k["cluster"], "freq_exact": k["freq_exact"],
                         "freq_broad": k["freq_broad"], "ours": our, "competitors": comp_top, "date": s["date"],
                         "n_comp": len(comp_top)})
    rows.sort(key=lambda r: (-(r["freq_exact"] or 0), -(r["freq_broad"] or 0), -r["n_comp"]))
    index = [{"domain": d, "queries": n, "avg_pos": round(sum(dom_pos[d]) / len(dom_pos[d]), 1),
              "competitor": d in doms[1:], "ours": d == ours} for d, n in dom_index.most_common(40)]
    return {"rows": rows, "domains": index, "checked": len(snaps), "region": region,
            "pool_without_serp": sum(1 for k in kws.values() if k["kind"] == "pool" and k["id"] not in snaps)}


def clusters_report(c: sqlite3.Connection, pid: int, region: int, engine: str = "yandex", threshold: int = 4,
                    method: str = "soft") -> dict[str, Any]:
    doms = seo.project_domains(c, pid)
    ours = doms[0]
    kws = {k["id"]: k for k in c.execute("SELECT * FROM seo_keywords WHERE project_id=?", (pid,))}
    snaps = latest_snapshots(c, pid, region, engine)
    items = []
    for kid, s in snaps.items():
        res = snapshot_items(c, s["id"], 10)
        if not res:
            continue
        k = kws[kid]
        our = sp.positions_for(res, [ours])[ours]
        items.append({"id": kid, "phrase": k["phrase"], "freq": k["freq_exact"] or 0, "freq_broad": k["freq_broad"],
                      "urls": {sp.url_key(r["url"]) for r in res}, "kind": k["kind"], "cluster": k["cluster"],
                      "target_url": k["target_url"], "our_pos": our[0], "our_url": our[1]})
    out = []
    for i, cl in enumerate(cluster_keywords(items, threshold, method), 1):
        main = cl[0]
        our_urls = Counter(sp.url_key(m["our_url"]) for m in cl if m["our_url"])
        targets = Counter(m["target_url"].strip() for m in cl if m["target_url"].strip())
        rec = (next((m["our_url"] for m in cl if m["our_url"] and sp.url_key(m["our_url"]) == our_urls.most_common(1)[0][0]), "")
               if our_urls else (targets.most_common(1)[0][0] if targets else ""))
        conflicts = []
        if len(targets) > 1:
            conflicts.append("разные целевые URL: " + ", ".join(targets))
        if len(our_urls) > 1:
            conflicts.append("в выдаче разные наши страницы: " + ", ".join(our_urls))
        codes = sorted({m["cluster"] for m in cl if m["cluster"]})
        out.append({"n": i, "main": main["phrase"], "size": len(cl), "freq_exact": sum(m["freq"] for m in cl),
                    "recommended_url": rec, "conflicts": conflicts, "codes": codes, "mixed_codes": len(codes) > 1,
                    "members": [{k: m[k] for k in ("id", "phrase", "freq", "freq_broad", "kind", "cluster", "target_url", "our_pos", "our_url")}
                                for m in cl]})
    out.sort(key=lambda x: (-x["freq_exact"], -x["size"]))
    no_serp = [{"id": k["id"], "phrase": k["phrase"], "kind": k["kind"]} for kid, k in kws.items() if kid not in snaps]
    return {"clusters": out, "threshold": threshold, "method": method, "region": region, "without_serp": no_serp[:300]}


def aggregate_top(pages: list[dict[str, Any]], key_phrase: str, target_words: int | None) -> dict[str, Any]:
    ok = [p for p in pages if p.get("ok")]
    vol = [p["stats"]["words"] for p in ok if p["stats"]["words"]]
    med = int(statistics.median(vol)) if vol else 0
    target = int(target_words or (round(med / 100) * 100 if med else 1000)) or 1000
    key_lem = {lemma(w)[0] for w in tokens(key_phrase) if not lemma(w)[1]}
    df, tf1000 = Counter(), Counter()
    for p in ok:
        n = max(p["stats"]["words"], 1)
        for l, cnt in p["stats"]["lemmas"].items():
            df[l] += 1
            tf1000[l] += 1000 * cnt / n
    need = max(2, math.ceil(0.4 * len(ok))) if ok else 99
    lsi = []
    for l, d in df.most_common():
        if d < need or l in key_lem:
            continue
        avg = tf1000[l] / d
        lsi.append({"lemma": l, "pages": d, "share": round(d / len(ok), 2), "per_1000": round(avg, 2),
                    "recommended": max(1, round(avg * target / 1000))})
    lsi.sort(key=lambda x: (-x["share"], -x["per_1000"]))
    h2_all = Counter()
    for p in ok:
        h2_all.update({h.lower() for h in p["page"]["h2"]})
    schema = Counter(t for p in ok for t in set(p["page"]["schema"]))
    med_f = lambda xs: round(statistics.median(xs), 3) if xs else 0  # noqa: E731
    dens = [p["stats"]["key_density"] for p in ok]
    return {
        "key_phrase": key_phrase, "pages_ok": len(ok), "pages_total": len(pages), "target_words": target,
        "volume": {"median": med, "min": min(vol) if vol else 0, "max": max(vol) if vol else 0},
        "h2_median": med_f([len(p["page"]["h2"]) for p in ok]), "h3_median": med_f([len(p["page"]["h3"]) for p in ok]),
        "share": {"faq": round(sum(p["page"]["faq"] for p in ok) / len(ok), 2) if ok else 0,
                  "tables": round(sum(1 for p in ok if p["page"]["tables"]) / len(ok), 2) if ok else 0,
                  "video": round(sum(p["page"]["video"] for p in ok) / len(ok), 2) if ok else 0},
        "schema": schema.most_common(10),
        "h1": [p["page"]["h1"][0] for p in ok if p["page"]["h1"]][:10],
        "titles": [p["page"]["title"] for p in ok if p["page"]["title"]][:10],
        "h2_common": [h for h, n in sorted(h2_all.items(), key=lambda x: (-x[1], x[0])) if n >= 2][:20],
        "questions": list(dict.fromkeys(q for p in ok for q in p["page"]["questions"]))[:20],
        "key_density_median": med_f(dens),
        "key_recommended": max(1, round(med_f(dens) * target)) if dens else None,
        "nausea_classic_median": med_f([p["stats"]["nausea_classic"] for p in ok]),
        "nausea_academic_median": med_f([p["stats"]["nausea_academic"] for p in ok]),
        "lsi": lsi[:80],
    }


# ---------- краулер ----------
_robots: dict[str, tuple[float, urllib.robotparser.RobotFileParser | None]] = {}


async def allowed(cl: httpx.AsyncClient, url: str) -> bool:
    u = urlsplit(url)
    base = f"{u.scheme}://{u.netloc}"
    cached = _robots.get(base)
    if not cached or time.time() - cached[0] > 3600:
        rp = urllib.robotparser.RobotFileParser()
        try:
            r = await cl.get(base + "/robots.txt", timeout=10)
            rp.parse(r.text.splitlines() if r.status_code == 200 else [])
        except httpx.HTTPError:
            rp = None      # robots.txt недоступен — считаем, что запретов нет
        _robots[base] = cached = (time.time(), rp)
    rp = cached[1]
    return True if rp is None else rp.can_fetch(CRAWL_UA, url)


async def fetch_page(cl: httpx.AsyncClient, url: str) -> tuple[str | None, str]:
    if not await allowed(cl, url):
        return None, "запрещено robots.txt"
    try:
        r = await cl.get(url, timeout=25, follow_redirects=True)
    except httpx.HTTPError as exc:
        return None, f"не скачалась: {type(exc).__name__}"
    if r.status_code != 200:
        return None, f"HTTP {r.status_code}"
    if "html" not in r.headers.get("content-type", "html"):
        return None, "не HTML"
    return r.text[:CRAWL_MAX_BYTES], ""


async def analyze_urls(urls: list[str], key_phrase: str) -> list[dict[str, Any]]:
    out = []
    async with httpx.AsyncClient(headers={"User-Agent": CRAWL_UA, "Accept-Language": "ru"}) as cl:
        for i, url in enumerate(urls, 1):
            html, err = await fetch_page(cl, url)
            if html is None:
                out.append({"position": i, "url": url, "ok": False, "error": err})
                continue
            page = await asyncio.to_thread(parse_page, html, url)
            stats = await asyncio.to_thread(text_stats, page.pop("text"), key_phrase)
            out.append({"position": i, "url": url, "ok": True, "page": page, "stats": stats})
            await asyncio.sleep(0.5)
    return out


# ---------- задачи ----------
def _task(c: sqlite3.Connection, pid: int, kind: str, note: str) -> int:
    t = c.execute("INSERT INTO seo_tasks(project_id,kind,date,started_at,note) VALUES(?,?,?,?,?)",
                  (pid, kind, seo.today(), time.time(), note)).lastrowid
    c.commit()
    return t


def _finish(c: sqlite3.Connection, task: int, requests: int, cost: float, errors: int, note: str) -> None:
    c.execute("UPDATE seo_tasks SET finished_at=?, requests=?, cost=?, errors=?, note=? WHERE id=?",
              (time.time(), requests, round(cost, 2), errors, note[:1000], task))
    c.commit()


async def run_frequencies(path: Path, pid: int, keyword_ids: list[int], regions: list[int] | None = None) -> dict[str, Any]:
    with closing(seo.connect(path)) as c:
        st = seo.get_settings(c, pid, reveal=True)
        kws = [dict(k) for k in c.execute(f"SELECT id, phrase FROM seo_keywords WHERE project_id=? AND id IN "
                                           f"({','.join('?' * len(keyword_ids))})", (pid, *keyword_ids))] if keyword_ids else []
        task = _task(c, pid, "freq", f"частоты Wordstat: {len(kws)} ключей")
    unit = float(st.get("price_wordstat") or 20) / 1000
    done = errors = 0
    cost = 0.0
    note = ""
    try:
        ws = YandexWordstat(st["yc_folder_id"], st["yc_api_key"])
    except sp.SerpError as exc:
        with closing(seo.connect(path)) as c:
            _finish(c, task, 0, 0, 1, str(exc))
        return {"ok": False, "error": str(exc)}
    for k in kws:
        with closing(seo.connect(path)) as c:
            left = seo.budget_left(c, pid)
        if left is not None and left < 3 * unit:
            note = "Бюджет исчерпан — частоты сняты не у всех ключей"
            break
        try:
            b, ph, ex = await ws.frequencies(k["phrase"], regions)
        except (sp.SerpError, httpx.HTTPError) as exc:
            errors += 1
            note = str(exc)[:200]
            if errors >= 5 and not done:
                break
            continue
        cost += 3 * unit
        done += 1
        with closing(seo.connect(path)) as c:
            seo.log_api_call(c, pid, "wordstat", 3 * unit, 3, k["phrase"])
            c.execute("UPDATE seo_keywords SET freq_broad=?, freq_phrase=?, freq_exact=? WHERE id=?", (b, ph, ex, k["id"]))
            c.execute("INSERT OR REPLACE INTO seo_frequency(keyword_id,date,region,broad,phrase,exact,source) VALUES(?,?,?,?,?,?,?)",
                      (k["id"], seo.today(), int((regions or [225])[0]), b, ph, ex, "wordstat"))
            c.commit()
    with closing(seo.connect(path)) as c:
        _finish(c, task, done * 3, cost, errors, note or f"частоты сняты у {done} ключей")
    return {"ok": True, "done": done, "errors": errors, "cost": round(cost, 2), "note": note}


async def run_expand(path: Path, pid: int, seeds: list[str], use_suggest: bool = True, use_wordstat: bool = True,
                     tails: bool = True, with_freqs: bool = False, region: int = 213) -> dict[str, Any]:
    """Подбор: подсказки (с хвостами) + Wordstat GetTop (популярные и похожие) → пул проекта."""
    seeds = [seo.norm_phrase(s) for s in seeds if seo.norm_phrase(s)][:50]
    with closing(seo.connect(path)) as c:
        st = seo.get_settings(c, pid, reveal=True)
        minus = seo.minus_words(c, pid)
        known = {r["phrase"] for r in c.execute("SELECT phrase FROM seo_keywords WHERE project_id=?", (pid,))}
        task = _task(c, pid, "expand", f"подбор по {len(seeds)} фразам")
    found: dict[str, dict[str, Any]] = {}
    unit = float(st.get("price_wordstat") or 20) / 1000
    cost, calls, notes = 0.0, 0, []

    def add(ph: str, source: str, broad: int | None = None) -> None:
        ph = seo.norm_phrase(ph)
        if not ph or ph in known or seo.is_minus(ph, minus) or len(ph.split()) > 7 or len(ph) > 120:
            return
        cur = found.setdefault(ph, {"phrase": ph, "source": source, "freq_broad": broad})
        if broad is not None:
            cur["freq_broad"] = broad
        if source not in cur["source"]:
            cur["source"] += "+" + source

    if use_suggest:
        async with httpx.AsyncClient(timeout=20) as cl:
            for s in seeds:
                for t in (TAILS if tails else [""]):
                    part = (s + " " + t).rstrip() + (" " if not t else "")
                    for ph in await suggest(part, region, cl):
                        add(ph, "подсказки")
                    await asyncio.sleep(SUGGEST_PAUSE)
    if use_wordstat:
        try:
            ws = YandexWordstat(st["yc_folder_id"], st["yc_api_key"])
            for s in seeds:
                with closing(seo.connect(path)) as c:
                    left = seo.budget_left(c, pid)
                if left is not None and left < unit:
                    notes.append("Бюджет исчерпан — Wordstat остановлен")
                    break
                j = await ws.top(s, [region], 100)
                calls += 1
                cost += unit
                with closing(seo.connect(path)) as c:
                    seo.log_api_call(c, pid, "wordstat", unit, 1, "подбор: " + s)
                    c.commit()
                for x in j.get("results") or []:
                    add(x.get("phrase", ""), "wordstat", int(x["count"]) if str(x.get("count", "")).isdigit() else None)
                seed_lem = content_lemmas(s)
                need = 2 if len(seed_lem) >= 2 else 1
                for x in j.get("associations") or []:
                    # «похожие» Wordstat бывают мусорными (шины, казино) — оставляем только с ≥2 общими значимыми леммами
                    if len(content_lemmas(x.get("phrase", "")) & seed_lem) >= need:
                        add(x.get("phrase", ""), "wordstat-похожие", int(x["count"]) if str(x.get("count", "")).isdigit() else None)
                await asyncio.sleep(WORDSTAT_PAUSE)
        except (sp.SerpError, httpx.HTTPError) as exc:
            notes.append("Wordstat: " + str(exc)[:200])
    with closing(seo.connect(path)) as c:
        n = seo.apply_import(c, pid, {"keywords": list(found.values())}, kind="pool")
        c.commit()
        ids = [r["id"] for r in c.execute(f"SELECT id FROM seo_keywords WHERE project_id=? AND phrase IN ({','.join('?' * len(found))})",
                                          (pid, *found)).fetchall()] if found else []
        _finish(c, task, calls, cost, 0, "; ".join(notes) or f"в пул добавлено {n['keywords']} запросов")
    res = {"ok": True, "added": n["keywords"], "found": len(found), "cost": round(cost, 2), "notes": notes}
    if with_freqs and ids:
        res["freqs"] = await run_frequencies(path, pid, ids, [225])
    return res


async def run_top_analysis(path: Path, analysis_id: int) -> None:
    with closing(seo.connect(path)) as c:
        a = c.execute("SELECT * FROM seo_top_analysis WHERE id=?", (analysis_id,)).fetchone()
        pid = a["project_id"]
        p = c.execute("SELECT * FROM seo_projects WHERE id=?", (pid,)).fetchone()
        region = seo.regions_of(p)[0]
        if a["keyword_id"]:
            kws = c.execute("SELECT * FROM seo_keywords WHERE id=? AND project_id=?", (a["keyword_id"], pid)).fetchall()
        else:
            kws = c.execute("SELECT * FROM seo_keywords WHERE project_id=? AND cluster=? ORDER BY COALESCE(freq_exact,0) DESC, "
                            "COALESCE(freq_broad,0) DESC", (pid, a["cluster"])).fetchall()
        snaps = latest_snapshots(c, pid, region)
        main = next((k for k in kws if k["id"] in snaps), None)
        cl = c.execute("SELECT * FROM seo_clusters WHERE project_id=? AND code=?", (pid, a["cluster"])).fetchone()
        if main is None:
            c.execute("UPDATE seo_top_analysis SET status='error', error=?, done_at=? WHERE id=?",
                      ("Нет снимка выдачи ни по одному ключу кластера — сначала снимите позиции", time.time(), analysis_id))
            c.commit()
            return
        items = snapshot_items(c, snaps[main["id"]]["id"], 10)
        our_target = (cl["url"] if cl and cl["url"] else main["target_url"]) or ""
    leaders = [it["url"] for it in items if not sp.domain_match(it["domain"], p["domain"])]
    try:
        pages = await analyze_urls(leaders, main["phrase"])
        agg = aggregate_top(pages, main["phrase"], a["target_words"])
        ours = None
        our_url = ""
        if our_target:
            path_part = re.sub(r"\s*\(.*\)$", "", our_target.split()[0])
            our_url = path_part if path_part.startswith("http") else f"https://{p['domain']}{path_part if path_part.startswith('/') else '/' + path_part}"
            res = await analyze_urls([our_url], main["phrase"])
            if res and res[0]["ok"]:
                o = res[0]
                lem = o["stats"]["lemmas"]
                ours = {"url": our_url, "words": o["stats"]["words"], "h1": o["page"]["h1"], "h2": len(o["page"]["h2"]),
                        "faq": o["page"]["faq"], "tables": o["page"]["tables"], "video": o["page"]["video"],
                        "schema": o["page"]["schema"], "key_density": o["stats"]["key_density"], "key_occ": o["stats"]["key_occ"],
                        "missing_lsi": [x["lemma"] for x in agg["lsi"] if not lem.get(x["lemma"])][:40]}
            elif res:
                ours = {"url": our_url, "error": res[0].get("error")}
        result = {**agg, "keyword": main["phrase"], "keyword_id": main["id"], "cluster": a["cluster"], "region": region,
                  "serp_date": snaps[main["id"]]["date"], "ours": ours,
                  "pages": [{"position": x["position"], "url": x["url"], "ok": x["ok"], "error": x.get("error", ""),
                             **({"words": x["stats"]["words"], "title": x["page"]["title"], "h1": x["page"]["h1"][:1],
                                 "h2": len(x["page"]["h2"]), "h3": len(x["page"]["h3"]), "faq": x["page"]["faq"],
                                 "tables": x["page"]["tables"], "video": x["page"]["video"], "schema": x["page"]["schema"],
                                 "key_density": x["stats"]["key_density"], "key_exact": x["stats"]["key_exact"],
                                 "nausea_classic": x["stats"]["nausea_classic"], "nausea_academic": x["stats"]["nausea_academic"]}
                                if x["ok"] else {})} for x in pages]}
        with closing(seo.connect(path)) as c:
            c.execute("UPDATE seo_top_analysis SET status='done', result=?, target_words=?, done_at=? WHERE id=?",
                      (json.dumps(result, ensure_ascii=False), agg["target_words"], time.time(), analysis_id))
            c.commit()
    except Exception as exc:  # noqa: BLE001
        with closing(seo.connect(path)) as c:
            c.execute("UPDATE seo_top_analysis SET status='error', error=?, done_at=? WHERE id=?",
                      (f"{type(exc).__name__}: {exc}"[:500], time.time(), analysis_id))
            c.commit()


# ---------- экспорт ТЗ ----------
def tz_rows(r: dict[str, Any]) -> dict[str, list[list[Any]]]:
    summary = [["Параметр", "Значение"],
               ["Кластер", r.get("cluster", "")], ["Главный запрос", r["key_phrase"]], ["Регион выдачи", r.get("region")],
               ["Дата выдачи", r.get("serp_date")], ["Проанализировано страниц ТОП", f"{r['pages_ok']} из {r['pages_total']}"],
               ["Рекомендуемый объём, слов", r["target_words"]],
               ["Объём у лидеров (медиана / мин / макс)", f"{r['volume']['median']} / {r['volume']['min']} / {r['volume']['max']}"],
               ["Вхождений главного ключа (по плотности лидеров)", r.get("key_recommended")],
               ["Плотность ключа у лидеров (медиана)", f"{100 * (r.get('key_density_median') or 0):.2f} %"],
               ["H2 / H3 у лидеров (медиана)", f"{r['h2_median']} / {r['h3_median']}"],
               ["FAQ / таблицы / видео у лидеров", f"{int(100 * r['share']['faq'])} % / {int(100 * r['share']['tables'])} % / {int(100 * r['share']['video'])} %"],
               ["Микроразметка у лидеров", ", ".join(f"{t} ({n})" for t, n in r["schema"]) or "—"],
               ["Тошнота классическая / академическая (медиана)", f"{r['nausea_classic_median']} / {r['nausea_academic_median']} %"]]
    if r.get("ours") and not r["ours"].get("error"):
        o = r["ours"]
        summary += [["Наша страница", o["url"]], ["Наш объём, слов", o["words"]], ["Наша плотность ключа", f"{100 * o['key_density']:.2f} %"],
                    ["Не хватает LSI-слов", ", ".join(o["missing_lsi"])]]
    struct = [["Что", "Текст"]] + [["H1 у лидеров", h] for h in r["h1"]] + [["H2 у лидеров (повторяются)", h] for h in r["h2_common"]] + \
             [["Вопросы для FAQ", q] for q in r["questions"]]
    lsi = [["Слово (лемма)", "Страниц ТОП", "Доля", "На 1000 слов", "Вписать раз"]] + \
          [[x["lemma"], x["pages"], x["share"], x["per_1000"], x["recommended"]] for x in r["lsi"]]
    pages = [["Позиция", "URL", "Слов", "H2", "H3", "FAQ", "Таблиц", "Видео", "Плотность ключа", "Тошнота клас.", "Тошнота акад., %", "Ошибка"]] + \
            [[p["position"], p["url"], p.get("words"), p.get("h2"), p.get("h3"), "да" if p.get("faq") else "", p.get("tables"),
              "да" if p.get("video") else "", p.get("key_density"), p.get("nausea_classic"), p.get("nausea_academic"), p.get("error", "")]
             for p in r["pages"]]
    return {"ТЗ": summary, "Структура": struct, "LSI": lsi, "Страницы ТОП": pages}


def tz_xlsx(r: dict[str, Any]) -> bytes:
    import openpyxl
    from openpyxl.styles import Font
    wb = openpyxl.Workbook()
    wb.remove(wb.active)
    for name, rows in tz_rows(r).items():
        ws = wb.create_sheet(name)
        for row in rows:
            ws.append(row)
        for cell in ws[1]:
            cell.font = Font(bold=True)
        for col in ws.columns:
            w = max((len(str(c.value)) for c in col if c.value is not None), default=8)
            ws.column_dimensions[col[0].column_letter].width = min(max(10, w + 2), 80)
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def tz_docx(r: dict[str, Any]) -> bytes:
    import docx
    d = docx.Document()
    d.add_heading(f"ТЗ для копирайтера: «{r['key_phrase']}»", 1)
    rows = tz_rows(r)
    t = d.add_table(rows=0, cols=2)
    t.style = "Table Grid"
    for k, v in rows["ТЗ"][1:]:
        cells = t.add_row().cells
        cells[0].text, cells[1].text = str(k), str(v if v is not None else "—")
    d.add_heading("Структура", 2)
    if r["h2_common"]:
        d.add_paragraph("Блоки (H2), которые повторяются у лидеров:")
        for h in r["h2_common"]:
            d.add_paragraph(h, style="List Bullet")
    if r["questions"]:
        d.add_paragraph("Вопросы для FAQ:")
        for q in r["questions"]:
            d.add_paragraph(q, style="List Bullet")
    d.add_heading("LSI-слова (вписать в текст)", 2)
    t2 = d.add_table(rows=1, cols=3)
    t2.style = "Table Grid"
    t2.rows[0].cells[0].text, t2.rows[0].cells[1].text, t2.rows[0].cells[2].text = "Слово", "Вписать раз", "Доля страниц ТОП"
    for x in r["lsi"][:60]:
        cells = t2.add_row().cells
        cells[0].text, cells[1].text, cells[2].text = x["lemma"], str(x["recommended"]), f"{int(100 * x['share'])} %"
    d.add_paragraph("Слова даны в начальной форме — используйте в любой форме. Источник: страницы ТОП-10 Яндекса на дату снимка.")
    buf = io.BytesIO()
    d.save(buf)
    return buf.getvalue()


# ---------- API ----------
class ExpandIn(BaseModel):
    seeds: list[str] = Field(default_factory=list, max_length=50)
    keyword_ids: list[int] = Field(default_factory=list, max_length=50)
    use_suggest: bool = True
    use_wordstat: bool = True
    tails: bool = True
    with_freqs: bool = False


class IdsIn(BaseModel):
    keyword_ids: list[int] = Field(default_factory=list, max_length=5000)
    scope: str = Field(default="ids", pattern="^(ids|track|pool|track_empty)$")


class GapRunIn(BaseModel):
    mode: str = Field(default="sync", pattern="^(sync|deferred)$")


class ClusterApplyIn(BaseModel):
    threshold: int = Field(default=4, ge=1, le=10)
    method: str = Field(default="soft", pattern="^(soft|hard)$")
    region: int = 213
    mode: str = Field(default="empty", pattern="^(empty|all)$")
    min_size: int = Field(default=2, ge=1, le=50)


class TopIn(BaseModel):
    cluster: str = Field(default="", max_length=40)
    keyword_id: int | None = None
    target_words: int | None = Field(default=None, ge=100, le=20000)


def register(router: APIRouter, path: Path, principal_dep: Callable, user: Callable, editor: Callable, proj: Callable) -> None:
    def need_user(principal: dict = Depends(principal_dep)) -> dict:
        user(principal)
        return principal

    def need_editor(principal: dict = Depends(principal_dep)) -> dict:
        editor(principal)
        return principal

    def bg(pid: int, coro_factory: Callable[[], Any]) -> dict[str, Any]:
        lock = _sem_locks.setdefault(pid, asyncio.Lock())
        if lock.locked():
            raise HTTPException(status_code=409, detail="По проекту уже идёт подбор или съём частот — дождитесь окончания (см. «Журнал»)")

        async def job() -> None:
            async with lock:
                try:
                    await coro_factory()
                except Exception as exc:  # noqa: BLE001
                    print(f"[seo] этап 2, проект {pid}: {type(exc).__name__}: {exc}", flush=True)
        asyncio.get_event_loop().create_task(job())
        return {"started": True}

    @router.get("/projects/{pid}/pool")
    def get_pool(pid: int, region: int = 0, principal: dict = Depends(need_user)):
        with closing(seo.connect(path)) as c:
            p = proj(c, pid)
            region = region or seo.regions_of(p)[0]
            snaps = latest_snapshots(c, pid, region, kinds=("pool",))
            doms = seo.project_domains(c, pid)
            rows = []
            for k in c.execute("SELECT * FROM seo_keywords WHERE project_id=? AND kind='pool' "
                               "ORDER BY COALESCE(freq_exact,-1) DESC, COALESCE(freq_broad,0) DESC, phrase", (pid,)):
                d = {x: k[x] for x in ("id", "phrase", "source", "freq_broad", "freq_phrase", "freq_exact", "cluster")}
                s = snaps.get(k["id"])
                if s:
                    pos = sp.positions_for(snapshot_items(c, s["id"], 100), doms)
                    d["ours"] = pos[doms[0]][0]
                    d["comp_top10"] = sum(1 for dm in doms[1:] if pos[dm][0] and pos[dm][0] <= 10)
                    d["serp_date"] = s["date"]
                rows.append(d)
            return {"rows": rows, "region": region}

    @router.post("/projects/{pid}/expand")
    async def expand(pid: int, body: ExpandIn, principal: dict = Depends(need_editor)):
        with closing(seo.connect(path)) as c:
            p = proj(c, pid)
            seeds = list(body.seeds)
            if body.keyword_ids:
                seeds += [r["phrase"] for r in c.execute(f"SELECT phrase FROM seo_keywords WHERE project_id=? AND id IN "
                                                          f"({','.join('?' * len(body.keyword_ids))})", (pid, *body.keyword_ids))]
            region = seo.regions_of(p)[0]
        if not [s for s in seeds if s.strip()]:
            raise HTTPException(status_code=422, detail="Укажите фразы или выберите ключи для подбора")
        return bg(pid, lambda: run_expand(path, pid, seeds, body.use_suggest, body.use_wordstat, body.tails, body.with_freqs, region))

    @router.post("/projects/{pid}/frequencies")
    async def frequencies(pid: int, body: IdsIn, principal: dict = Depends(need_editor)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
            if body.scope == "ids":
                ids = body.keyword_ids
            elif body.scope == "track_empty":
                ids = [r[0] for r in c.execute("SELECT id FROM seo_keywords WHERE project_id=? AND kind='track' AND freq_exact IS NULL", (pid,))]
            else:
                ids = [r[0] for r in c.execute("SELECT id FROM seo_keywords WHERE project_id=? AND kind=?", (pid, body.scope))]
        if not ids:
            raise HTTPException(status_code=422, detail="Нет ключей для съёма частот")
        return {**bg(pid, lambda: run_frequencies(path, pid, ids, [225])), "keywords": len(ids)}

    @router.post("/projects/{pid}/pool/promote")
    def promote(pid: int, body: IdsIn, principal: dict = Depends(need_editor)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
            n = c.execute(f"UPDATE seo_keywords SET kind='track' WHERE project_id=? AND kind='pool' AND id IN "
                          f"({','.join('?' * len(body.keyword_ids)) or 'NULL'})", (pid, *body.keyword_ids)).rowcount
            c.commit()
        return {"promoted": n}

    @router.post("/projects/{pid}/pool/delete")
    def pool_delete(pid: int, body: IdsIn, principal: dict = Depends(need_editor)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
            n = c.execute(f"DELETE FROM seo_keywords WHERE project_id=? AND kind='pool' AND id IN "
                          f"({','.join('?' * len(body.keyword_ids)) or 'NULL'})", (pid, *body.keyword_ids)).rowcount
            c.commit()
        return {"deleted": n}

    @router.post("/projects/{pid}/gap/run")
    async def gap_run(pid: int, body: GapRunIn, principal: dict = Depends(need_editor)):
        with closing(seo.connect(path)) as c:
            p = proj(c, pid)
            n = c.execute("SELECT COUNT(*) FROM seo_keywords WHERE project_id=? AND kind='pool' AND active=1", (pid,)).fetchone()[0]
            region = seo.regions_of(p)[0]
        if not n:
            raise HTTPException(status_code=422, detail="Пул пуст — сначала подберите запросы")
        return {**bg(pid, lambda: seo.collect(path, pid, body.mode, "gap", None, None, "pool", [region])), "keywords": n, "region": region}

    @router.get("/projects/{pid}/gap")
    def gap(pid: int, region: int = 0, competitor: str = "", max_ours: int = 30, principal: dict = Depends(need_user)):
        with closing(seo.connect(path)) as c:
            p = proj(c, pid)
            return gap_report(c, pid, region or seo.regions_of(p)[0], "yandex", competitor, max(10, min(max_ours, 100)))

    @router.get("/projects/{pid}/serp-clusters")
    def serp_clusters(pid: int, region: int = 0, threshold: int = 0, method: str = "", principal: dict = Depends(need_user)):
        with closing(seo.connect(path)) as c:
            p = proj(c, pid)
            st = seo.get_settings(c, pid)
            return clusters_report(c, pid, region or seo.regions_of(p)[0], "yandex", threshold or int(st["cluster_threshold"]),
                                   method if method in ("soft", "hard") else st["cluster_method"])

    @router.post("/projects/{pid}/serp-clusters/apply")
    def serp_clusters_apply(pid: int, body: ClusterApplyIn, principal: dict = Depends(need_editor)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
            rep = clusters_report(c, pid, body.region, "yandex", body.threshold, body.method)
            used = {r["code"] for r in c.execute("SELECT code FROM seo_clusters WHERE project_id=?", (pid,))}
            n_cl = n_kw = 0
            i = 0
            for cl in rep["clusters"]:
                if cl["size"] < body.min_size:
                    continue
                i += 1
                code = f"S{i:02d}"
                while code in used:
                    i += 1
                    code = f"S{i:02d}"
                used.add(code)
                c.execute("INSERT INTO seo_clusters(project_id,code,name,url,priority) VALUES(?,?,?,?,?) ON CONFLICT(project_id,code) "
                          "DO UPDATE SET name=excluded.name, url=excluded.url", (pid, code, cl["main"], cl["recommended_url"], "P2"))
                n_cl += 1
                for m in cl["members"]:
                    if body.mode == "all" or not m["cluster"]:
                        c.execute("UPDATE seo_keywords SET cluster=? WHERE id=?", (code, m["id"]))
                        n_kw += 1
            c.commit()
        return {"clusters": n_cl, "keywords": n_kw}

    @router.post("/projects/{pid}/top-analysis")
    async def top_start(pid: int, body: TopIn, principal: dict = Depends(need_editor)):
        if not body.cluster and not body.keyword_id:
            raise HTTPException(status_code=422, detail="Выберите кластер или ключ")
        with closing(seo.connect(path)) as c:
            proj(c, pid)
            if c.execute("SELECT 1 FROM seo_top_analysis WHERE project_id=? AND status='running' AND created_at>?",
                         (pid, time.time() - 900)).fetchone():
                raise HTTPException(status_code=409, detail="Анализ ТОП по проекту уже идёт")
            aid = c.execute("INSERT INTO seo_top_analysis(project_id,cluster,keyword_id,target_words,created_at) VALUES(?,?,?,?,?)",
                            (pid, body.cluster, body.keyword_id, body.target_words, time.time())).lastrowid
            c.commit()
        asyncio.get_event_loop().create_task(run_top_analysis(path, aid))
        return {"id": aid}

    @router.get("/projects/{pid}/top-analysis")
    def top_list(pid: int, principal: dict = Depends(need_user)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
            rows = []
            for r in c.execute("SELECT id, cluster, keyword_id, status, error, target_words, created_at, done_at, result FROM seo_top_analysis "
                               "WHERE project_id=? ORDER BY id DESC LIMIT 50", (pid,)):
                d = {k: r[k] for k in r.keys() if k != "result"}
                res = json.loads(r["result"] or "{}")
                d["keyword"] = res.get("keyword", "")
                rows.append(d)
            return {"items": rows}

    @router.get("/projects/{pid}/top-analysis/{aid}")
    def top_get(pid: int, aid: int, principal: dict = Depends(need_user)):
        with closing(seo.connect(path)) as c:
            r = c.execute("SELECT * FROM seo_top_analysis WHERE id=? AND project_id=?", (aid, pid)).fetchone()
            if not r:
                raise HTTPException(status_code=404, detail="Анализ не найден")
            return {**{k: r[k] for k in r.keys() if k != "result"}, "result": json.loads(r["result"] or "{}")}

    @router.get("/projects/{pid}/top-analysis/{aid}/export")
    def top_export(pid: int, aid: int, fmt: str = "xlsx", principal: dict = Depends(need_user)):
        with closing(seo.connect(path)) as c:
            r = c.execute("SELECT * FROM seo_top_analysis WHERE id=? AND project_id=? AND status='done'", (aid, pid)).fetchone()
            if not r:
                raise HTTPException(status_code=404, detail="Готовый анализ не найден")
        res = json.loads(r["result"])
        name = re.sub(r"[^\w\-]+", "-", res.get("keyword", "tz"))[:60]
        if fmt == "docx":
            return Response(tz_docx(res), media_type="application/vnd.openxmlformats-officedocument.wordprocessingml.document",
                            headers=seo.disposition(f"tz-{name}.docx"))
        return Response(tz_xlsx(res), media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                        headers=seo.disposition(f"tz-{name}.xlsx"))
