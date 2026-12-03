"""SEO, этап 5 (2026-12-02): аналитика по уже собранным выдачам + сезонность, прогноз, задачи, ответы ИИ.

Бесплатно (из сохранённых снимков выдачи):
* распределение позиций ТОП-1/3/5/10/30/50/100, средняя и медианная позиция, видимость по кластерам и тегам;
* сравнение двух дат «было / стало», вход и выход из ТОП-10;
* «целевая ≠ релевантная»: целевой URL ключа (или URL кластера) против страницы, которая реально ранжируется;
* волатильность выдачи по дням (сколько URL сменилось в ТОП-10 + сдвиги) — дни апдейтов Яндекса;
* свойства запроса: сложность KD 0–100 по силе ТОП-10, коммерческость, геозависимость (выдача регионов 1 и 2);
* подбор конкурентов по пересечению выдачи (автоматически — опция auto_competitors, раз в неделю);
* прогноз трафика по кластерам (частота × CTR позиции: сейчас и при выходе в ТОП-3) и задачи команды.
Платно (бюджет проекта, журнал расходов):
* сезонность — Wordstat GetDynamics, 20 ₽ / 1000, помесячно за 24 месяца;
* ответы ИИ — генеративный поиск Search API (v2/gen/search), 5 080 ₽ / 1000: упоминается ли бренд, есть ли
  наш сайт в источниках, какие конкуренты в источниках.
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

import httpx
from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field

from . import seo
from . import seo_providers as sp
from . import seo_semantics as sem

WORDSTAT_DYN_URL = "https://searchapi.api.cloud.yandex.net/v2/wordstat/dynamics"
GEN_SEARCH_URL = "https://searchapi.api.cloud.yandex.net/v2/gen/search"
SEASON_MONTHS = 24
# крупные порталы и агрегаторы: их место в ТОП-10 делает запрос сложнее, в конкуренты их не предлагаем
PORTALS = {"yandex.ru", "ya.ru", "dzen.ru", "wikipedia.org", "youtube.com", "vk.com", "habr.com", "vc.ru", "avito.ru",
           "ozon.ru", "wildberries.ru", "market.yandex.ru", "pikabu.ru", "mail.ru", "otvet.mail.ru", "rutube.ru", "t.me",
           "telegram.org", "spark.ru", "tinkoff.ru", "tbank.ru", "sberbank.ru", "sber.ru", "rbc.ru", "kp.ru", "hh.ru",
           "2gis.ru", "google.com", "apple.com", "github.com", "reddit.com", "pinterest.com", "instagram.com",
           "facebook.com", "ok.ru", "tproger.ru", "tilda.cc", "tilda.ru", "wordpress.org", "gosuslugi.ru", "consultant.ru",
           "garant.ru", "journal.tinkoff.ru", "t-j.ru", "skillbox.ru", "netology.ru", "practicum.yandex.ru", "irecommend.ru",
           "otzovik.com", "zoon.ru", "yell.ru", "banki.ru", "sravni.ru", "drom.ru", "auto.ru", "cian.ru", "dns-shop.ru"}
INFO_HOSTS = {"wikipedia.org", "habr.com", "vc.ru", "dzen.ru", "youtube.com", "rutube.ru", "pikabu.ru", "otvet.mail.ru",
              "journal.tinkoff.ru", "t-j.ru", "spark.ru", "tproger.ru", "skillbox.ru", "netology.ru", "rbc.ru", "kp.ru"}
COMMERCE_RE = re.compile(r"(цен[аыу]|купить|заказ|тариф|стоимост|прайс|магазин|доставк|скидк|руб\b|₽|подключ|бесплатн|"
                         r"попробова|демо|регистрац|/pricing|/price|/tarif|/tariff|/shop|/buy|/order|/cart|/product)", re.I)
INFO_RE = re.compile(r"(что так|как |зачем|почему|статья|блог|/blog|/article|/wiki|обзор|инструкци|руководств|"
                     r"своими руками|пример|идеи|способ|советы|гайд|/news|/journal)", re.I)
TASK_STATUSES = ("todo", "doing", "done")

INSIGHTS_SCHEMA = """
CREATE TABLE IF NOT EXISTS seo_season (keyword_id INTEGER NOT NULL REFERENCES seo_keywords(id) ON DELETE CASCADE,
    month TEXT NOT NULL, region INTEGER NOT NULL, count INTEGER, share REAL, PRIMARY KEY(keyword_id, month, region));
CREATE TABLE IF NOT EXISTS seo_team_tasks (id INTEGER PRIMARY KEY AUTOINCREMENT,
    project_id INTEGER NOT NULL REFERENCES seo_projects(id) ON DELETE CASCADE, cluster TEXT NOT NULL DEFAULT '',
    title TEXT NOT NULL, assignee TEXT NOT NULL DEFAULT '', status TEXT NOT NULL DEFAULT 'todo', due TEXT NOT NULL DEFAULT '',
    note TEXT NOT NULL DEFAULT '', source TEXT NOT NULL DEFAULT '', created_at REAL NOT NULL, updated_at REAL NOT NULL);
CREATE TABLE IF NOT EXISTS seo_domain_age (domain TEXT PRIMARY KEY, age_years REAL, checked_at REAL NOT NULL);
CREATE TABLE IF NOT EXISTS seo_ai_checks (id INTEGER PRIMARY KEY AUTOINCREMENT,
    project_id INTEGER NOT NULL REFERENCES seo_projects(id) ON DELETE CASCADE, date TEXT NOT NULL, prompt TEXT NOT NULL,
    answer TEXT NOT NULL DEFAULT '', sources TEXT NOT NULL DEFAULT '[]', brand_in_answer INTEGER, ours_in_sources INTEGER,
    competitors TEXT NOT NULL DEFAULT '[]', error TEXT NOT NULL DEFAULT '', cost REAL NOT NULL DEFAULT 0, created_at REAL NOT NULL);
"""


def init_insights(path: Path) -> None:
    with closing(seo.connect(path)) as c:
        c.executescript(INSIGHTS_SCHEMA)
        c.commit()


def _project(c: sqlite3.Connection, pid: int) -> sqlite3.Row:
    p = c.execute("SELECT * FROM seo_projects WHERE id=?", (pid,)).fetchone()
    if not p:
        raise HTTPException(status_code=404, detail="Проект не найден")
    return p


def is_portal(host: str) -> bool:
    h = sp.norm_host(host)
    return any(h == d or h.endswith("." + d) for d in PORTALS)


def full_dates(c: sqlite3.Connection, pid: int, engine: str, region: int, limit: int = 400) -> list[str]:
    """Даты, где снято ≥ 80 % отслеживаемых ключей (частичные и пробные съёмы несравнимы) — по возрастанию."""
    cover = c.execute(
        "SELECT sp.date, COUNT(DISTINCT sp.keyword_id) n FROM seo_positions sp JOIN seo_keywords k ON k.id=sp.keyword_id "
        "WHERE k.project_id=? AND k.kind='track' AND sp.engine=? AND sp.region=? GROUP BY sp.date ORDER BY sp.date DESC LIMIT ?",
        (pid, engine, region, limit)).fetchall()
    win = seo.asof_window(c, pid)
    if win:   # умный съём: покрытие с переносом последней известной позиции
        dom = _project(c, pid)["domain"]
        kids = {k["id"] for k in _track(c, pid)}
        n = {r["date"]: len([x for x in seo.positions_asof(c, dom, engine, region, r["date"], win) if x in kids]) for r in cover}
        full = max(n.values(), default=0)
        return [r["date"] for r in cover if n[r["date"]] >= 0.8 * full][::-1]
    full = max((r["n"] for r in cover), default=0)
    return [r["date"] for r in cover if r["n"] >= 0.8 * full][::-1]


def all_dates(c: sqlite3.Connection, pid: int, engine: str, region: int) -> list[str]:
    return [r[0] for r in c.execute(
        "SELECT DISTINCT sp.date FROM seo_positions sp JOIN seo_keywords k ON k.id=sp.keyword_id "
        "WHERE k.project_id=? AND k.kind='track' AND sp.engine=? AND sp.region=? ORDER BY sp.date", (pid, engine, region))]


def _positions(c: sqlite3.Connection, domain: str, engine: str, region: int, date: str, window: int = 0) -> dict[int, tuple[int | None, str]]:
    return seo.positions_asof(c, domain, engine, region, date, window)


def _track(c: sqlite3.Connection, pid: int) -> list[sqlite3.Row]:
    return c.execute("SELECT * FROM seo_keywords WHERE project_id=? AND kind='track' ORDER BY priority, cluster, phrase",
                     (pid,)).fetchall()


# ---------- 7. распределение, кластеры, теги ----------
BUCKETS = [(1, "1"), (3, "2–3"), (5, "4–5"), (10, "6–10"), (30, "11–30"), (50, "31–50"), (100, "51–100")]


def _group_stat(rows: list[tuple[int | None, int | None]]) -> dict[str, Any]:
    got = [p for p, _ in rows if p]
    v = sp.visibility(rows)
    return {"keywords": len(rows), "ranked": len(got), "avg_pos": round(statistics.mean(got), 1) if got else None,
            "top3": v["top3"], "top10": v["top10"], "visibility": v["weighted"],
            "freq": sum(int(f or 0) for _, f in rows)}


def distribution(c: sqlite3.Connection, pid: int, engine: str, region: int, date: str = "") -> dict[str, Any]:
    p = _project(c, pid)
    dates = full_dates(c, pid, engine, region)
    date = date or (dates[-1] if dates else "")
    kws = _track(c, pid)
    pos = _positions(c, p["domain"], engine, region, date, seo.asof_window(c, pid)) if date else {}
    vals = [pos.get(k["id"], (None, ""))[0] for k in kws]
    ranked = [v for v in vals if v]
    buckets, lo = [], 0
    for hi, label in BUCKETS:
        buckets.append({"label": label, "count": sum(1 for v in ranked if lo < v <= hi)})
        lo = hi
    buckets.append({"label": "нет в ТОП-100", "count": len(vals) - len(ranked)})
    cumulative = {f"top{n}": sum(1 for v in ranked if v <= n) for n in (1, 3, 5, 10, 30, 50, 100)}
    names = {r["code"]: r["name"] for r in c.execute("SELECT code, name FROM seo_clusters WHERE project_id=?", (pid,))}
    by_cl: dict[str, list] = defaultdict(list)
    by_tag: dict[str, list] = defaultdict(list)
    for k, v in zip(kws, vals):
        row = (v, k["freq_exact"])
        by_cl[k["cluster"] or "—"].append(row)
        for t in json.loads(k["tags"] or "[]"):
            by_tag[str(t)].append(row)
        by_tag["P:" + k["priority"]].append(row)
    clusters = [{"cluster": cl, "name": names.get(cl, ""), **_group_stat(rows)} for cl, rows in by_cl.items()]
    clusters.sort(key=lambda x: (-x["visibility"], x["cluster"]))
    tags = [{"tag": t, **_group_stat(rows)} for t, rows in sorted(by_tag.items())]
    return {"date": date, "dates": dates, "domain": p["domain"], "total": len(vals), "buckets": buckets,
            "cumulative": cumulative, "avg_pos": round(statistics.mean(ranked), 1) if ranked else None,
            "median_pos": statistics.median(ranked) if ranked else None, "clusters": clusters, "tags": tags}


# ---------- 8. сравнение дат, целевая ≠ релевантная ----------
def compare(c: sqlite3.Connection, pid: int, engine: str, region: int, d1: str = "", d2: str = "", domain: str = "") -> dict[str, Any]:
    p = _project(c, pid)
    dom = sp.norm_host(domain or p["domain"])
    dates = all_dates(c, pid, engine, region)
    full = full_dates(c, pid, engine, region)
    if not d2:
        d2 = full[-1] if full else (dates[-1] if dates else "")
    if not d1:
        prev = [d for d in full if d < d2] or [d for d in dates if d < d2]   # нет раньше полного съёма — любая более ранняя
        d1 = prev[-1] if prev else d2
    w = seo.asof_window(c, pid)
    a, b = _positions(c, dom, engine, region, d1, w), _positions(c, dom, engine, region, d2, w)
    rows, summary = [], Counter()
    for k in _track(c, pid):
        if k["id"] not in a and k["id"] not in b:
            continue
        p1, u1 = a.get(k["id"], (None, ""))
        p2, u2 = b.get(k["id"], (None, ""))
        if p1 is None and p2 is None:
            st = "absent"
        elif p1 is None:
            st = "new"
        elif p2 is None:
            st = "lost"
        else:
            st = "up" if p2 < p1 else "down" if p2 > p1 else "same"
        summary[st] += 1
        if (p1 is None or p1 > 10) and p2 is not None and p2 <= 10:
            summary["top10_in"] += 1
        if p1 is not None and p1 <= 10 and (p2 is None or p2 > 10):
            summary["top10_out"] += 1
        rows.append({"id": k["id"], "phrase": k["phrase"], "cluster": k["cluster"], "priority": k["priority"],
                     "freq_exact": k["freq_exact"], "pos1": p1, "pos2": p2, "url1": u1, "url2": u2, "status": st,
                     "delta": ((p1 or 101) - (p2 or 101)) if (p1 or p2) else None,
                     "url_changed": bool(u1 and u2 and sp.url_key(u1) != sp.url_key(u2))})
    rows.sort(key=lambda r: -(abs(r["delta"]) if r["delta"] is not None else -1))
    kw = {k["id"]: k["freq_exact"] for k in _track(c, pid)}
    vis = {d: sp.visibility([(x[0], kw.get(kid)) for kid, x in pos.items() if kid in kw]) for d, pos in ((d1, a), (d2, b))}
    return {"d1": d1, "d2": d2, "dates": dates, "domain": dom, "rows": rows, "summary": dict(summary),
            "visibility": {"d1": vis[d1], "d2": vis[d2]}}


def target_report(c: sqlite3.Connection, pid: int, engine: str, region: int) -> dict[str, Any]:
    p = _project(c, pid)
    dates = full_dates(c, pid, engine, region)
    date = dates[-1] if dates else ""
    pos = _positions(c, p["domain"], engine, region, date, seo.asof_window(c, pid)) if date else {}
    cl_url = {r["code"]: r["url"] for r in c.execute("SELECT code, url FROM seo_clusters WHERE project_id=?", (pid,))}
    rows, summary = [], Counter()
    for k in _track(c, pid):
        target = k["target_url"] or cl_url.get(k["cluster"], "")
        if target and "//" not in target and not target.startswith("/"):
            target = "https://" + target
        if target.startswith("/"):
            target = f"https://{p['domain']}{target}"
        position, url = pos.get(k["id"], (None, ""))
        if not target:
            st = "no_target"
        elif not position:
            st = "not_ranked"
        elif sp.url_key(url) == sp.url_key(target):
            st = "match"
        else:
            st = "mismatch"
        summary[st] += 1
        rows.append({"id": k["id"], "phrase": k["phrase"], "cluster": k["cluster"], "priority": k["priority"],
                     "freq_exact": k["freq_exact"], "position": position, "url": url, "target": target, "status": st})
    order = {"mismatch": 0, "not_ranked": 1, "no_target": 2, "match": 3}
    rows.sort(key=lambda r: (order[r["status"]], r["priority"], -(r["freq_exact"] or 0)))
    return {"date": date, "rows": rows, "summary": dict(summary)}


# ---------- 9. волатильность (апдейты), гео, коммерческость; 12a. KD ----------
def _snap_urls(c: sqlite3.Connection, pid: int, engine: str, region: int, kind: str = "track") -> dict[str, dict[int, list[str]]]:
    """date → keyword_id → URL ТОП-10 (ключи сравнения)."""
    out: dict[str, dict[int, list[str]]] = defaultdict(dict)
    snaps = c.execute("SELECT s.id, s.keyword_id, s.date FROM seo_snapshots s JOIN seo_keywords k ON k.id=s.keyword_id "
                      "WHERE k.project_id=? AND k.kind=? AND s.engine=? AND s.region=? AND s.status='done'",
                      (pid, kind, engine, region)).fetchall()
    by_sid: dict[int, list[str]] = defaultdict(list)
    if snaps:
        ids = [s["id"] for s in snaps]
        for i in range(0, len(ids), 500):
            part = ids[i:i + 500]
            for r in c.execute(f"SELECT snapshot_id, url FROM seo_results WHERE position<=10 AND snapshot_id IN "
                               f"({','.join('?' * len(part))}) ORDER BY snapshot_id, position", part):
                by_sid[r["snapshot_id"]].append(sp.url_key(r["url"]))
    for s in snaps:
        if by_sid.get(s["id"]):
            out[s["date"]][s["keyword_id"]] = by_sid[s["id"]]
    return out


def turbulence(prev: list[str], cur: list[str]) -> float:
    """0…10: сколько URL ТОП-10 сменилось + половина среднего сдвига оставшихся (позиций, до 10)."""
    replaced = len([u for u in cur if u not in prev])
    common = [u for u in cur if u in prev]
    shift = statistics.mean(min(10, abs(cur.index(u) - prev.index(u))) for u in common) if common else 0.0
    return min(10.0, replaced + 0.5 * shift)


def volatility(c: sqlite3.Connection, pid: int, engine: str, region: int, days: int = 90) -> dict[str, Any]:
    data = _snap_urls(c, pid, engine, region)
    dates = sorted(data)[-days - 1:]
    points = []
    for d0, d1 in zip(dates, dates[1:]):
        common = [k for k in data[d1] if k in data[d0]]
        if len(common) < 3:
            continue
        scores = [turbulence(data[d0][k], data[d1][k]) for k in common]
        points.append({"date": d1, "prev": d0, "score": round(statistics.mean(scores), 2), "keywords": len(common)})
    if points:
        base = statistics.median(p["score"] for p in points)
        for p in points:
            p["update"] = p["score"] >= max(2.5, 1.8 * base) and len(points) >= 1
    return {"points": points, "threshold": 2.5}


def query_props(c: sqlite3.Connection, pid: int, engine: str, region: int) -> dict[str, Any]:
    p = _project(c, pid)
    regs = seo.regions_of(p)
    snaps = sem.latest_snapshots(c, pid, region, engine, ("track",))
    other = next((r for r in regs if r != region), None)
    snaps2 = sem.latest_snapshots(c, pid, other, engine, ("track",)) if other else {}
    comps = {r["domain"] for r in c.execute("SELECT domain FROM seo_competitors WHERE project_id=?", (pid,))}
    items_by_k = {kid: sem.snapshot_items(c, s["id"], 10) for kid, s in snaps.items()}
    # «сила» домена в нише: в скольких выдачах проекта он в ТОП-10
    breadth = Counter()
    for items in items_by_k.values():
        for d in {it["domain"] for it in items}:
            breadth[d] += 1
    n_k = max(1, len(items_by_k))
    seasons = season_index(c, pid)
    ages = {r["domain"]: r["age_years"] for r in c.execute("SELECT domain, age_years FROM seo_domain_age")}
    rows = []
    for k in _track(c, pid):
        items = [it for it in items_by_k.get(k["id"], []) if not sp.domain_match(it["domain"], p["domain"])]
        row: dict[str, Any] = {"id": k["id"], "phrase": k["phrase"], "cluster": k["cluster"], "priority": k["priority"],
                               "freq_exact": k["freq_exact"], "date": snaps[k["id"]]["date"] if k["id"] in snaps else None}
        if items:
            strong = sum(1 for it in items if is_portal(it["domain"]) or breadth[it["domain"]] / n_k >= 0.25)
            home = sum(1 for it in items if sp.url_key(it["url"]) == sp.norm_host(it["domain"]))
            avg_b = statistics.mean(breadth[it["domain"]] / n_k for it in items)
            known = [ages[dom_key(it["domain"])] for it in items if dom_key(it["domain"]) in ages and ages[dom_key(it["domain"])] is not None]
            if len(known) >= max(3, len(items) // 2):   # возраст доменов известен — учитываем: старые сайты сложнее обойти
                old = sum(1 for a in known if a >= 5) / len(known)
                kd = round(100 * (0.4 * strong / len(items) + 0.15 * home / len(items) + 0.25 * min(1.0, avg_b * 3) + 0.2 * old))
                row["old_domains"] = round(100 * old)
            else:
                kd = round(100 * (0.5 * strong / len(items) + 0.2 * home / len(items) + 0.3 * min(1.0, avg_b * 3)))
            com = sum(1 for it in items if COMMERCE_RE.search((it["title"] or "") + " " + it["url"]))
            inf = sum(1 for it in items if is_info(it))
            share_c, share_i = com / len(items), inf / len(items)
            row.update(kd=kd, kd_label="лёгкий" if kd < 30 else "средний" if kd < 60 else "сложный",
                       strong=strong, homepages=home, commerce=round(100 * share_c), info=round(100 * share_i),
                       intent="коммерческий" if share_c >= 0.5 and share_c >= share_i else
                              "информационный" if share_i >= 0.5 else "смешанный",
                       competitors_top10=sum(1 for it in items if any(sp.domain_match(it["domain"], d) for d in comps)))
        if k["id"] in snaps and k["id"] in snaps2:
            u1 = [sp.url_key(it["url"]) for it in sem.snapshot_items(c, snaps[k["id"]]["id"], 10)]
            u2 = [sp.url_key(it["url"]) for it in sem.snapshot_items(c, snaps2[k["id"]]["id"], 10)]
            overlap = len(set(u1) & set(u2))
            row.update(geo_overlap=overlap, geo="геозависимый" if overlap <= 6 else "геонезависимый")
        if k["id"] in seasons:
            row["season"] = seasons[k["id"]]
        rows.append(row)
    have = [r for r in rows if "kd" in r]
    return {"region": region, "region2": other, "rows": rows,
            "summary": {"keywords": len(rows), "with_serp": len(have),
                        "avg_kd": round(statistics.mean(r["kd"] for r in have)) if have else None,
                        "commercial": sum(1 for r in have if r["intent"] == "коммерческий"),
                        "informational": sum(1 for r in have if r["intent"] == "информационный"),
                        "geo_dependent": sum(1 for r in rows if r.get("geo") == "геозависимый"),
                        "seasonal": sum(1 for r in rows if (r.get("season") or {}).get("seasonal"))}}


def dom_key(host: str) -> str:
    from . import seo_links as sl
    h = sp.norm_host(host)
    return h if h in PORTALS else sl.reg_domain(h)


async def run_domain_ages(path: Path, pid: int, limit: int = 200) -> dict[str, Any]:
    """Возраст доменов из ТОП-10 по ключам проекта (Wayback CDX, бесплатно) — для уточнения KD. Раз в 90 дней."""
    from . import seo_links as sl
    with closing(seo.connect(path)) as c:
        p = _project(c, pid)
        snaps = sem.latest_snapshots(c, pid, seo.regions_of(p)[0], "yandex", ("track",))
        doms = Counter(dom_key(it["domain"]) for s in snaps.values() for it in sem.snapshot_items(c, s["id"], 10))
        fresh = {r[0] for r in c.execute("SELECT domain FROM seo_domain_age WHERE checked_at>?", (time.time() - 90 * 86400,))}
        task = sem._task(c, pid, "domain_age", "возраст доменов ТОП-10")
    todo = [d for d, _ in doms.most_common() if d not in fresh][:limit]
    done = 0
    sem_ = asyncio.Semaphore(4)
    async with httpx.AsyncClient(headers={"User-Agent": sem.CRAWL_UA}) as cl:
        async def one(d: str) -> None:
            nonlocal done
            async with sem_:
                age = await sl.wayback_age(cl, d)
                with closing(seo.connect(path)) as c:
                    c.execute("INSERT OR REPLACE INTO seo_domain_age(domain,age_years,checked_at) VALUES(?,?,?)", (d, age, time.time()))
                    c.commit()
                done += 1
        await asyncio.gather(*(one(d) for d in todo))
    with closing(seo.connect(path)) as c:
        sem._finish(c, task, 0, 0, 0, f"возраст определён у {done} доменов")
    return {"ok": True, "checked": done}


def is_info(it: dict[str, Any]) -> bool:
    h = sp.norm_host(it["domain"])
    return any(h == d or h.endswith("." + d) for d in INFO_HOSTS) or bool(INFO_RE.search((it["title"] or "") + " " + it["url"]))


def competitor_suggestions(c: sqlite3.Connection, pid: int, engine: str, region: int, limit: int = 20) -> dict[str, Any]:
    """Домены, которые чаще всего в ТОП-10 по нашим ключам: кандидаты в конкуренты (порталы — отдельно)."""
    from . import seo_links as sl
    p = _project(c, pid)
    have = {r["domain"] for r in c.execute("SELECT domain FROM seo_competitors WHERE project_id=?", (pid,))}
    kws = {k["id"]: k for k in _track(c, pid)}
    snaps = sem.latest_snapshots(c, pid, region, engine, ("track",))
    agg: dict[str, dict[str, Any]] = {}
    for kid, s in snaps.items():
        if kid not in kws:
            continue
        seen = set()
        for it in sem.snapshot_items(c, s["id"], 10):
            h = sp.norm_host(it["domain"])
            d = h if h in PORTALS else sl.reg_domain(h)        # поддомены — к сайту; отдельные сервисы порталов (market.yandex.ru) — как есть
            if d in seen or sl.same_site(d, p["domain"]):
                continue
            seen.add(d)
            a = agg.setdefault(d, {"domain": d, "keywords": 0, "positions": [], "traffic": 0.0, "phrases": []})
            a["keywords"] += 1
            a["positions"].append(it["position"])
            a["traffic"] += sp.ctr(it["position"]) * max(int(kws[kid]["freq_exact"] or 0), 1)
            if len(a["phrases"]) < 5:
                a["phrases"].append(kws[kid]["phrase"])
    n = max(1, len(snaps))
    out, portals = [], []
    for a in agg.values():
        row = {"domain": a["domain"], "keywords": a["keywords"], "share": round(100 * a["keywords"] / n, 1),
               "avg_pos": round(statistics.mean(a["positions"]), 1), "traffic": round(a["traffic"], 1), "phrases": a["phrases"],
               "is_competitor": any(sp.domain_match(a["domain"], h) or sp.domain_match(h, a["domain"]) for h in have)}
        (portals if is_portal(a["domain"]) else out).append(row)
    out.sort(key=lambda x: (-x["keywords"], -x["traffic"]))
    portals.sort(key=lambda x: -x["keywords"])
    return {"keywords": n, "rows": [r for r in out if r["keywords"] >= 2][:limit], "portals": portals[:10]}


def auto_add_competitors(c: sqlite3.Connection, pid: int) -> list[str]:
    """Опция auto_competitors: добавить до 3 доменов, которые в ТОП-10 по ≥ 30 % ключей и ещё не в конкурентах."""
    p = _project(c, pid)
    sug = competitor_suggestions(c, pid, "yandex", seo.regions_of(p)[0])
    added = []
    for r in sug["rows"]:
        if not r["is_competitor"] and r["share"] >= 30 and len(added) < 3:
            c.execute("INSERT OR IGNORE INTO seo_competitors(project_id,domain,note) VALUES(?,?,?)",
                      (pid, r["domain"], f"добавлен автоматически {seo.today()}: в ТОП-10 по {r['share']} % ключей"))
            added.append(r["domain"])
    if added:
        seo.recompute_positions(c, pid)
    c.commit()
    return added


# ---------- 12a. сезонность (Wordstat GetDynamics) ----------
def season_range(today: Date | None = None) -> tuple[str, str]:
    t = today or seo.now_msk().date()
    end = t.replace(day=1) - timedelta(days=1)                       # последний день прошлого месяца
    y, m = end.year, end.month - SEASON_MONTHS + 1
    while m <= 0:
        y, m = y - 1, m + 12
    return f"{y:04d}-{m:02d}-01T00:00:00Z", f"{end.isoformat()}T23:59:59Z"


def season_stats(series: list[tuple[str, int]]) -> dict[str, Any]:
    """series: (YYYY-MM, count) по возрастанию → пик, спад, амплитуда, сезонность, рост год к году."""
    vals = [v for _, v in series if v is not None]
    if len(vals) < 6 or not any(vals):
        return {"seasonal": False, "months": len(vals)}
    mean = statistics.mean(vals)
    by_m: dict[int, list[int]] = defaultdict(list)
    for m, v in series:
        by_m[int(m[5:7])].append(v)
    prof = {mm: statistics.mean(v) for mm, v in by_m.items()}
    peak, low = max(prof, key=prof.get), min(prof, key=prof.get)
    amp = round(prof[peak] / mean, 2) if mean else 0
    yoy = None
    if len(series) >= 15:
        last3 = sum(v for _, v in series[-3:])
        prev3 = sum(v for _, v in series[-15:-12])
        yoy = round(100 * (last3 - prev3) / prev3) if prev3 else None
    # при частоте в единицы запросов колебания — шум, а не сезонность: нужно ≥ 30 запросов в месяц в среднем
    return {"seasonal": mean >= 30 and amp >= 1.4 and prof[low] > 0 and prof[peak] / prof[low] >= 2, "peak_month": peak, "low_month": low,
            "amplitude": amp, "avg": round(mean), "yoy": yoy, "months": len(vals)}


def season_index(c: sqlite3.Connection, pid: int) -> dict[int, dict[str, Any]]:
    out: dict[int, list] = defaultdict(list)
    for r in c.execute("SELECT s.keyword_id, s.month, s.count FROM seo_season s JOIN seo_keywords k ON k.id=s.keyword_id "
                       "WHERE k.project_id=? ORDER BY s.month", (pid,)):
        out[r["keyword_id"]].append((r["month"], r["count"]))
    return {k: season_stats(v) for k, v in out.items()}


def season_report(c: sqlite3.Connection, pid: int) -> dict[str, Any]:
    kws = {k["id"]: k for k in _track(c, pid)}
    by_k: dict[int, list] = defaultdict(list)
    months: set[str] = set()
    for r in c.execute("SELECT s.keyword_id, s.month, s.count FROM seo_season s JOIN seo_keywords k ON k.id=s.keyword_id "
                       "WHERE k.project_id=? ORDER BY s.month", (pid,)):
        by_k[r["keyword_id"]].append((r["month"], r["count"]))
        months.add(r["month"])
    months_l = sorted(months)
    by_cl: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
    rows = []
    for kid, ser in by_k.items():
        k = kws.get(kid)
        if not k:
            continue
        for m, v in ser:
            by_cl[k["cluster"] or "—"][m] += int(v or 0)
        rows.append({"id": kid, "phrase": k["phrase"], "cluster": k["cluster"], "series": [v for _, v in ser],
                     "months": [m for m, _ in ser], **season_stats(ser)})
    rows.sort(key=lambda r: (-(r.get("amplitude") or 0)))
    clusters = [{"cluster": cl, "values": [d.get(m, 0) for m in months_l], **season_stats([(m, d.get(m, 0)) for m in months_l])}
                for cl, d in by_cl.items()]
    clusters.sort(key=lambda x: -sum(x["values"]))
    return {"months": months_l, "rows": rows, "clusters": clusters, "keywords_total": len(kws), "keywords_done": len(rows)}


async def run_seasonality(path: Path, pid: int, keyword_ids: list[int] | None = None, region: int = 225) -> dict[str, Any]:
    with closing(seo.connect(path)) as c:
        st = seo.get_settings(c, pid, reveal=True)
        q = "SELECT id, phrase FROM seo_keywords WHERE project_id=? AND kind='track'"
        kws = [dict(k) for k in c.execute(q, (pid,))]
        if keyword_ids:
            kws = [k for k in kws if k["id"] in set(keyword_ids)]
        task = sem._task(c, pid, "season", f"сезонность Wordstat: {len(kws)} ключей")
    unit = float(st.get("price_wordstat") or 20) / 1000
    try:
        ws = sem.YandexWordstat(st["yc_folder_id"], st["yc_api_key"])
    except sp.SerpError as exc:
        with closing(seo.connect(path)) as c:
            sem._finish(c, task, 0, 0, 1, str(exc))
        return {"ok": False, "error": str(exc)}
    d1, d2 = season_range()
    done = errors = 0
    cost, note = 0.0, ""
    for k in kws:
        with closing(seo.connect(path)) as c:
            left = seo.budget_left(c, pid)
        if left is not None and left < unit:
            note = "Бюджет исчерпан — сезонность снята не у всех ключей"
            break
        body = {"phrase": k["phrase"][:400], "period": "PERIOD_MONTHLY", "fromDate": d1, "toDate": d2,
                "regions": [str(region)], "devices": ["DEVICE_ALL"], "folderId": ws.folder_id}
        try:
            j = await ws.yc._post(WORDSTAT_DYN_URL, body)
        except (sp.SerpError, httpx.HTTPError) as exc:
            errors += 1
            note = str(exc)[:200]
            if errors >= 5 and not done:
                break
            continue
        cost += unit
        done += 1
        with closing(seo.connect(path)) as c:
            seo.log_api_call(c, pid, "wordstat", unit, 1, "динамика: " + k["phrase"])
            for r in j.get("results") or []:
                m = str(r.get("date") or "")[:7]
                if len(m) == 7:
                    c.execute("INSERT OR REPLACE INTO seo_season(keyword_id,month,region,count,share) VALUES(?,?,?,?,?)",
                              (k["id"], m, region, int(r.get("count") or 0), float(r.get("share") or 0)))
            c.commit()
        await asyncio.sleep(sem.WORDSTAT_PAUSE)
    with closing(seo.connect(path)) as c:
        sem._finish(c, task, done, cost, errors, note or f"сезонность снята у {done} ключей")
    return {"ok": True, "done": done, "errors": errors, "cost": round(cost, 2), "note": note}


# ---------- 20. прогноз трафика по кластерам и задачи команды ----------
def forecast(c: sqlite3.Connection, pid: int, engine: str, region: int, target_pos: int = 3) -> dict[str, Any]:
    p = _project(c, pid)
    dates = full_dates(c, pid, engine, region)
    pos = _positions(c, p["domain"], engine, region, dates[-1], seo.asof_window(c, pid)) if dates else {}
    names = {r["code"]: (r["name"], r["url"]) for r in c.execute("SELECT code, name, url FROM seo_clusters WHERE project_id=?", (pid,))}
    agg: dict[str, dict[str, Any]] = {}
    for k in _track(c, pid):
        f = int(k["freq_exact"] or 0)
        cur = pos.get(k["id"], (None, ""))[0]
        a = agg.setdefault(k["cluster"] or "—", {"cluster": k["cluster"] or "—", "keywords": 0, "freq": 0, "now": 0.0, "potential": 0.0,
                                                 "p1": 0, "top10": 0})
        a["keywords"] += 1
        a["freq"] += f
        a["now"] += f * sp.ctr(cur)
        a["potential"] += f * max(sp.ctr(cur), sp.ctr(target_pos))
        a["p1"] += k["priority"] == "P1"
        a["top10"] += bool(cur and cur <= 10)
    # сезонность кластера (Wordstat за 24 месяца): множитель на ближайшие 3 месяца и пик
    prof: dict[str, dict[int, list[int]]] = defaultdict(lambda: defaultdict(list))
    per: dict[tuple[str, str], int] = defaultdict(int)
    for r in c.execute("SELECT k.cluster, s.month, s.count FROM seo_season s JOIN seo_keywords k ON k.id=s.keyword_id "
                       "WHERE k.project_id=? AND k.kind='track'", (pid,)):
        per[(r["cluster"] or "—", r["month"])] += int(r["count"] or 0)
    for (cl, m), v in per.items():
        prof[cl][int(m[5:7])].append(v)
    m0 = seo.now_msk().month
    nxt = [(m0 + i - 1) % 12 + 1 for i in (1, 2, 3)]
    rows = []
    for a in agg.values():
        nm, url = names.get(a["cluster"], ("", ""))
        row = {**a, "name": nm, "url": url, "now": round(a["now"]), "potential": round(a["potential"]),
               "gain": round(a["potential"] - a["now"])}
        pr = {mm: statistics.mean(v) for mm, v in prof.get(a["cluster"], {}).items()}
        if len(pr) >= 10 and statistics.mean(pr.values()) > 0:
            avg = statistics.mean(pr.values())
            row["season_next3"] = round(statistics.mean(pr.get(mm, avg) for mm in nxt) / avg, 2)
            row["season_peak"] = max(pr, key=pr.get)
            row["gain_next3"] = round(row["gain"] * row["season_next3"])
        rows.append(row)
    rows.sort(key=lambda r: -r["gain"])
    return {"date": dates[-1] if dates else "", "target_pos": target_pos, "rows": rows,
            "total": {"now": sum(r["now"] for r in rows), "potential": sum(r["potential"] for r in rows)},
            "note": "Визиты в месяц ≈ точная частота Wordstat × CTR позиции (усреднённая кривая Яндекса); "
                    "сезонность — множитель ближайших 3 месяцев к среднему за год."}


def suggest_tasks(c: sqlite3.Connection, pid: int, engine: str, region: int) -> list[dict[str, str]]:
    """Задачи из данных: кластеры с большим потенциалом, «целевая ≠ релевантная», ключи P1 вне ТОП-100."""
    out: list[dict[str, str]] = []
    for r in forecast(c, pid, engine, region)["rows"][:5]:
        if r["gain"] > 0:
            out.append({"cluster": r["cluster"], "title": f"Доработать страницу кластера {r['cluster']} по ТЗ «Анализ ТОП» "
                        f"(потенциал +{r['gain']} визитов/мес)", "note": r["url"]})
    t = target_report(c, pid, engine, region)
    for r in [x for x in t["rows"] if x["status"] == "mismatch"][:10]:
        out.append({"cluster": r["cluster"], "title": f"«{r['phrase']}»: ранжируется не целевая страница — усилить {r['target']}",
                    "note": f"сейчас в выдаче {r['url']} (позиция {r['position']})"})
    for r in [x for x in t["rows"] if x["status"] == "not_ranked" and x["priority"] == "P1"][:10]:
        out.append({"cluster": r["cluster"], "title": f"«{r['phrase']}» (P1) вне ТОП-100 — проверить релевантность и индексацию",
                    "note": r["target"]})
    return out


# ---------- 20. видимость в ответах ИИ (генеративный поиск Яндекса) ----------
def parse_gen(payload: Any) -> dict[str, Any]:
    """Ответ v2/gen/search: объект, обёртка {"result": …} или поток JSON-объектов (берём последний с текстом)."""
    objs: list[Any] = payload if isinstance(payload, list) else [payload]
    best: dict[str, Any] = {}
    for o in objs:
        if isinstance(o, dict) and "result" in o and isinstance(o["result"], dict):
            o = o["result"]
        if isinstance(o, dict) and (o.get("message") or o.get("sources")):
            best = o
    msg = (best.get("message") or {}).get("content") or ""
    srcs = [{"url": s.get("url") or "", "title": s.get("title") or "", "used": bool(s.get("used"))} for s in best.get("sources") or []]
    return {"answer": msg, "sources": srcs, "rejected": bool(best.get("isAnswerRejected"))}


def default_prompts(c: sqlite3.Connection, pid: int, limit: int) -> list[str]:
    """Главный (самый частотный) запрос каждого кластера, сначала P1."""
    best: dict[str, sqlite3.Row] = {}
    for k in c.execute("SELECT * FROM seo_keywords WHERE project_id=? AND kind='track' AND active=1 "
                       "ORDER BY priority, COALESCE(freq_exact,0) DESC", (pid,)):
        best.setdefault(k["cluster"] or k["phrase"], k)
    return [k["phrase"] for k in list(best.values())[:limit]]


async def run_ai_check(path: Path, pid: int, prompts: list[str] | None = None) -> dict[str, Any]:
    from . import seo_links as sl
    with closing(seo.connect(path)) as c:
        p = _project(c, pid)
        st = seo.get_settings(c, pid, reveal=True)
        limit = int(st.get("ai_prompts_max") or 10)
        prompts = [x.strip() for x in (prompts or default_prompts(c, pid, limit)) if x.strip()][:max(1, limit)]
        comps = [r["domain"] for r in c.execute("SELECT domain FROM seo_competitors WHERE project_id=?", (pid,))]
        task = sem._task(c, pid, "ai", f"ответы ИИ: {len(prompts)} запросов")
    if not st.get("yc_folder_id") or not st.get("yc_api_key"):
        with closing(seo.connect(path)) as c:
            sem._finish(c, task, 0, 0, 1, "Не заданы folder_id и API-ключ Yandex Cloud")
        return {"ok": False, "error": "Не заданы folder_id и API-ключ Yandex Cloud (Настройки SEO)"}
    yc = sp.YandexCloudSearch(st["yc_folder_id"], st["yc_api_key"], deferred=False)
    unit = float(st.get("price_gen") or 5080) / 1000
    brand = {b.lower() for b in sl.brand_terms(p, st.get("brand_terms") or "") if len(b) >= 3}
    done = errors = 0
    cost, note = 0.0, ""
    async with httpx.AsyncClient(timeout=120) as cl:
        for q in prompts:
            with closing(seo.connect(path)) as c:
                left = seo.budget_left(c, pid)
            if left is not None and left < unit:
                note = "Бюджет исчерпан — проверены не все запросы"
                break
            body = {"messages": [{"role": "ROLE_USER", "content": q[:2000]}], "folderId": st["yc_folder_id"],
                    "searchType": "SEARCH_TYPE_RU"}
            err, res = "", {"answer": "", "sources": [], "rejected": False}
            try:
                r = await cl.post(GEN_SEARCH_URL, json=body, headers=yc._headers())
                if r.status_code >= 400:
                    raise sp.SerpError(f"HTTP {r.status_code}: {r.text[:300]}")
                try:
                    payload = r.json()
                except ValueError:      # поток: объекты JSON построчно
                    payload = [json.loads(line) for line in r.text.splitlines() if line.strip().startswith("{")]
                res = parse_gen(payload)
            except (sp.SerpError, httpx.HTTPError, ValueError) as exc:
                err = str(exc)[:300]
                errors += 1
            spent = 0.0 if err.startswith(("HTTP 401", "HTTP 403", "HTTP 5")) else unit   # ошибки сервера и авторизации не тарифицируются
            cost += spent
            low = res["answer"].lower()
            in_answer = any(b in low for b in brand)
            ours = any(sl.same_site(sp.norm_host(s["url"]), p["domain"]) for s in res["sources"])
            comp_hit = sorted({d for d in comps for s in res["sources"] if sp.domain_match(sp.norm_host(s["url"]), d)}
                              | {d for d in comps if d.split(".")[0] in low})
            with closing(seo.connect(path)) as c:
                if spent:
                    seo.log_api_call(c, pid, "gen_search", spent, 1, "ответ ИИ: " + q)
                c.execute("INSERT INTO seo_ai_checks(project_id,date,prompt,answer,sources,brand_in_answer,ours_in_sources,competitors,"
                          "error,cost,created_at) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                          (pid, seo.today(), q, res["answer"][:20000], json.dumps(res["sources"], ensure_ascii=False),
                           None if err else int(in_answer), None if err else int(ours), json.dumps(comp_hit, ensure_ascii=False),
                           err, spent, time.time()))
                c.commit()
            if not err:
                done += 1
            elif errors >= 3 and not done:
                note = err
                break
            await asyncio.sleep(0.5)
    with closing(seo.connect(path)) as c:
        sem._finish(c, task, done + errors, cost, errors, note or f"проверено запросов: {done}")
    return {"ok": True, "done": done, "errors": errors, "cost": round(cost, 2), "note": note}


def ai_report(c: sqlite3.Connection, pid: int) -> dict[str, Any]:
    rows = [dict(r) for r in c.execute(
        "SELECT * FROM seo_ai_checks WHERE project_id=? AND id IN (SELECT MAX(id) FROM seo_ai_checks WHERE project_id=? GROUP BY prompt) "
        "ORDER BY id DESC", (pid, pid))]
    for r in rows:
        r["sources"] = json.loads(r["sources"] or "[]")
        r["competitors"] = json.loads(r["competitors"] or "[]")
    ok = [r for r in rows if not r["error"]]
    comp = Counter(d for r in ok for d in r["competitors"])
    hosts = Counter(sp.norm_host(s["url"]) for r in ok for s in r["sources"])
    history = [dict(r) for r in c.execute(
        "SELECT date, COUNT(*) n, SUM(brand_in_answer) brand, SUM(ours_in_sources) ours FROM seo_ai_checks "
        "WHERE project_id=? AND error='' GROUP BY date ORDER BY date", (pid,))]
    return {"rows": rows, "checked": len(ok),
            "brand_share": round(100 * sum(r["brand_in_answer"] or 0 for r in ok) / len(ok)) if ok else None,
            "ours_share": round(100 * sum(r["ours_in_sources"] or 0 for r in ok) / len(ok)) if ok else None,
            "competitors": comp.most_common(10), "top_sources": hosts.most_common(15), "history": history}


# ---------- API ----------
class IdsIn(BaseModel):
    ids: list[int] = Field(default_factory=list, max_length=1000)


class PromptsIn(BaseModel):
    prompts: list[str] = Field(default_factory=list, max_length=50)


class TaskIn(BaseModel):
    title: str = Field(min_length=2, max_length=500)
    cluster: str = Field(default="", max_length=50)
    assignee: str = Field(default="", max_length=100)
    status: str = Field(default="todo", pattern="^(todo|doing|done)$")
    due: str = Field(default="", max_length=10)
    note: str = Field(default="", max_length=2000)


def register(router: APIRouter, path: Path, principal_dep: Callable, user: Callable, editor: Callable, proj: Callable,
             notify: Callable | None = None) -> None:
    init_insights(path)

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

    def reg(c: sqlite3.Connection, p: sqlite3.Row, region: int) -> int:
        return region or seo.regions_of(p)[0]

    @router.get("/projects/{pid}/insights/distribution")
    def get_distribution(pid: int, engine: str = "yandex", region: int = 0, date: str = "", principal: dict = Depends(need_user)):
        with closing(seo.connect(path)) as c:
            p = proj(c, pid)
            return distribution(c, pid, engine, reg(c, p, region), date)

    @router.get("/projects/{pid}/insights/compare")
    def get_compare(pid: int, engine: str = "yandex", region: int = 0, d1: str = "", d2: str = "", domain: str = "",
                    principal: dict = Depends(need_user)):
        with closing(seo.connect(path)) as c:
            p = proj(c, pid)
            return compare(c, pid, engine, reg(c, p, region), d1, d2, domain)

    @router.get("/projects/{pid}/insights/targets")
    def get_targets(pid: int, engine: str = "yandex", region: int = 0, principal: dict = Depends(need_user)):
        with closing(seo.connect(path)) as c:
            p = proj(c, pid)
            return target_report(c, pid, engine, reg(c, p, region))

    @router.get("/projects/{pid}/insights/volatility")
    def get_volatility(pid: int, engine: str = "yandex", region: int = 0, days: int = 90, principal: dict = Depends(need_user)):
        with closing(seo.connect(path)) as c:
            p = proj(c, pid)
            return volatility(c, pid, engine, reg(c, p, region), max(2, min(days, 365)))

    @router.get("/projects/{pid}/insights/queries")
    def get_queries(pid: int, engine: str = "yandex", region: int = 0, principal: dict = Depends(need_user)):
        with closing(seo.connect(path)) as c:
            p = proj(c, pid)
            return query_props(c, pid, engine, reg(c, p, region))

    @router.get("/projects/{pid}/insights/competitors")
    def get_comp_suggest(pid: int, engine: str = "yandex", region: int = 0, principal: dict = Depends(need_user)):
        with closing(seo.connect(path)) as c:
            p = proj(c, pid)
            return competitor_suggestions(c, pid, engine, reg(c, p, region))

    @router.post("/projects/{pid}/insights/domain-ages")
    async def post_ages(pid: int, principal: dict = Depends(need_editor)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
        return bg(pid, "domain_age", lambda: run_domain_ages(path, pid))

    @router.get("/projects/{pid}/insights/season")
    def get_season(pid: int, principal: dict = Depends(need_user)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
            return season_report(c, pid)

    @router.post("/projects/{pid}/insights/season")
    async def post_season(pid: int, body: IdsIn, principal: dict = Depends(need_editor)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
        return bg(pid, "season", lambda: run_seasonality(path, pid, body.ids or None))

    @router.get("/projects/{pid}/insights/forecast")
    def get_forecast(pid: int, engine: str = "yandex", region: int = 0, target: int = 3, principal: dict = Depends(need_user)):
        with closing(seo.connect(path)) as c:
            p = proj(c, pid)
            return forecast(c, pid, engine, reg(c, p, region), max(1, min(target, 10)))

    @router.get("/projects/{pid}/team-tasks")
    def list_tasks(pid: int, principal: dict = Depends(need_user)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
            return {"items": [dict(r) for r in c.execute("SELECT * FROM seo_team_tasks WHERE project_id=? "
                                                          "ORDER BY CASE status WHEN 'doing' THEN 0 WHEN 'todo' THEN 1 ELSE 2 END, id DESC", (pid,))]}

    @router.post("/projects/{pid}/team-tasks")
    def add_task(pid: int, body: TaskIn, principal: dict = Depends(need_editor)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
            tid = c.execute("INSERT INTO seo_team_tasks(project_id,cluster,title,assignee,status,due,note,source,created_at,updated_at) "
                            "VALUES(?,?,?,?,?,?,?,?,?,?)", (pid, body.cluster, body.title.strip(), body.assignee.strip(), body.status,
                                                          body.due, body.note, "вручную", time.time(), time.time())).lastrowid
            c.commit()
            return dict(c.execute("SELECT * FROM seo_team_tasks WHERE id=?", (tid,)).fetchone())

    @router.put("/projects/{pid}/team-tasks/{tid}")
    def put_task(pid: int, tid: int, body: TaskIn, principal: dict = Depends(need_editor)):
        with closing(seo.connect(path)) as c:
            old = c.execute("SELECT * FROM seo_team_tasks WHERE id=? AND project_id=?", (tid, pid)).fetchone()
            n = c.execute("UPDATE seo_team_tasks SET cluster=?, title=?, assignee=?, status=?, due=?, note=?, updated_at=? "
                          "WHERE id=? AND project_id=?", (body.cluster, body.title.strip(), body.assignee.strip(), body.status, body.due,
                                                          body.note, time.time(), tid, pid)).rowcount
            if old and old["status"] != "done" and body.status == "done":   # выполненная задача — событие для «Эффекта правок»
                from . import seo_growth
                p = c.execute("SELECT * FROM seo_projects WHERE id=?", (pid,)).fetchone()
                m = re.search(r"(https?://\S+|/[\w\-/.]+)", (body.note or "") + " " + body.title)
                url = seo_growth.abs_url(p, m.group(1)) if m else ""
                if not url and body.cluster:
                    cl = c.execute("SELECT url FROM seo_clusters WHERE project_id=? AND code=?", (pid, body.cluster)).fetchone()
                    url = seo_growth.abs_url(p, cl["url"]) if cl and cl["url"] else ""
                seo_growth.log_event(c, pid, url, "task_done", "Задача выполнена: " + body.title.strip()[:200],
                                     ("исполнитель: " + body.assignee) if body.assignee else "")
            c.commit()
        if not n:
            raise HTTPException(status_code=404, detail="Задача не найдена")
        return {"ok": True}

    @router.delete("/projects/{pid}/team-tasks/{tid}")
    def del_task(pid: int, tid: int, principal: dict = Depends(need_editor)):
        with closing(seo.connect(path)) as c:
            c.execute("DELETE FROM seo_team_tasks WHERE id=? AND project_id=?", (tid, pid))
            c.commit()
        return {"deleted": True}

    @router.post("/projects/{pid}/team-tasks/suggest")
    def suggest(pid: int, engine: str = "yandex", region: int = 0, principal: dict = Depends(need_editor)):
        """Предложить задачи из данных; одинаковые по названию не дублируются."""
        with closing(seo.connect(path)) as c:
            p = proj(c, pid)
            have = {r[0] for r in c.execute("SELECT title FROM seo_team_tasks WHERE project_id=?", (pid,))}
            added = 0
            for t in suggest_tasks(c, pid, engine, reg(c, p, region)):
                if t["title"] in have:
                    continue
                c.execute("INSERT INTO seo_team_tasks(project_id,cluster,title,note,source,created_at,updated_at) VALUES(?,?,?,?,?,?,?)",
                          (pid, t["cluster"], t["title"], t["note"], "из аналитики", time.time(), time.time()))
                added += 1
            c.commit()
        return {"added": added}

    @router.get("/projects/{pid}/ai-visibility")
    def get_ai(pid: int, principal: dict = Depends(need_user)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
            st = seo.get_settings(c, pid)
            rep = ai_report(c, pid)
            rep["default_prompts"] = default_prompts(c, pid, int(st.get("ai_prompts_max") or 10))
            rep["price"] = float(st.get("price_gen") or 5080) / 1000
            return rep

    @router.post("/projects/{pid}/ai-visibility")
    async def post_ai(pid: int, body: PromptsIn, principal: dict = Depends(need_editor)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
        return bg(pid, "ai", lambda: run_ai_check(path, pid, body.prompts or None))


async def weekly(path: Path, pid: int) -> list[str]:
    """Раз в неделю (из ежедневной задачи отчётов в день отчёта): автоконкуренты и ответы ИИ — по настройкам."""
    notes = []
    with closing(seo.connect(path)) as c:
        st = seo.get_settings(c, pid)
        if st.get("auto_competitors"):
            added = auto_add_competitors(c, pid)
            notes.append("автоконкуренты: " + (", ".join(added) if added else "новых нет"))
        last_ai = c.execute("SELECT MAX(created_at) FROM seo_ai_checks WHERE project_id=?", (pid,)).fetchone()[0] or 0
    if st.get("ai_weekly") and time.time() - last_ai > 6 * 86400:
        r = await run_ai_check(path, pid)
        notes.append(f"ответы ИИ: {r.get('done', 0)} запросов, {r.get('cost', 0)} ₽")
    return notes
