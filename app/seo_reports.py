"""SEO, этап 4 (2026-12-02): сводка и отчёты.

* Дашборд проекта: видимость (мы и конкуренты), позиции ключей P1 по кластерам, показы и клики из Вебмастера,
  индекс качества и страницы в поиске, новые и потерянные ссылки, расход API за месяц.
* Яндекс Вебмастер (тот же OAuth-токен, что для ссылок): /summary (sqi, страницы в поиске, проблемы сайта) и
  /search-queries/popular (ТОП-3000 запросов: показы, клики, средняя позиция показа и клика) — раз в сутки.
  Сумма показов / кликов — по популярным запросам (ТОП-3000), это приближение к полному трафику.
* Метрика: поисковые фразы → кластер → достижения целей. Reports API stat/v1/data, Authorization: OAuth <токен>
  (metrika:read); фразы — ym:s:lastSearchPhrase, фильтр ym:s:lastTrafficSourceName=='Переходы из поисковых систем'
  (lang=ru). Поисковые фразы Метрика скрывает при выборке < 10 посетителей и в большинстве визитов не знает —
  отчёт показывает, сколько визитов без фразы. Фраза → кластер: точное совпадение с ключом, иначе по общим леммам.
* Еженедельный отчёт: в день и час из настроек — текст в Telegram и уведомление в ЛК; печатная HTML-версия
  (браузер сохраняет её в PDF).
"""
from __future__ import annotations

import asyncio
import html
import json
import re
import secrets
import sqlite3
import time
from collections import Counter, defaultdict
from contextlib import closing
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Callable

import httpx
from fastapi import APIRouter, Depends, HTTPException
from fastapi.responses import HTMLResponse

from . import seo
from . import seo_links as sl
from . import seo_providers as sp
from . import seo_semantics as sem

METRIKA_URL = "https://api-metrika.yandex.net/stat/v1/data"
SEARCH_SOURCE = "Переходы из поисковых систем"
WEEKDAYS = ["понедельник", "вторник", "среда", "четверг", "пятница", "суббота", "воскресенье"]
REPORTS_SCHEMA = """
CREATE TABLE IF NOT EXISTS seo_wm_summary (project_id INTEGER NOT NULL, date TEXT NOT NULL, sqi INTEGER, searchable INTEGER,
    excluded INTEGER, problems TEXT NOT NULL DEFAULT '{}', PRIMARY KEY(project_id, date));
CREATE TABLE IF NOT EXISTS seo_wm_queries (project_id INTEGER NOT NULL, date_from TEXT NOT NULL, date_to TEXT NOT NULL,
    query TEXT NOT NULL, shows REAL, clicks REAL, avg_show_pos REAL, avg_click_pos REAL,
    PRIMARY KEY(project_id, date_from, date_to, query));
CREATE TABLE IF NOT EXISTS seo_metrika (project_id INTEGER NOT NULL, date1 TEXT NOT NULL, date2 TEXT NOT NULL, phrase TEXT NOT NULL,
    visits INTEGER, goals TEXT NOT NULL DEFAULT '{}', PRIMARY KEY(project_id, date1, date2, phrase));
CREATE TABLE IF NOT EXISTS seo_reports (id INTEGER PRIMARY KEY AUTOINCREMENT, project_id INTEGER NOT NULL, week TEXT NOT NULL,
    created_at REAL NOT NULL, text TEXT NOT NULL, data TEXT NOT NULL DEFAULT '{}', sent TEXT NOT NULL DEFAULT '',
    UNIQUE(project_id, week));
"""


def init_reports(path: Path) -> None:
    with closing(seo.connect(path)) as c:
        c.executescript(REPORTS_SCHEMA)
        if "share" not in {r[1] for r in c.execute("PRAGMA table_info(seo_reports)")}:   # 17a: публичная ссылка для клиента
            c.execute("ALTER TABLE seo_reports ADD COLUMN share TEXT")
            c.execute("CREATE UNIQUE INDEX IF NOT EXISTS ix_seo_reports_share ON seo_reports(share)")
        c.commit()


# ---------- Вебмастер: сводка и запросы ----------
async def wm_summary(wm: sl.Webmaster, hid: str) -> dict[str, Any]:
    return await wm.get(f"/user/{await wm.uid()}/hosts/{hid}/summary")


async def wm_popular(wm: sl.Webmaster, hid: str, date_from: str, date_to: str, limit_total: int = 3000) -> list[dict[str, Any]]:
    out, offset = [], 0
    while offset < limit_total:
        params = [("order_by", "TOTAL_SHOWS"), ("date_from", date_from), ("date_to", date_to), ("offset", offset), ("limit", 500)]
        params += [("query_indicator", x) for x in ("TOTAL_SHOWS", "TOTAL_CLICKS", "AVG_SHOW_POSITION", "AVG_CLICK_POSITION")]
        j = await wm.get(f"/user/{await wm.uid()}/hosts/{hid}/search-queries/popular", params)
        qs = j.get("queries") or []
        out += qs
        offset += 500
        if not qs or offset >= int(j.get("count") or 0):
            break
        await asyncio.sleep(0.3)
    return out


async def sync_webmaster_stats(path: Path, pid: int) -> dict[str, Any]:
    """Раз в сутки: сводка сайта и популярные запросы за 7 последних полных дней."""
    with closing(seo.connect(path)) as c:
        p = c.execute("SELECT * FROM seo_projects WHERE id=?", (pid,)).fetchone()
        st = seo.get_settings(c, pid, reveal=True)
    wm = sl.Webmaster(st.get("wm_token") or "")
    hid = await wm.host_id(p["domain"])
    s = await wm_summary(wm, hid)
    d2 = (seo.now_msk().date() - timedelta(days=3))          # Вебмастер отдаёт данные с задержкой в пару дней
    d1 = d2 - timedelta(days=6)
    qs = await wm_popular(wm, hid, d1.isoformat(), d2.isoformat())
    with closing(seo.connect(path)) as c:
        c.execute("INSERT OR REPLACE INTO seo_wm_summary(project_id,date,sqi,searchable,excluded,problems) VALUES(?,?,?,?,?,?)",
                  (pid, seo.today(), s.get("sqi"), s.get("searchable_pages_count"), s.get("excluded_pages_count"),
                   json.dumps(s.get("site_problems") or {})))
        c.execute("DELETE FROM seo_wm_queries WHERE project_id=? AND date_from=? AND date_to=?", (pid, d1.isoformat(), d2.isoformat()))
        for q in qs:
            ind = q.get("indicators") or {}
            c.execute("INSERT OR REPLACE INTO seo_wm_queries VALUES(?,?,?,?,?,?,?,?)",
                      (pid, d1.isoformat(), d2.isoformat(), seo.norm_phrase(q.get("query_text")), ind.get("TOTAL_SHOWS"),
                       ind.get("TOTAL_CLICKS"), ind.get("AVG_SHOW_POSITION"), ind.get("AVG_CLICK_POSITION")))
        c.commit()
    return {"ok": True, "queries": len(qs), "sqi": s.get("sqi"), "period": [d1.isoformat(), d2.isoformat()]}


# ---------- Метрика ----------
def goal_ids(st: dict[str, Any]) -> list[int]:
    return [int(x) for x in str(st.get("metrika_goals") or "").replace(";", ",").split(",") if x.strip().isdigit()][:9]


async def metrika_phrases(token: str, counter: int, goals: list[int], date1: str, date2: str,
                          http: httpx.AsyncClient | None = None) -> dict[str, Any]:
    metrics = ["ym:s:visits"] + [f"ym:s:goal{g}reaches" for g in goals]
    params = {"ids": counter, "metrics": ",".join(metrics), "dimensions": "ym:s:lastSearchPhrase", "date1": date1, "date2": date2,
              "filters": f"ym:s:lastTrafficSourceName=='{SEARCH_SOURCE}'", "lang": "ru", "limit": 10000,
              "include_undefined": "true", "accuracy": "full"}
    cl = http or httpx.AsyncClient(timeout=60)
    try:
        r = await cl.get(METRIKA_URL, params=params, headers={"Authorization": f"OAuth {token}"})
    finally:
        if http is None:
            await cl.aclose()
    j = r.json() if r.headers.get("content-type", "").startswith("application/json") else {}
    if r.status_code >= 400:
        raise sl.WebmasterError(f"Метрика {r.status_code}: {(j.get('message') or r.text)[:200]}")
    rows = []
    for d in j.get("data") or []:
        name = (d.get("dimensions") or [{}])[0].get("name")
        m = d.get("metrics") or []
        rows.append({"phrase": seo.norm_phrase(name) if name else "", "visits": int(m[0] or 0) if m else 0,
                     "goals": {str(g): int(m[i + 1] or 0) for i, g in enumerate(goals) if i + 1 < len(m)}})
    return {"rows": rows, "totals": j.get("totals") or [], "sampled": j.get("sampled"),
            "contains_sensitive_data": j.get("contains_sensitive_data")}


def phrase_cluster(phrase: str, exact: dict[str, str], cl_lemmas: dict[str, set[str]]) -> str:
    """Фраза → кластер: точный ключ, иначе кластер с наибольшим числом общих значимых лемм (≥ 2 или все леммы фразы)."""
    if not phrase:
        return ""
    if phrase in exact:
        return exact[phrase]
    lem = sem.content_lemmas(phrase)
    best, score = "", 0
    for code, cl in cl_lemmas.items():
        s = len(lem & cl)
        if s > score:
            best, score = code, s
    return best if score >= min(2, len(lem)) and score else ""


async def sync_metrika(path: Path, pid: int, days: int = 28) -> dict[str, Any]:
    with closing(seo.connect(path)) as c:
        st = seo.get_settings(c, pid, reveal=True)
    if not st.get("metrika_token") or not str(st.get("metrika_counter") or "").isdigit():
        raise sl.WebmasterError("Не заданы токен и счётчик Метрики (Настройки SEO → Отчёты)")
    d2 = seo.now_msk().date() - timedelta(days=1)
    d1 = d2 - timedelta(days=days - 1)
    res = await metrika_phrases(st["metrika_token"], int(st["metrika_counter"]), goal_ids(st), d1.isoformat(), d2.isoformat())
    with closing(seo.connect(path)) as c:
        c.execute("DELETE FROM seo_metrika WHERE project_id=? AND date1=? AND date2=?", (pid, d1.isoformat(), d2.isoformat()))
        for r in res["rows"]:
            c.execute("INSERT OR REPLACE INTO seo_metrika VALUES(?,?,?,?,?,?)", (pid, d1.isoformat(), d2.isoformat(), r["phrase"],
                                                                                 r["visits"], json.dumps(r["goals"])))
        c.commit()
    return {"ok": True, "phrases": len(res["rows"]), "period": [d1.isoformat(), d2.isoformat()], "sampled": res["sampled"]}


def metrika_clusters(c: sqlite3.Connection, pid: int) -> dict[str, Any]:
    last = c.execute("SELECT date1, date2 FROM seo_metrika WHERE project_id=? ORDER BY date2 DESC, date1 LIMIT 1", (pid,)).fetchone()
    if not last:
        return {"period": None, "clusters": [], "phrases": [], "no_phrase_visits": 0}
    exact, cl_lemmas = {}, defaultdict(set)
    for k in c.execute("SELECT phrase, cluster FROM seo_keywords WHERE project_id=? AND cluster!=''", (pid,)):
        exact[k["phrase"]] = k["cluster"]
        cl_lemmas[k["cluster"]] |= sem.content_lemmas(k["phrase"])
    names = {r["code"]: r["name"] for r in c.execute("SELECT code, name FROM seo_clusters WHERE project_id=?", (pid,))}
    agg: dict[str, dict[str, Any]] = {}
    phrases, no_phrase = [], 0
    for r in c.execute("SELECT * FROM seo_metrika WHERE project_id=? AND date1=? AND date2=?", (pid, last["date1"], last["date2"])):
        g = json.loads(r["goals"] or "{}")
        if not r["phrase"]:
            no_phrase += r["visits"]
            continue
        code = phrase_cluster(r["phrase"], exact, cl_lemmas) or "—"
        a = agg.setdefault(code, {"cluster": code, "name": names.get(code, "без кластера" if code == "—" else ""), "visits": 0,
                                  "goals": Counter(), "phrases": 0})
        a["visits"] += r["visits"]
        a["goals"].update({k: v for k, v in g.items()})
        a["phrases"] += 1
        phrases.append({"phrase": r["phrase"], "cluster": code, "visits": r["visits"], "goals": g})
    out = sorted(({**a, "goals": dict(a["goals"]), "conversions": sum(a["goals"].values())} for a in agg.values()),
                 key=lambda x: (-x["conversions"], -x["visits"]))
    phrases.sort(key=lambda x: -x["visits"])
    return {"period": [last["date1"], last["date2"]], "clusters": out, "phrases": phrases[:300], "no_phrase_visits": no_phrase}


# ---------- дашборд ----------
def cluster_positions(c: sqlite3.Connection, pid: int, region: int, engine: str = "yandex") -> list[dict[str, Any]]:
    """Средняя позиция и доля ТОП-10 по кластерам ключей P1 — на последнюю и предыдущую дату."""
    p = c.execute("SELECT * FROM seo_projects WHERE id=?", (pid,)).fetchone()
    t = seo.positions_table(c, pid, engine, region, 2)
    names = {r["code"]: r["name"] for r in c.execute("SELECT code, name FROM seo_clusters WHERE project_id=?", (pid,))}
    by = defaultdict(list)
    for r in t["rows"]:
        if r["priority"] == "P1":
            by[r["cluster"] or "—"].append(r)
    out = []
    for code, rows in by.items():
        def stat(i: int) -> tuple[float | None, float]:
            vals = [r["positions"][i] for r in rows if len(r["positions"]) > i]
            got = [v for v in vals if v]
            return (round(sum(got) / len(got), 1) if got else None, round(100 * sum(1 for v in got if v <= 10) / len(rows), 1))
        last = stat(len(t["dates"]) - 1) if t["dates"] else (None, 0.0)
        prev = stat(len(t["dates"]) - 2) if len(t["dates"]) > 1 else (None, 0.0)
        out.append({"cluster": code, "name": names.get(code, ""), "keywords": len(rows), "avg_pos": last[0], "top10": last[1],
                    "avg_pos_prev": prev[0], "top10_prev": prev[1]})
    out.sort(key=lambda x: (-x["top10"], x["avg_pos"] or 999))
    return out


def dashboard(c: sqlite3.Connection, pid: int, region: int, engine: str = "yandex") -> dict[str, Any]:
    p = c.execute("SELECT * FROM seo_projects WHERE id=?", (pid,)).fetchone()
    st = seo.get_settings(c, pid)
    vis = seo.visibility_series(c, pid, engine, region, 60)
    ours = next((s for s in vis["series"] if s["domain"] == p["domain"]), None)
    comps = sorted((s for s in vis["series"] if s["domain"] != p["domain"]), key=lambda s: -s["last"]["weighted"])[:5]
    wm_sum = c.execute("SELECT * FROM seo_wm_summary WHERE project_id=? ORDER BY date DESC LIMIT 1", (pid,)).fetchone()
    weeks = [dict(r) for r in c.execute(
        "SELECT date_from, date_to, ROUND(SUM(shows)) shows, ROUND(SUM(clicks)) clicks, COUNT(*) queries FROM seo_wm_queries "
        "WHERE project_id=? GROUP BY date_from, date_to ORDER BY date_to", (pid,))]
    top_q = [dict(r) for r in c.execute(
        "SELECT query, shows, clicks, avg_show_pos FROM seo_wm_queries WHERE project_id=? AND date_to=(SELECT MAX(date_to) FROM seo_wm_queries "
        "WHERE project_id=?) ORDER BY shows DESC LIMIT 20", (pid, pid))]
    dom = p["domain"]
    cnt = lambda q, *a: c.execute(q, a).fetchone()[0]  # noqa: E731
    links = {"total": cnt("SELECT COUNT(*) FROM seo_backlinks WHERE project_id=? AND target_domain=?", pid, dom),
             "new_30d": cnt("SELECT COUNT(*) FROM seo_backlinks WHERE project_id=? AND target_domain=? AND first_seen>=date('now','-30 day')", pid, dom),
             "lost": cnt("SELECT COUNT(*) FROM seo_backlinks WHERE project_id=? AND target_domain=? AND status='lost'", pid, dom),
             "placements_live": cnt("SELECT COUNT(*) FROM seo_link_placements WHERE project_id=? AND status='live'", pid),
             "placements_lost": cnt("SELECT COUNT(*) FROM seo_link_placements WHERE project_id=? AND status IN ('lost','redirect')", pid)}
    spend = [dict(r) for r in c.execute(
        "SELECT api, ROUND(SUM(cost),2) cost FROM (SELECT s.provider api, s.cost cost, s.created_at FROM seo_snapshots s JOIN seo_keywords k "
        "ON k.id=s.keyword_id WHERE k.project_id=? UNION ALL SELECT api, cost, created_at FROM seo_api_calls WHERE project_id=?) "
        "WHERE created_at>=? GROUP BY api", (pid, pid, seo.now_msk().replace(day=1, hour=0, minute=0, second=0, microsecond=0).timestamp()))]
    return {"domain": dom, "region": region, "dates": vis["dates"],
            "visibility": {"ours": ours, "competitors": comps},
            "clusters_p1": cluster_positions(c, pid, region, engine),
            "webmaster": {"summary": dict(wm_sum) if wm_sum else None, "weeks": weeks, "top_queries": top_q,
                          "has_token": bool(st.get("wm_token"))},
            "metrika": metrika_clusters(c, pid), "links": links,
            "spend": {"month": seo.month_spent(c, pid), "budget": st["budget_rub"], "by_api": spend}}


# ---------- еженедельный отчёт ----------
def week_key(d: datetime | None = None) -> str:
    d = d or seo.now_msk()
    y, w, _ = d.isocalendar()
    return f"{y}-W{w:02d}"


def build_report(c: sqlite3.Connection, pid: int) -> tuple[str, dict[str, Any]]:
    p = c.execute("SELECT * FROM seo_projects WHERE id=?", (pid,)).fetchone()
    region = seo.regions_of(p)[0]
    d = dashboard(c, pid, region)
    t = seo.positions_table(c, pid, "yandex", region, 8)
    lines = [f"SEO · {p['name']} ({p['domain']}) · неделя {week_key()}"]
    o = (d["visibility"]["ours"] or {}).get("points") or []
    if o:
        first, last = o[0], o[-1]
        lines.append(f"Видимость: {last['weighted']} % (неделю назад {first['weighted']} %), ТОП-10 — {last['top10']} % ключей, "
                     f"ТОП-3 — {last['top3']} %")
    comps = d["visibility"]["competitors"]
    if comps:
        lines.append("Лидеры по видимости: " + ", ".join(f"{s['domain']} {s['last']['weighted']} %" for s in comps[:3]))
    if t["dates"] and len(t["dates"]) > 1:
        moves = []
        for r in t["rows"]:
            a, b = r["positions"][0], r["positions"][-1]
            if (a or b) and a != b:
                moves.append(((a or 101) - (b or 101), r["phrase"], a, b))
        up = sorted((m for m in moves if m[0] > 0), reverse=True)[:5]
        down = sorted(m for m in moves if m[0] < 0)[:5]
        if up:
            lines.append("Выросли: " + "; ".join(f"«{m[1]}» {m[2] or '—'}→{m[3]}" for m in up))
        if down:
            lines.append("Упали: " + "; ".join(f"«{m[1]}» {m[2]}→{m[3] or '—'}" for m in down))
    p1 = [x for x in d["clusters_p1"] if x["avg_pos"]]
    if p1:
        lines.append("P1 по кластерам: " + "; ".join(f"{x['cluster']} ср. {x['avg_pos']}, ТОП-10 {x['top10']} %" for x in p1[:6]))
    w = d["webmaster"]["weeks"]
    if w:
        lw = w[-1]
        lines.append(f"Вебмастер ({lw['date_from']}…{lw['date_to']}): показов {int(lw['shows'] or 0)}, кликов {int(lw['clicks'] or 0)}"
                     + (f" (неделей раньше {int(w[-2]['shows'] or 0)} / {int(w[-2]['clicks'] or 0)})" if len(w) > 1 else ""))
    l = d["links"]
    lines.append(f"Ссылки: всего {l['total']}, новых за 30 дней {l['new_30d']}, потеряно {l['lost']}; размещения: живых {l['placements_live']}, "
                 f"потеряно {l['placements_lost']}")
    m = d["metrika"]
    if m["clusters"]:
        lines.append("Метрика, кластеры с целями: " + "; ".join(f"{x['cluster']} — визитов {x['visits']}, целей {x['conversions']}"
                                                              for x in m["clusters"][:5]))
    from . import seo_insights as si    # этап 5: распределение, целевые страницы, конкуренты, ответы ИИ
    dist = si.distribution(c, pid, "yandex", region)
    if dist["date"]:
        cu = dist["cumulative"]
        lines.append(f"Распределение: ТОП-3 — {cu['top3']}, ТОП-10 — {cu['top10']}, ТОП-30 — {cu['top30']}, ТОП-100 — {cu['top100']} "
                     f"из {dist['total']} ключей; средняя позиция {dist['avg_pos'] or '—'}")
        d["distribution"] = {k: dist[k] for k in ("date", "total", "cumulative", "avg_pos", "buckets")}
    tg = si.target_report(c, pid, "yandex", region)["summary"]
    if tg.get("mismatch"):
        lines.append(f"Ранжируется не целевая страница: {tg['mismatch']} ключей (вкладка «Целевые страницы»)")
    sug = [r for r in si.competitor_suggestions(c, pid, "yandex", region)["rows"] if not r["is_competitor"]][:3]
    if sug:
        lines.append("Часто в ТОП-10 по нашим ключам, но не в конкурентах: " + ", ".join(f"{r['domain']} ({r['share']} %)" for r in sug))
    ai = si.ai_report(c, pid)
    if ai["checked"]:
        lines.append(f"Ответы ИИ (Яндекс): бренд упомянут в {ai['brand_share']} % ответов, наш сайт в источниках — {ai['ours_share']} %")
    lines.append(f"Расход API за месяц: {d['spend']['month']} ₽ из {d['spend']['budget'] or '∞'} ₽")
    return "\n".join(lines), d


def safe_color(v: str) -> str:
    return v if re.fullmatch(r"#[0-9a-fA-F]{3,8}", v or "") else "#2563eb"


def report_html(r: sqlite3.Row, p: sqlite3.Row, st: dict[str, Any] | None = None) -> str:
    """Печатная версия отчёта. White Label (17a): бренд агентства, логотип, цвет, контакты в подвале, без расхода API."""
    st = st or {}
    wl = bool(st.get("wl_enabled"))
    d = json.loads(r["data"] or "{}")
    e = html.escape
    color = safe_color(st.get("wl_color") or "") if wl else "#111"
    logo = st.get("wl_logo") or ""
    logo_html = f'<img src="{e(logo)}" alt="" style="max-height:48px;max-width:220px">' if wl and logo.startswith("https://") else ""
    brand = e(st.get("wl_brand") or "") if wl else ""
    footer = e(st.get("wl_footer") or "").replace("\n", "<br>") if wl else ""
    hide_spend = wl and st.get("wl_hide_spend", True)
    text_lines = [ln for ln in r["text"].split("\n")[1:] if not (hide_spend and ln.startswith("Расход API"))]
    dist = d.get("distribution") or {}
    dist_rows = "".join(f"<tr><td>{e(b['label'])}</td><td>{b['count']}</td></tr>" for b in dist.get("buckets", []))
    rows = "".join(f"<tr><td>{e(x['cluster'])}</td><td>{e(x['name'])}</td><td>{x['keywords']}</td><td>{x['avg_pos'] or '—'}</td>"
                   f"<td>{x['top10']} %</td></tr>" for x in d.get("clusters_p1", []))
    vis = (d.get("visibility") or {}).get("ours") or {}
    comp = "".join(f"<tr><td>{e(s['domain'])}</td><td>{s['last']['weighted']} %</td><td>{s['last']['top10']} %</td></tr>"
                   for s in (d.get("visibility") or {}).get("competitors", []))
    q = "".join(f"<tr><td>{e(x['query'])}</td><td>{int(x['shows'] or 0)}</td><td>{int(x['clicks'] or 0)}</td><td>{x['avg_show_pos'] or '—'}</td></tr>"
                for x in (d.get("webmaster") or {}).get("top_queries", []))
    body = "".join(f"<p>{e(line)}</p>" for line in text_lines)
    head = f'<div style="display:flex;align-items:center;gap:16px;border-bottom:3px solid {color};padding-bottom:12px">{logo_html}' \
           f'<div>{f"<div class=m>{brand}</div>" if brand else ""}<h1 style="margin:0">SEO-отчёт · {e(p["name"])} · {e(p["domain"])}</h1></div></div>'
    return f"""<!doctype html><html lang="ru"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="robots" content="noindex,nofollow"><title>SEO-отчёт {e(p['domain'])} {e(r['week'])}</title>
<style>body{{font:14px/1.5 -apple-system,Segoe UI,Roboto,sans-serif;max-width:900px;margin:32px auto;padding:0 16px;color:#111}}
h1{{font-size:22px}}h2{{font-size:16px;margin-top:28px;color:{color}}}table{{border-collapse:collapse;width:100%;margin-top:8px}}
td,th{{border:1px solid #ddd;padding:6px 8px;text-align:left;font-size:13px}}th{{background:#f4f4f4}}.m{{color:#666;font-size:12px}}
footer{{margin-top:36px;padding-top:12px;border-top:1px solid #ddd;color:#555;font-size:12px}}
@media print{{body{{margin:0}}}}</style></head><body>
{head}<p class="m">Неделя {e(r['week'])}, сформирован {datetime.fromtimestamp(r['created_at'], seo.MSK).strftime('%d.%m.%Y %H:%M')} МСК.
Чтобы сохранить в PDF — «Печать» → «Сохранить как PDF».</p>{body}
<h2>Видимость: мы и лидеры</h2><table><tr><th>Домен</th><th>Видимость</th><th>ТОП-10</th></tr>
<tr><td><b>{e(p['domain'])}</b></td><td>{(vis.get('last') or {}).get('weighted', '—')} %</td><td>{(vis.get('last') or {}).get('top10', '—')} %</td></tr>{comp}</table>
{f'<h2>Распределение позиций</h2><table><tr><th>Позиции</th><th>Ключей</th></tr>{dist_rows}</table>' if dist_rows else ''}
<h2>Ключи P1 по кластерам</h2><table><tr><th>Кластер</th><th>Название</th><th>Ключей</th><th>Ср. позиция</th><th>ТОП-10</th></tr>{rows or '<tr><td colspan=5>нет данных</td></tr>'}</table>
<h2>Поисковые запросы в Вебмастере</h2><table><tr><th>Запрос</th><th>Показы</th><th>Клики</th><th>Ср. позиция</th></tr>{q or '<tr><td colspan=4>нет данных</td></tr>'}</table>
{f'<footer>{footer}</footer>' if footer else ''}
</body></html>"""


async def make_weekly(path: Path, pid: int, notify: Callable | None = None, force: bool = False) -> dict[str, Any]:
    wk = week_key()
    with closing(seo.connect(path)) as c:
        if not force and c.execute("SELECT 1 FROM seo_reports WHERE project_id=? AND week=?", (pid, wk)).fetchone():
            return {"ok": True, "skipped": True}
        text, data = build_report(c, pid)
        st = seo.get_settings(c, pid, reveal=True)
        p = c.execute("SELECT * FROM seo_projects WHERE id=?", (pid,)).fetchone()
        c.execute("INSERT INTO seo_reports(project_id,week,created_at,text,data) VALUES(?,?,?,?,?) ON CONFLICT(project_id,week) "
                  "DO UPDATE SET created_at=excluded.created_at, text=excluded.text, data=excluded.data",
                  (pid, wk, time.time(), text, json.dumps(data, ensure_ascii=False, default=str)))
        rid = c.execute("SELECT id FROM seo_reports WHERE project_id=? AND week=?", (pid, wk)).fetchone()[0]
        c.commit()
    sent = []
    if st.get("tg_bot_token") and st.get("tg_chat"):
        try:
            await seo.send_telegram(st["tg_bot_token"], st["tg_chat"], text + "\n\nПолный отчёт — ЛК → SEO → Отчёты")
            sent.append("telegram")
        except Exception as exc:  # noqa: BLE001
            print(f"[seo] отчёт в telegram: {exc}", flush=True)
    if st.get("wl_client_tg") and st.get("tg_bot_token"):   # White Label: клиенту — ссылка на отчёт в его чат
        try:
            with closing(seo.connect(path)) as c:
                tok = c.execute("SELECT share FROM seo_reports WHERE id=?", (rid,)).fetchone()[0] or secrets.token_urlsafe(24)
                c.execute("UPDATE seo_reports SET share=? WHERE id=?", (tok, rid))
                c.commit()
            brand = st.get("wl_brand") or "SEO"
            await seo.send_telegram(st["tg_bot_token"], st["wl_client_tg"],
                                    f"{brand}: недельный отчёт по {p['domain']} ({wk})\n{st.get('public_base', '').rstrip('/')}/api/v1/seo/public/reports/{tok}")
            sent.append("клиенту")
        except Exception as exc:  # noqa: BLE001
            print(f"[seo] отчёт клиенту: {exc}", flush=True)
    if notify and p["created_by"]:
        try:
            notify(int(p["created_by"]), f"SEO: недельный отчёт {p['domain']}", text.split("\n")[1] if "\n" in text else text, "#/seo-reports")
            sent.append("лк")
        except Exception:  # noqa: BLE001
            pass
    with closing(seo.connect(path)) as c:
        c.execute("UPDATE seo_reports SET sent=? WHERE id=?", (",".join(sent), rid))
        c.commit()
    return {"ok": True, "id": rid, "sent": sent}


async def daily(path: Path, pid: int, notify: Callable | None = None) -> None:
    """Раз в сутки (с 07:00 МСК): Вебмастер (сводка + запросы), Метрика; в день отчёта — недельный отчёт."""
    with closing(seo.connect(path)) as c:
        if c.execute("SELECT 1 FROM seo_tasks WHERE project_id=? AND kind='reports_daily' AND date=?", (pid, seo.today())).fetchone():
            return
        task = sem._task(c, pid, "reports_daily", "ежедневно: Вебмастер, Метрика, отчёт")
    notes = []
    try:   # токен Яндекс ID из ЛК — продлить заранее
        from . import seo_oauth
        if await seo_oauth.refresh_if_needed(path, pid):
            notes.append("токен Яндекс ID продлён")
    except Exception as exc:  # noqa: BLE001
        notes.append(f"продление токена: {str(exc)[:150]}")
    with closing(seo.connect(path)) as c:
        st = seo.get_settings(c, pid, reveal=True)
    if st.get("wm_token"):
        try:
            r = await sync_webmaster_stats(path, pid)
            notes.append(f"Вебмастер: запросов {r['queries']}, ИКС {r['sqi']}")
        except (sl.WebmasterError, httpx.HTTPError) as exc:
            notes.append(f"Вебмастер: {str(exc)[:150]}")
    if st.get("metrika_token") and str(st.get("metrika_counter") or "").isdigit():
        try:
            r = await sync_metrika(path, pid)
            notes.append(f"Метрика: фраз {r['phrases']}")
        except (sl.WebmasterError, httpx.HTTPError, ValueError) as exc:
            notes.append(f"Метрика: {str(exc)[:150]}")
    if st.get("report_enabled") and seo.now_msk().weekday() == int(st.get("report_weekday") or 0) \
            and seo.now_msk().hour >= int(st.get("report_hour") or 9):
        try:   # этап 5: автоконкуренты и ответы ИИ — раз в неделю, по настройкам
            from . import seo_insights
            notes += await seo_insights.weekly(path, pid)
        except Exception as exc:  # noqa: BLE001
            notes.append(f"еженедельное: {str(exc)[:150]}")
        r = await make_weekly(path, pid, notify)
        if r.get("skipped"):
            notes.append("недельный отчёт уже был")
        else:
            notes.append("недельный отчёт: " + (", ".join(r.get("sent") or []) or "сформирован, отправить некуда"))
    with closing(seo.connect(path)) as c:
        sem._finish(c, task, 0, 0, 0, "; ".join(notes) or "нечего делать: нет токенов Вебмастера и Метрики")


# ---------- API ----------
def register(router: APIRouter, path: Path, principal_dep: Callable, user: Callable, editor: Callable, proj: Callable,
             notify: Callable | None = None) -> None:
    init_reports(path)

    def need_user(principal: dict = Depends(principal_dep)) -> dict:
        user(principal)
        return principal

    def need_editor(principal: dict = Depends(principal_dep)) -> dict:
        editor(principal)
        return principal

    @router.get("/projects/{pid}/dashboard")
    def get_dashboard(pid: int, region: int = 0, principal: dict = Depends(need_user)):
        with closing(seo.connect(path)) as c:
            p = proj(c, pid)
            return dashboard(c, pid, region or seo.regions_of(p)[0])

    @router.get("/projects/{pid}/metrika")
    def get_metrika(pid: int, principal: dict = Depends(need_user)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
            return metrika_clusters(c, pid)

    @router.post("/projects/{pid}/reports/sync")
    async def sync_now(pid: int, principal: dict = Depends(need_editor)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
            st = seo.get_settings(c, pid, reveal=True)
        out: dict[str, Any] = {}
        if st.get("wm_token"):
            try:
                out["webmaster"] = await sync_webmaster_stats(path, pid)
            except (sl.WebmasterError, httpx.HTTPError) as exc:
                out["webmaster"] = {"ok": False, "error": str(exc)}
        if st.get("metrika_token"):
            try:
                out["metrika"] = await sync_metrika(path, pid)
            except (sl.WebmasterError, httpx.HTTPError, ValueError) as exc:
                out["metrika"] = {"ok": False, "error": str(exc)}
        if not out:
            raise HTTPException(status_code=422, detail="Нет токенов Вебмастера и Метрики — добавьте их в Настройках SEO")
        return out

    @router.get("/projects/{pid}/reports")
    def list_reports(pid: int, principal: dict = Depends(need_user)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
            return {"items": [dict(r) for r in c.execute("SELECT id, week, created_at, text, sent, share FROM seo_reports WHERE project_id=? "
                                                         "ORDER BY id DESC LIMIT 52", (pid,))]}

    @router.post("/projects/{pid}/reports")
    async def report_now(pid: int, principal: dict = Depends(need_editor)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
        return await make_weekly(path, pid, notify, force=True)

    @router.get("/projects/{pid}/reports/{rid}/html")
    def report_page(pid: int, rid: int, principal: dict = Depends(need_user)):
        with closing(seo.connect(path)) as c:
            p = proj(c, pid)
            r = c.execute("SELECT * FROM seo_reports WHERE id=? AND project_id=?", (rid, pid)).fetchone()
            if not r:
                raise HTTPException(status_code=404, detail="Отчёт не найден")
            return HTMLResponse(report_html(r, p, seo.get_settings(c, pid)))

    @router.post("/projects/{pid}/reports/{rid}/share")
    def share_report(pid: int, rid: int, principal: dict = Depends(need_editor)):
        """Публичная ссылка на отчёт для клиента (White Label): открывается без входа, отключается кнопкой."""
        with closing(seo.connect(path)) as c:
            proj(c, pid)
            r = c.execute("SELECT * FROM seo_reports WHERE id=? AND project_id=?", (rid, pid)).fetchone()
            if not r:
                raise HTTPException(status_code=404, detail="Отчёт не найден")
            token = r["share"] or secrets.token_urlsafe(24)
            c.execute("UPDATE seo_reports SET share=? WHERE id=?", (token, rid))
            c.commit()
        return {"token": token, "path": f"/api/v1/seo/public/reports/{token}"}

    @router.delete("/projects/{pid}/reports/{rid}/share")
    def unshare_report(pid: int, rid: int, principal: dict = Depends(need_editor)):
        with closing(seo.connect(path)) as c:
            c.execute("UPDATE seo_reports SET share=NULL WHERE id=? AND project_id=?", (rid, pid))
            c.commit()
        return {"ok": True}

    @router.get("/public/reports/{token}")
    def public_report(token: str):
        if not re.fullmatch(r"[A-Za-z0-9_\-]{20,64}", token or ""):
            raise HTTPException(status_code=404, detail="Отчёт не найден")
        with closing(seo.connect(path)) as c:
            r = c.execute("SELECT * FROM seo_reports WHERE share=?", (token,)).fetchone()
            if not r:
                raise HTTPException(status_code=404, detail="Отчёт не найден или ссылка отключена")
            p = c.execute("SELECT * FROM seo_projects WHERE id=?", (r["project_id"],)).fetchone()
            st = seo.get_settings(c, r["project_id"])
            st.setdefault("wl_hide_spend", True)
            if not st.get("wl_enabled"):           # без White Label клиенту всё равно не показываем расход API
                st = {**st, "wl_enabled": True, "wl_brand": "", "wl_logo": "", "wl_footer": "", "wl_color": "#111111", "wl_hide_spend": True}
            return HTMLResponse(report_html(r, p, st), headers={"X-Robots-Tag": "noindex, nofollow", "Referrer-Policy": "no-referrer"})
