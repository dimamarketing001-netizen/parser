"""SEO, этап 4: Метрика (фразы → кластеры), Вебмастер (сводка, запросы), дашборд, недельный отчёт."""
import asyncio
import json
import time
from contextlib import closing

import httpx

import test_seo as T
from app import seo, seo_reports as sr, seo_links as sl, seo_semantics as sem

client, ADMIN, VIEWER, SEO_DB = T.client, T.ADMIN, T.VIEWER, T.SEO_DB


def test_metrika_parse_and_phrase_cluster():
    captured = {}

    def handler(req: httpx.Request) -> httpx.Response:
        captured["params"] = dict(req.url.params)
        captured["auth"] = req.headers["authorization"]
        return httpx.Response(200, json={"data": [
            {"dimensions": [{"name": "Колесо фортуны для сайта"}], "metrics": [10, 2, 1]},
            {"dimensions": [{"name": None}], "metrics": [50, 0, 3]}], "totals": [60, 2, 4], "sampled": False})

    async def run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as cl:
            return await sr.metrika_phrases("tok", 114782287, [711662124, 711663324], "2026-11-01", "2026-11-28", cl)
    res = asyncio.run(run())
    assert captured["auth"] == "OAuth tok" and captured["params"]["dimensions"] == "ym:s:lastSearchPhrase"
    assert captured["params"]["metrics"] == "ym:s:visits,ym:s:goal711662124reaches,ym:s:goal711663324reaches"
    assert "Переходы из поисковых систем" in captured["params"]["filters"]
    assert res["rows"][0] == {"phrase": "колесо фортуны для сайта", "visits": 10, "goals": {"711662124": 2, "711663324": 1}}
    assert res["rows"][1]["phrase"] == ""
    exact = {"колесо фортуны для сайта": "K01"}
    lem = {"K01": sem.content_lemmas("колесо фортуны для сайта"), "C04": sem.content_lemmas("уведомление о cookie для сайта")}
    assert sr.phrase_cluster("колесо фортуны для сайта", exact, lem) == "K01"
    assert sr.phrase_cluster("виджет колеса фортуны", exact, lem) == "K01"           # 2 общие леммы
    assert sr.phrase_cluster("cookie уведомление", exact, lem) == "C04"
    assert sr.phrase_cluster("купить диван", exact, lem) == ""


def test_dashboard_report_and_webmaster(monkeypatch):
    pid = T._project("rep", "rep-test.ru")
    client.post(f"/api/v1/seo/projects/{pid}/competitors", headers=ADMIN, json={"domain": "comp.ru"})
    with closing(seo.connect(SEO_DB)) as c:
        c.execute("INSERT INTO seo_clusters(project_id,code,name,url,priority) VALUES(?,?,?,?,?)", (pid, "K01", "Колесо", "/w/", "P1"))
        kid = c.execute("INSERT INTO seo_keywords(project_id,phrase,cluster,priority,freq_exact,created_at) VALUES(?,?,?,?,?,?)",
                        (pid, "колесо фортуны для сайта", "K01", "P1", 8, time.time())).lastrowid
        for d, pos in (("2026-11-25", 15), ("2026-12-01", 7)):
            c.execute("INSERT INTO seo_positions(keyword_id,domain,date,engine,region,position,url) VALUES(?,?,?,?,?,?,?)",
                      (kid, "rep-test.ru", d, "yandex", 213, pos, "https://rep-test.ru/w/"))
            c.execute("INSERT INTO seo_positions(keyword_id,domain,date,engine,region,position,url) VALUES(?,?,?,?,?,?,?)",
                      (kid, "comp.ru", d, "yandex", 213, 1, "https://comp.ru/"))
        c.execute("INSERT INTO seo_metrika VALUES(?,?,?,?,?,?)", (pid, "2026-11-01", "2026-11-28", "колесо фортуны для сайта", 12, json.dumps({"1": 3})))
        c.execute("INSERT INTO seo_metrika VALUES(?,?,?,?,?,?)", (pid, "2026-11-01", "2026-11-28", "", 40, json.dumps({"1": 1})))
        c.commit()
    client.put(f"/api/v1/seo/projects/{pid}/settings", headers=ADMIN, json={"wm_token": "y0_test_token_0001"})

    class FakeWM:
        def __init__(self, token):
            pass

        async def host_id(self, d):
            return "https:rep-test.ru:443"

        async def get(self, path, params=None):
            if path.endswith("/summary"):
                return {"sqi": 10, "searchable_pages_count": 7, "excluded_pages_count": 60, "site_problems": {"CRITICAL": 1}}
            return {"queries": [{"query_text": "Колесо фортуны", "indicators": {"TOTAL_SHOWS": 120, "TOTAL_CLICKS": 4, "AVG_SHOW_POSITION": 14.2}}],
                    "count": 1}

        async def uid(self):
            return 1
    monkeypatch.setattr(sl, "Webmaster", FakeWM)
    r = asyncio.run(sr.sync_webmaster_stats(SEO_DB, pid))
    assert r["queries"] == 1 and r["sqi"] == 10
    d = client.get(f"/api/v1/seo/projects/{pid}/dashboard", headers=VIEWER).json()
    assert d["clusters_p1"][0] == {"cluster": "K01", "name": "Колесо", "keywords": 1, "avg_pos": 7.0, "top10": 100.0,
                                   "avg_pos_prev": 15.0, "top10_prev": 0.0}
    assert d["visibility"]["competitors"][0]["domain"] == "comp.ru"
    assert d["webmaster"]["summary"]["searchable"] == 7 and d["webmaster"]["weeks"][0]["shows"] == 120
    m = d["metrika"]
    assert m["no_phrase_visits"] == 40 and m["clusters"][0]["cluster"] == "K01" and m["clusters"][0]["conversions"] == 3
    sent = []

    async def fake_tg(tok, chat, text):
        sent.append(text)
    monkeypatch.setattr(seo, "send_telegram", fake_tg)
    client.put(f"/api/v1/seo/projects/{pid}/settings", headers=ADMIN, json={"tg_bot_token": "1:a", "tg_chat": "@c"})
    rep = client.post(f"/api/v1/seo/projects/{pid}/reports", headers=ADMIN).json()
    assert rep["ok"] and "telegram" in rep["sent"]
    assert "«колесо фортуны для сайта» 15→7" in sent[0] and "K01 ср. 7.0, ТОП-10 100.0 %" in sent[0] and "показов 120" in sent[0]
    lst = client.get(f"/api/v1/seo/projects/{pid}/reports", headers=VIEWER).json()["items"]
    h = client.get(f"/api/v1/seo/projects/{pid}/reports/{lst[0]['id']}/html", headers=VIEWER)
    assert h.status_code == 200 and "SEO-отчёт" in h.text and "колесо фортуны" in h.text.lower()
    assert client.post(f"/api/v1/seo/projects/{pid}/reports", headers=VIEWER).status_code == 403
