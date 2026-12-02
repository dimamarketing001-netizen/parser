"""SEO, этап 5: распределение, сравнение дат, целевые страницы, волатильность, KD/интент/гео, конкуренты, сезонность,
прогноз и задачи, ответы ИИ, техаудит, мониторинг изменений, переобход, доверие к донорам, White Label."""
import asyncio
import functools
import json
import time
from contextlib import closing

import httpx

import test_seo as T
from app import seo, seo_audit as sa, seo_insights as si, seo_links as sl, seo_providers as sp, seo_reports as sr

client, ADMIN, VIEWER, SEO_DB = T.client, T.ADMIN, T.VIEWER, T.SEO_DB


def _snap(c, kid, date, urls, region=213, engine="yandex", titles=None):
    sid = c.execute("INSERT INTO seo_snapshots(keyword_id,date,engine,region,device,provider,status,created_at) "
                    "VALUES(?,?,?,?,'desktop','test','done',?)", (kid, date, engine, region, time.time())).lastrowid
    seo.save_result(c, sid, sp.SerpResult(items=[sp.SerpItem(position=i, url=u, domain=sp.norm_host(u),
                                                             title=(titles or {}).get(u, "")) for i, u in enumerate(urls, 1)]))


def _kw(c, pid, phrase, freq=0, cluster="", target="", priority="P2", tags="[]"):
    return c.execute("INSERT INTO seo_keywords(project_id,phrase,freq_exact,kind,cluster,target_url,priority,tags,created_at) "
                     "VALUES(?,?,?,'track',?,?,?,?,?)", (pid, phrase, freq, cluster, target, priority, tags, time.time())).lastrowid


def _setup():
    pid = T._project("insights", "my-site.ru")
    client.post(f"/api/v1/seo/projects/{pid}/competitors", headers=ADMIN, json={"domain": "rival.ru"})
    other = [f"https://o{i}.ru/" for i in range(1, 9)]
    with closing(seo.connect(SEO_DB)) as c:
        c.execute("INSERT INTO seo_clusters(project_id,code,name,url,priority) VALUES(?,?,?,?,?)", (pid, "K1", "Колесо", "https://my-site.ru/wheel/", "P1"))
        k1 = _kw(c, pid, "колесо фортуны", 1000, "K1", "", "P1", '["бренд"]')
        k2 = _kw(c, pid, "колесо фортуны цена", 200, "K1", "https://my-site.ru/wheel/", "P1")
        k3 = _kw(c, pid, "что такое колесо фортуны", 50, "K2")
        # день 1: мы на 5 и 2, по k3 — нет
        _snap(c, k1, "2026-11-30", other[:4] + ["https://my-site.ru/wheel/", "https://rival.ru/", "https://avito.ru/x"] + other[4:7],
              titles={"https://rival.ru/": "Купить колесо — цена"})
        _snap(c, k2, "2026-11-30", ["https://rival.ru/price", "https://my-site.ru/blog/"] + other[:8],
              titles={"https://rival.ru/price": "Цена тарифа", "https://o1.ru/": "Тарифы и цены"})
        _snap(c, k3, "2026-11-30", ["https://ru.wikipedia.org/wiki/x", "https://habr.com/a"] + other[:8])
        # день 2: рост k1 до 2, k2 вышел из ТОП-10, k3 без изменений; выдача по k1 сильно перемешана
        _snap(c, k1, "2026-12-01", ["https://rival.ru/", "https://my-site.ru/wheel/"] + [f"https://n{i}.ru/" for i in range(8)])
        _snap(c, k2, "2026-12-01", ["https://rival.ru/price"] + other[:8] + ["https://x.ru/"])
        _snap(c, k3, "2026-12-01", ["https://ru.wikipedia.org/wiki/x", "https://habr.com/a"] + other[:8],
              titles={u: "Что такое колесо фортуны — статья" for u in other[:4]})
        # регион 2 для гео: k1 почти та же выдача, k2 другая
        _snap(c, k1, "2026-12-01", ["https://rival.ru/", "https://my-site.ru/wheel/"] + [f"https://n{i}.ru/" for i in range(8)], region=225)
        _snap(c, k2, "2026-12-01", [f"https://z{i}.ru/" for i in range(10)], region=225)
        c.commit()
    return pid, k1, k2, k3


def test_distribution_compare_targets_volatility_queries():
    pid, k1, k2, k3 = _setup()
    with closing(seo.connect(SEO_DB)) as c:
        d = si.distribution(c, pid, "yandex", 213)
        assert d["date"] == "2026-12-01" and d["cumulative"]["top3"] == 1 and d["cumulative"]["top10"] == 1 and d["avg_pos"] == 2
        assert d["buckets"][-1]["count"] == 2 and {x["tag"] for x in d["tags"]} >= {"бренд", "P:P1"}
        assert next(x for x in d["clusters"] if x["cluster"] == "K1")["keywords"] == 2
        cmp = si.compare(c, pid, "yandex", 213)
        assert (cmp["d1"], cmp["d2"]) == ("2026-11-30", "2026-12-01")
        by = {r["id"]: r for r in cmp["rows"]}
        assert by[k1]["status"] == "up" and by[k1]["delta"] == 3 and by[k2]["status"] == "lost"
        assert cmp["summary"]["top10_out"] == 1
        t = si.target_report(c, pid, "yandex", 213)
        st = {r["id"]: r["status"] for r in t["rows"]}
        assert st[k1] == "match" and st[k2] == "not_ranked" and st[k3] == "no_target"   # k1 — URL кластера
        v = si.volatility(c, pid, "yandex", 213)
        assert len(v["points"]) == 1 and v["points"][0]["keywords"] == 3 and v["points"][0]["score"] > 2
        q = si.query_props(c, pid, "yandex", 213)
        rows = {r["id"]: r for r in q["rows"]}
        assert rows[k3]["intent"] == "информационный" and rows[k2]["geo"] == "геозависимый" and rows[k1]["geo"] == "геонезависимый"
        assert 0 <= rows[k1]["kd"] <= 100 and rows[k1]["competitors_top10"] == 1
        sug = si.competitor_suggestions(c, pid, "yandex", 213)
        dom = {r["domain"]: r for r in sug["rows"]}
        assert dom["rival.ru"]["is_competitor"] and "my-site.ru" not in dom
        assert any(x["domain"] == "wikipedia.org" for x in sug["portals"])
        f = si.forecast(c, pid, "yandex", 213)
        assert f["rows"][0]["gain"] >= 0 and f["total"]["potential"] >= f["total"]["now"]
    r = client.get(f"/api/v1/seo/projects/{pid}/insights/compare?d1=2026-11-30&d2=2026-12-01", headers=VIEWER)
    assert r.status_code == 200 and r.json()["summary"]["up"] == 1
    for ep in ("distribution", "targets", "volatility", "queries", "competitors", "season", "forecast"):
        assert client.get(f"/api/v1/seo/projects/{pid}/insights/{ep}", headers=VIEWER).status_code == 200, ep
    # задачи команды: предложить из данных, без дублей, CRUD, права
    assert client.post(f"/api/v1/seo/projects/{pid}/team-tasks/suggest", headers=VIEWER).status_code == 403
    n = client.post(f"/api/v1/seo/projects/{pid}/team-tasks/suggest", headers=ADMIN).json()["added"]
    assert n >= 1 and client.post(f"/api/v1/seo/projects/{pid}/team-tasks/suggest", headers=ADMIN).json()["added"] == 0
    t = client.post(f"/api/v1/seo/projects/{pid}/team-tasks", headers=ADMIN, json={"title": "Написать ТЗ", "cluster": "K1"}).json()
    assert client.put(f"/api/v1/seo/projects/{pid}/team-tasks/{t['id']}", headers=ADMIN,
                      json={"title": "Написать ТЗ", "cluster": "K1", "status": "doing", "assignee": "Рома"}).status_code == 200
    items = client.get(f"/api/v1/seo/projects/{pid}/team-tasks", headers=VIEWER).json()["items"]
    assert items[0]["status"] == "doing"
    # автоконкуренты: rival уже есть, o1.ru в ТОП-10 по 2 из 3 ключей (67 %) — добавится
    with closing(seo.connect(SEO_DB)) as c:
        added = si.auto_add_competitors(c, pid)
        assert "o1.ru" in added and "rival.ru" not in added


def test_seasonality(monkeypatch):
    pid, k1, *_ = _setup()
    calls = []

    async def fake_post(self, url, body):
        calls.append(body)
        assert url == si.WORDSTAT_DYN_URL and body["period"] == "PERIOD_MONTHLY" and body["fromDate"].endswith("T00:00:00Z")
        res = []
        for i in range(24):
            y, m = 2024 + (i // 12), i % 12 + 1
            res.append({"date": f"{y}-{m:02d}-01T00:00:00Z", "count": str(3000 if m in (11, 12) else 1000), "share": "0.0001"})
        return {"results": res}
    monkeypatch.setattr(sp.YandexCloudSearch, "_post", fake_post)
    with closing(seo.connect(SEO_DB)) as c:
        seo.put_settings(c, pid, {"yc_folder_id": "f", "yc_api_key": "k"})
        c.commit()
    r = asyncio.run(si.run_seasonality(SEO_DB, pid, [k1]))
    assert r["ok"] and r["done"] == 1 and len(calls) == 1
    with closing(seo.connect(SEO_DB)) as c:
        rep = si.season_report(c, pid)
        row = rep["rows"][0]
        assert row["seasonal"] and row["peak_month"] in (11, 12) and row["low_month"] not in (11, 12) and len(rep["months"]) == 24
        assert si.season_index(c, pid)[k1]["seasonal"]
    a, b = si.season_range(__import__("datetime").date(2026, 12, 2))
    assert a == "2024-12-01T00:00:00Z" and b == "2026-11-30T23:59:59Z"


def test_ai_visibility(monkeypatch):
    pid, *_ = _setup()
    with closing(seo.connect(SEO_DB)) as c:
        seo.put_settings(c, pid, {"yc_folder_id": "f", "yc_api_key": "k", "ai_prompts_max": 2})
        c.commit()
    answers = iter([{"message": {"role": "ROLE_ASSISTANT", "content": "Лучший конструктор — My-site и Rival."},
                     "sources": [{"url": "https://my-site.ru/wheel/", "title": "x", "used": True}, {"url": "https://rival.ru/", "used": True}]},
                    [{"result": {"message": {"content": "Есть разные сервисы."}, "sources": [{"url": "https://o1.ru/", "used": True}]}}]])

    async def fake_post(self, url, json=None, headers=None, **kw):
        assert url == si.GEN_SEARCH_URL and json["messages"][0]["role"] == "ROLE_USER"
        return httpx.Response(200, json=next(answers), request=httpx.Request("POST", url))
    monkeypatch.setattr(httpx.AsyncClient, "post", fake_post)
    r = asyncio.run(si.run_ai_check(SEO_DB, pid))
    assert r["done"] == 2 and r["cost"] == round(2 * 5.08, 2)
    with closing(seo.connect(SEO_DB)) as c:
        rep = si.ai_report(c, pid)
    assert rep["checked"] == 2 and rep["brand_share"] == 50 and rep["ours_share"] == 50 and rep["competitors"][0][0] == "rival.ru"
    assert si.parse_gen({"result": {"message": {"content": "a"}}})["answer"] == "a"


SITE = {
    "/robots.txt": (200, "text/plain", "User-agent: *\nDisallow: /private/\nSitemap: https://audit-site.ru/sitemap.xml\n"),
    "/sitemap.xml": (200, "application/xml", '<?xml version="1.0"?><urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
                     "<url><loc>https://audit-site.ru/</loc></url><url><loc>https://audit-site.ru/a</loc></url>"
                     "<url><loc>https://audit-site.ru/private/x</loc></url><url><loc>https://audit-site.ru/gone</loc></url>"
                     "<url><loc>https://audit-site.ru/lonely</loc></url></urlset>"),
    "/": (200, "text/html", "<html><head><title>Главная страница сайта</title><meta name=description content='Описание'></head>"
          "<body><h1>Главная</h1><a href='/a'>A</a><a href='/b'>B</a><a href='/old'>old</a><img src='x.png'>" + "слово " * 200 + "</body></html>"),
    "/a": (200, "text/html", "<html><head><title>Страница А</title></head><body><h1>A</h1><h1>A2</h1>" + "текст " * 50 + "</body></html>"),
    "/b": (200, "text/html", "<html><head><title>Страница А</title><meta name=robots content='noindex'></head><body>" + "x " * 300 + "</body></html>"),
    "/old": (301, "text/html", "/a"),
    "/lonely": (200, "text/html", "<html><head><title>Одинокая страница</title><meta name=description content='d'></head><body><h1>L</h1>" + "слово " * 200 + "</body></html>"),
}


def _site_transport(site: dict):
    def handler(req: httpx.Request) -> httpx.Response:
        host, path = req.url.host, req.url.path
        if req.url.scheme == "http" or host.startswith("www."):
            return httpx.Response(301, headers={"location": "https://audit-site.ru" + path})
        if host != "audit-site.ru":
            return httpx.Response(404)
        if path not in site:
            return httpx.Response(404, text="nf", headers={"content-type": "text/html"})
        code, ctype, body = site[path]
        if code in (301, 302):
            return httpx.Response(code, headers={"location": body})
        return httpx.Response(code, text=body, headers={"content-type": ctype})
    return httpx.MockTransport(handler)


def test_audit_changes_recrawl(monkeypatch):
    site = dict(SITE)
    real = httpx.AsyncClient
    monkeypatch.setattr(httpx, "AsyncClient", lambda *a, **kw: real(*a, transport=_site_transport(site), **kw))
    pid = T._project("audit", "audit-site.ru")
    r = asyncio.run(sa.run_audit(SEO_DB, pid, 50))
    assert r["ok"]
    with closing(seo.connect(SEO_DB)) as c:
        rep = sa.audit_report(c, pid)
    pages = {p["url"].replace("https://audit-site.ru", ""): p for p in rep["pages"]}
    assert "dup_title" in pages["/a"]["issues"] and "multi_h1" in pages["/a"]["issues"] and "no_description" in pages["/a"]["issues"]
    assert "noindex" in pages["/b"]["issues"] and "not_in_sitemap" not in pages["/b"]["issues"]   # noindex и не должна быть в sitemap
    assert pages["/private/x"]["blocked"] and "blocked_in_sitemap" in pages["/private/x"]["issues"]
    assert "http_error" in pages["/gone"]["issues"] and "bad_in_sitemap" in pages["/gone"]["issues"]
    assert "redirect" in pages["/old"]["issues"] and "orphan" in pages["/lonely"]["issues"]
    assert "img_alt" in pages[""]["issues"] if "" in pages else "img_alt" in pages["/"]["issues"]
    s = rep["site"]
    assert s["has_robots"] and s["has_sitemap"] and s["http"]["ok"] and s["www"]["ok"] and s["not_found"]["ok"]
    assert rep["issues"][0]["severity"] == "critical"
    # мониторинг: первый прогон — снимок, второй — изменения title и текста
    with closing(seo.connect(SEO_DB)) as c:
        c.execute("INSERT INTO seo_clusters(project_id,code,url) VALUES(?,?,?)", (pid, "K1", "https://audit-site.ru/a"))
        c.commit()
    assert asyncio.run(sa.check_changes(SEO_DB, pid))["first_run"]
    site["/a"] = (200, "text/html", "<html><head><title>Новый title</title></head><body><h1>A</h1>" + "текст " * 120 + "</body></html>")
    site["/robots.txt"] = (200, "text/plain", "User-agent: *\nDisallow: /\n")
    r = asyncio.run(sa.check_changes(SEO_DB, pid))
    assert r["important"] >= 3
    ch = client.get(f"/api/v1/seo/projects/{pid}/changes", headers=VIEWER).json()["changes"]
    assert {x["field"] for x in ch} >= {"title", "text", "robots_txt"}
    # переобход: изменённая /a — «к отправке» (авто), /b с noindex — нет; «не отправлять» — исключает
    with closing(seo.connect(SEO_DB)) as c:
        lst = {sp.url_key(x["url"]): x for x in sa.recrawl_list(c, pid)}
    assert lst["audit-site.ru/a"]["due"] and not lst["audit-site.ru/b"]["due"]
    assert client.put(f"/api/v1/seo/projects/{pid}/recrawl/decision", headers=VIEWER, json={"urls": ["x"], "decision": "skip"}).status_code == 403
    url_a = lst["audit-site.ru/a"]["url"]
    client.put(f"/api/v1/seo/projects/{pid}/recrawl/decision", headers=ADMIN, json={"urls": [url_a], "decision": "skip"})
    with closing(seo.connect(SEO_DB)) as c:
        assert not {sp.url_key(x["url"]): x for x in sa.recrawl_list(c, pid)}["audit-site.ru/a"]["due"]
    client.put(f"/api/v1/seo/projects/{pid}/recrawl/decision", headers=ADMIN, json={"urls": [url_a], "decision": "auto"})
    sent = []

    class FakeWM:
        async def get(self, path, params=None):
            if path.endswith("/quota"):
                return {"daily_quota": 30, "quota_remainder": 1}
            return {"tasks": [{"task_id": "t1", "url": url_a, "state": "DONE"}]}

        async def post(self, path, body):
            sent.append(body["url"])
            return {"task_id": "t1"}

    async def fake_host(path, pid_):
        return FakeWM(), "https:audit-site.ru:443", 1
    monkeypatch.setattr(sa, "wm_host", fake_host)
    r = asyncio.run(sa.recrawl_send(SEO_DB, pid))
    assert r["sent"] == 1 and sent == [url_a]
    asyncio.run(sa.recrawl_refresh(SEO_DB, pid))
    with closing(seo.connect(SEO_DB)) as c:
        x = {sp.url_key(x["url"]): x for x in sa.recrawl_list(c, pid)}["audit-site.ru/a"]
    assert x["state"] == "DONE" and not x["due"]                         # после отправки — пока не изменится снова


def test_trust_and_white_label(monkeypatch):
    s, label, why = sl.trust_score({"age_years": 8, "topic": 0.6, "out_hosts": 10, "https": True})
    assert label == "надёжный" and s >= 65
    s2, label2, _ = sl.trust_score({"age_years": 0.5, "topic": 0, "out_hosts": 300, "spam": 3, "sells_links": True})
    assert label2 == "рискованный" and s2 < 40
    pid = T._project("wl", "wl-site.ru")
    with closing(seo.connect(SEO_DB)) as c:
        seo.put_settings(c, pid, {"wl_enabled": "1", "wl_brand": "Агентство Икс", "wl_logo": "https://cdn.x/logo.png",
                                  "wl_color": "red;}<script>", "wl_footer": "+7 900 000-00-00", "wl_hide_spend": "1"})
        assert seo.get_settings(c, pid)["wl_enabled"] is True
        seo.put_settings(c, pid, {"auto_competitors": "0"})
        assert seo.get_settings(c, pid)["auto_competitors"] is False           # «0» из формы — выключено
        c.commit()
    rid = client.post(f"/api/v1/seo/projects/{pid}/reports", headers=ADMIN).json()["id"]
    assert client.post(f"/api/v1/seo/projects/{pid}/reports/{rid}/share", headers=VIEWER).status_code == 403
    sh = client.post(f"/api/v1/seo/projects/{pid}/reports/{rid}/share", headers=ADMIN).json()
    page = client.get(sh["path"])                                            # без авторизации
    assert page.status_code == 200 and "Агентство Икс" in page.text and "Расход API" not in page.text
    assert "<script>" not in page.text and "#2563eb" in page.text and "+7 900" in page.text
    assert page.headers["x-robots-tag"].startswith("noindex")
    client.delete(f"/api/v1/seo/projects/{pid}/reports/{rid}/share", headers=ADMIN)
    assert client.get(sh["path"]).status_code == 404
    assert client.get("/api/v1/seo/public/reports/short").status_code == 404


def test_mobile_engine_body():
    y = sp.YandexCloudSearch("f", "k", deferred=False)
    assert "userAgent" not in y.body("q", 213, 10) and "iPhone" in y.body("q", 213, 10, "mobile")["userAgent"]
    assert seo.engines_of({"engines": "yandex,yandex_mobile,bad"}) == ["yandex", "yandex_mobile"]
