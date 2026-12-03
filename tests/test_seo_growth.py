"""SEO, этап 6: эффект правок, ответы ИИ → доноры и рекомендации, объяснение апдейта, досье и слежка за конкурентом,
черновик по ТЗ, перелинковка, ассистент, умный съём с переносом позиций, сезонный прогноз, отчёт клиенту."""
import asyncio
import json
import time
from contextlib import closing

import httpx

import test_seo as T
from test_seo_insights import _snap, _kw, _site_transport, SITE
from app import seo, seo_audit as sa, seo_growth as sg, seo_insights as si, seo_providers as sp

client, ADMIN, VIEWER, SEO_DB = T.client, T.ADMIN, T.VIEWER, T.SEO_DB


def _proj(name="growth", dom="grow.ru"):
    pid = T._project(name, dom)
    with closing(seo.connect(SEO_DB)) as c:
        c.execute("INSERT INTO seo_clusters(project_id,code,name,url,priority) VALUES(?,?,?,?,?)", (pid, "K1", "Колесо", "/wheel/", "P1"))
        k1 = _kw(c, pid, "колесо фортуны", 500, "K1", "", "P1")
        k2 = _kw(c, pid, "колесо фортуны онлайн", 100, "K1", "", "P2")
        c.commit()
    return pid, k1, k2


def test_effects_and_title_index():
    pid, k1, k2 = _proj()
    other = [f"https://o{i}.ru/" for i in range(9)]
    with closing(seo.connect(SEO_DB)) as c:
        for d, pos in (("2026-11-20", 8), ("2026-11-25", 8), ("2026-12-02", 3)):
            urls = other[:pos - 1] + ["https://grow.ru/wheel/"] + other[pos - 1:]
            _snap(c, k1, d, urls[:10], titles={"https://grow.ru/wheel/": "Новый заголовок колесо" if d == "2026-12-02" else "Старый"})
            _snap(c, k2, d, urls[:10])
        c.execute("INSERT INTO seo_changes(project_id,date,url,field,old,new,important,created_at) VALUES(?,?,?,?,?,?,?,?)",
                  (pid, "2026-11-25", "https://grow.ru/wheel/", "title", "Старый", "Новый заголовок колесо", 1, time.time()))
        sg.log_event(c, pid, "", "note", "Запустили рекламу", date="2026-11-26")
        c.commit()
        rep = sg.effects_report(c, pid, "yandex", 213, 365)
    ev = next(e for e in rep["events"] if e["kind"] == "change")
    ef = ev["effect"]
    assert ef["keywords"] == 2 and ef["avg_before"] == 8 and ef["avg_after"] == 3 and ef["delta"] == 5 and ef["status"] == "итог"
    assert ef["index_days"] == 7 and ef["top10_after"] == 2
    assert any(e["kind"] == "note" for e in rep["events"]) and rep["summary"]["positive"] == 1
    assert client.post(f"/api/v1/seo/projects/{pid}/events", headers=VIEWER, json={"title": "x"}).status_code == 403
    assert client.post(f"/api/v1/seo/projects/{pid}/events", headers=ADMIN, json={"title": "Сменили тариф", "url": "/wheel/"}).status_code == 200
    assert client.get(f"/api/v1/seo/projects/{pid}/effects", headers=VIEWER).status_code == 200
    # выполненная задача → событие со страницей кластера
    t = client.post(f"/api/v1/seo/projects/{pid}/team-tasks", headers=ADMIN, json={"title": "Переписать текст", "cluster": "K1"}).json()
    client.put(f"/api/v1/seo/projects/{pid}/team-tasks/{t['id']}", headers=ADMIN, json={"title": "Переписать текст", "cluster": "K1", "status": "done"})
    with closing(seo.connect(SEO_DB)) as c:
        e = c.execute("SELECT * FROM seo_events WHERE project_id=? AND kind='task_done'", (pid,)).fetchone()
    assert e and e["url"] == "https://grow.ru/wheel/"


def test_smart_schedule_and_asof():
    pid, k1, k2 = _proj("smart", "smart.ru")
    day = lambda n: sg.d_add(seo.today(), -n)  # noqa: E731
    with closing(seo.connect(SEO_DB)) as c:
        for d in (day(5), day(4), day(3)):
            _snap(c, k2, d, ["https://smart.ru/"] + [f"https://x{i}.ru/" for i in range(9)])     # стабильно 1-я
            _snap(c, k1, d, ["https://smart.ru/"] + [f"https://x{i}.ru/" for i in range(9)])
        _snap(c, k1, day(2), [f"https://x{i}.ru/" for i in range(9)] + ["https://smart.ru/"])   # позавчера снят только P1
        c.commit()
        p = c.execute("SELECT * FROM seo_projects WHERE id=?", (pid,)).fetchone()
        assert si.full_dates(c, pid, "yandex", 213)[-1] == day(3)                    # без умного режима позавчера — неполный день
        seo.put_settings(c, pid, {"smart_schedule": True})
        c.commit()
        assert si.full_dates(c, pid, "yandex", 213)[-1] == day(2)                    # с переносом — полный
        d = si.distribution(c, pid, "yandex", 213)
        assert d["date"] == day(2) and d["cumulative"]["top1"] == 1 and d["cumulative"]["top10"] == 2
        kws = c.execute("SELECT * FROM seo_keywords WHERE project_id=?", (pid,)).fetchall()
        picked = {k["id"] for k in seo.smart_filter(c, p, kws)}
    assert k1 in picked and k2 not in picked             # P1 — всегда; k2 стабилен и снят 3 дня назад


def test_linking_and_audit_lemmas(monkeypatch):
    site = dict(SITE)
    site["/wheel/"] = (200, "text/html", "<html><head><title>Колесо фортуны для сайта</title></head><body><h1>Колесо</h1>" + "колесо фортуны " * 100 + "</body></html>")
    site["/blog/post"] = (200, "text/html", "<html><head><title>Как увеличить конверсию</title></head><body><h1>Пост</h1>"
                          + "колесо фортуны помогает увеличить конверсию сайта " * 40 + "<a href='/'>главная</a></body></html>")
    site["/"] = (200, "text/html", "<html><head><title>Главная</title></head><body><h1>Г</h1><a href='/wheel/'>колесо фортуны</a>"
                 "<a href='/blog/post'>блог</a>" + "текст " * 200 + "</body></html>")
    real = httpx.AsyncClient
    monkeypatch.setattr(httpx, "AsyncClient", lambda *a, **kw: real(*a, transport=_site_transport(site), **kw))
    pid = T._project("link", "audit-site.ru")
    with closing(seo.connect(SEO_DB)) as c:
        c.execute("INSERT INTO seo_clusters(project_id,code,name,url,priority) VALUES(?,?,?,?,?)", (pid, "K1", "Колесо", "/wheel/", "P1"))
        _kw(c, pid, "колесо фортуны", 500, "K1", "", "P1")
        _kw(c, pid, "колесо фортуны для сайта", 100, "K1", "", "P2")
        c.commit()
    asyncio.run(sa.run_audit(SEO_DB, pid, 30))
    with closing(seo.connect(SEO_DB)) as c:
        L = sg.linking(c, pid)
    t = L["targets"][0]
    assert t["cluster"] == "K1" and t["inlinks"] == 1 and t["anchors"][0][0] == "колесо фортуны"
    froms = [s["from"] for s in t["suggestions"]]
    assert any(f.endswith("/blog/post") for f in froms) and not any(f.rstrip("/").endswith("audit-site.ru") for f in froms)
    a0 = t["suggestions"][0]["anchor"]
    assert "колесо фортуны для сайта" in a0 and a0 != "колесо фортуны для сайта"   # новый анкор, разбавленный: точных уже 100 %
    assert client.get(f"/api/v1/seo/projects/{pid}/linking", headers=VIEWER).json()["summary"]["targets"] == 1


def test_update_explain_and_ai_sources(monkeypatch):
    pid, k1, k2 = _proj("upd", "upd.ru")
    base = [f"https://s{i}.ru/" for i in range(12)]
    with closing(seo.connect(SEO_DB)) as c:
        _snap(c, k1, "2026-11-30", base[:10])
        _snap(c, k1, "2026-12-01", [base[9], base[8]] + base[:8])            # s9, s8 выросли; s0, s1 упали на 2 (не считаются)
        _snap(c, k2, "2026-11-30", base[:10])
        _snap(c, k2, "2026-12-01", [base[11], base[10]] + base[2:10])        # s11, s10 — новые в ТОП; s0, s1 выпали
        c.commit()
        mv = sg.update_moves(c, pid, "2026-12-01", "yandex", 213)
    win = {x["url"] for x in mv["winners"]}
    lose = {x["url"] for x in mv["losers"]}
    assert {"https://s9.ru/", "https://s11.ru/"} <= win and {"https://s0.ru/", "https://s1.ru/"} <= lose

    async def fake_analyze(urls, kp):
        out = []
        for u in urls:
            faq = u in ("https://s9.ru/", "https://s8.ru/", "https://s11.ru/", "https://s10.ru/")
            out.append({"url": u, "ok": True, "page": {"faq": faq, "tables": 0, "video": False, "schema": ["FAQPage"] if faq else [], "h2": ["a"] * 4,
                                                      "questions": [], "title": "x", "h1": ["x"]}, "stats": {"words": 2000 if faq else 500}})
        return out
    monkeypatch.setattr(sg.sem, "analyze_urls", fake_analyze)
    res = asyncio.run(sg.explain_update(SEO_DB, pid, "2026-12-01"))
    assert any("FAQ" in f for f in res["findings"]) and any("Объём" in f for f in res["findings"])
    assert client.get(f"/api/v1/seo/projects/{pid}/updates/2026-12-01", headers=VIEWER).json()["status"] == "done"
    # источники ответов ИИ → доноры
    client.post(f"/api/v1/seo/projects/{pid}/competitors", headers=ADMIN, json={"domain": "rival.ru"})
    with closing(seo.connect(SEO_DB)) as c:
        for q, srcs in (("колесо фортуны", ["https://blog.site-a.ru/x", "https://rival.ru/"]), ("колесо фортуны онлайн", ["https://site-a.ru/y", "https://upd.ru/"])):
            c.execute("INSERT INTO seo_ai_checks(project_id,date,prompt,answer,sources,brand_in_answer,ours_in_sources,competitors,error,cost,created_at) "
                      "VALUES(?,?,?,?,?,?,?,?,?,?,?)", (pid, "2026-12-01", q, "a", json.dumps([{"url": u, "used": True} for u in srcs]), 0, 0, "[]", "", 5.08, time.time()))
        c.commit()
        S = sg.ai_sources(c, pid)
    a = next(x for x in S["rows"] if x["domain"] == "site-a.ru")
    assert a["prompts"] == 2 and a["with_competitors"] == 1 and not a["is_ours"]
    assert next(x for x in S["rows"] if x["domain"] == "upd.ru")["is_ours"] and [x["domain"] for x in S["targets"]] == ["site-a.ru"]
    assert sg.compare_features({"words": 300, "faq": False, "tables": False, "video": False, "schema": False, "h2": 1, "questions": 0, "year": False},
                               [{"words": 1500, "faq": True, "tables": True, "video": False, "schema": True, "h2": 6, "questions": 3, "year": False}] * 3)[0].startswith("Добавить")


def test_dossier_and_watch(monkeypatch):
    pid, k1, k2 = _proj("dos", "dos.ru")
    client.post(f"/api/v1/seo/projects/{pid}/competitors", headers=ADMIN, json={"domain": "audit-site.ru"})
    with closing(seo.connect(SEO_DB)) as c:
        _snap(c, k1, "2026-12-01", ["https://audit-site.ru/a", "https://dos.ru/wheel/"] + [f"https://o{i}.ru/" for i in range(8)])
        c.commit()
        D = sg.dossier(c, pid, "audit-site.ru", "yandex", 213)
    assert D["keywords_ranked"] == 1 and D["beats_us"] == 1 and D["pages"][0]["url"] == "https://audit-site.ru/a"
    site = dict(SITE)
    real = httpx.AsyncClient
    monkeypatch.setattr(httpx, "AsyncClient", lambda *a, **kw: real(*a, transport=_site_transport(site), **kw))
    r1 = asyncio.run(sg.watch_competitors(SEO_DB, pid))
    assert r1["new"] == 0                                                       # первый прогон — базовый снимок
    site["/sitemap.xml"] = (200, "application/xml", SITE["/sitemap.xml"][2].replace("</urlset>", "<url><loc>https://audit-site.ru/koleso</loc></url></urlset>"))
    site["/koleso"] = (200, "text/html", "<html><head><title>Колесо фортуны онлайн для сайта</title></head><body><h1>Колесо фортуны</h1></body></html>")
    site["/a"] = (200, "text/html", "<html><head><title>Новый title А</title></head><body><h1>A</h1></body></html>")
    r2 = asyncio.run(sg.watch_competitors(SEO_DB, pid))
    assert r2["new"] == 1 and r2["changed"] >= 1 and r2["alerts"] >= 2
    ch = client.get(f"/api/v1/seo/projects/{pid}/competitor-changes", headers=VIEWER).json()["changes"]
    nw = next(x for x in ch if x["kind"] == "new_page")
    assert nw["cluster"] == "K1" and nw["url"].endswith("/koleso")
    assert client.get(f"/api/v1/seo/projects/{pid}/dossier?domain=audit-site.ru", headers=VIEWER).json()["site"]["pages"] >= 5


def test_draft_and_assistant(monkeypatch):
    pid, k1, k2 = _proj("draft", "draft.ru")
    with closing(seo.connect(SEO_DB)) as c:
        aid = c.execute("INSERT INTO seo_top_analysis(project_id,cluster,keyword_id,status,target_words,result,created_at) VALUES(?,?,?,?,?,?,?)",
                        (pid, "K1", k1, "done", 800, json.dumps({"keyword": "колесо фортуны", "target_words": 800, "h2_common": ["как работает"],
                                                                  "questions": ["Сколько стоит?"], "lsi": [{"lemma": "приз"}], "share": {"faq": 0.6, "tables": 0.2},
                                                                  "ours": {"url": "https://draft.ru/wheel/"}}), time.time())).lastrowid
        c.commit()
    calls = []

    async def fake_llm(path, pid_, system, user, max_tokens=2000, temperature=0.3, note=""):
        calls.append(user)
        if "ВОПРОС" in user:
            assert "распределение" in user and "K1" in user
            return "По кластеру K1 позиций пока нет. Действие: снимите позиции.", 900, 1.08
        return ("TITLE: Колесо фортуны для сайта\nDESCRIPTION: Описание\nH1: Колесо фортуны\n---\nТекст про колесо.\n\n## Как работает\n- пункт\n\n"
                "| Тариф | Цена |\n|---|---|\n| Старт | [уточнить] |\n\n## Частые вопросы\n### Сколько стоит?\nЗависит от тарифа.\n"), 1500, 1.8
    monkeypatch.setattr(sg, "llm", fake_llm)
    assert client.post(f"/api/v1/seo/projects/{pid}/drafts", headers=VIEWER, json={"analysis_id": aid}).status_code == 403
    did = asyncio.run(_draft(pid, aid))
    with closing(seo.connect(SEO_DB)) as c:
        d = c.execute("SELECT * FROM seo_drafts WHERE id=?", (did,)).fetchone()
    meta = json.loads(d["meta"])
    assert d["status"] == "done" and meta["title"] == "Колесо фортуны для сайта" and meta["faq_schema"]["mainEntity"][0]["name"] == "Сколько стоит?"
    assert meta["todo"] == 1 and d["url"] == "https://draft.ru/wheel/"
    html = client.get(f"/api/v1/seo/projects/{pid}/drafts/{did}/download?fmt=html", headers=VIEWER).text
    assert "<h2>Как работает</h2>" in html and "<li>пункт</li>" in html and "<table>" in html and "FAQPage" in html
    r = client.post(f"/api/v1/seo/projects/{pid}/drafts/{did}/published", headers=ADMIN).json()
    assert r["url"] == "https://draft.ru/wheel/"
    with closing(seo.connect(SEO_DB)) as c:
        assert c.execute("SELECT decision FROM seo_recrawl WHERE project_id=? AND url=?", (pid, r["url"])).fetchone()[0] == "send"
        assert c.execute("SELECT 1 FROM seo_events WHERE project_id=? AND kind='draft'", (pid,)).fetchone()
    a = client.post(f"/api/v1/seo/projects/{pid}/assistant", headers=VIEWER, json={"question": "Что с кластером K1?"}).json()
    assert "K1" in a["answer"] and a["cost"] == 1.08
    msgs = client.get(f"/api/v1/seo/projects/{pid}/assistant", headers=VIEWER).json()["messages"]
    assert [m["role"] for m in msgs[-2:]] == ["user", "assistant"]


async def _draft(pid, aid):
    with closing(seo.connect(SEO_DB)) as c:
        did = c.execute("INSERT INTO seo_drafts(project_id,cluster,analysis_id,created_at) VALUES(?,?,?,?)", (pid, "K1", aid, time.time())).lastrowid
        c.commit()
    await sg.make_draft(SEO_DB, pid, did)
    return did


def test_llm_request_shape(monkeypatch):
    pid, *_ = _proj("llm", "llm.ru")
    with closing(seo.connect(SEO_DB)) as c:
        seo.put_settings(c, pid, {"yc_folder_id": "fold", "yc_api_key": "key"})
        c.commit()
    seen = {}

    async def fake_post(self, url, json=None, headers=None, **kw):
        seen.update(url=url, body=json, auth=headers.get("Authorization"))
        return httpx.Response(200, json={"result": {"alternatives": [{"message": {"role": "assistant", "text": "Ответ"}, "status": "ALTERNATIVE_STATUS_FINAL"}],
                                                    "usage": {"inputTextTokens": "100", "completionTokens": "20", "totalTokens": "120"}}},
                              request=httpx.Request("POST", url))
    monkeypatch.setattr(httpx.AsyncClient, "post", fake_post)
    text, tok, cost = asyncio.run(sg.llm(SEO_DB, pid, "sys", "user"))
    assert text == "Ответ" and tok == 120 and cost == round(120 * 1.2 / 1000, 4)
    assert seen["url"] == sg.LLM_URL and seen["body"]["modelUri"] == "gpt://fold/yandexgpt/latest" and seen["auth"] == "Api-Key key"
    assert seen["body"]["messages"][0] == {"role": "system", "text": "sys"}
