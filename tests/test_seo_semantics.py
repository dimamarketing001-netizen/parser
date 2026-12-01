"""SEO, этап 2: подбор (подсказки + Wordstat), частоты, gap, кластеризация по выдаче, анализ ТОП и ТЗ."""
import asyncio
import io
import time
from contextlib import closing

import pytest

import test_seo as T   # общий клиент, пользователи и временная база
from app import seo, seo_semantics as sem, seo_providers as sp

client, ADMIN, VIEWER, SEO_DB = T.client, T.ADMIN, T.VIEWER, T.SEO_DB


def _snap(c, kid, date, urls, region=213):
    sid = c.execute("INSERT INTO seo_snapshots(keyword_id,date,engine,region,device,provider,status,created_at) "
                    "VALUES(?,?,'yandex',?,'desktop','test','done',?)", (kid, date, region, time.time())).lastrowid
    seo.save_result(c, sid, sp.SerpResult(items=[sp.SerpItem(position=i, url=u, domain=sp.norm_host(u)) for i, u in enumerate(urls, 1)]))


def _kw(c, pid, phrase, freq=0, kind="track", cluster="", target=""):
    return c.execute("INSERT INTO seo_keywords(project_id,phrase,freq_exact,kind,cluster,target_url,created_at) VALUES(?,?,?,?,?,?,?)",
                     (pid, phrase, freq, kind, cluster, target, time.time())).lastrowid


def test_cluster_keywords_soft_and_hard():
    u = lambda *n: {f"s{i}.ru" for i in n}  # noqa: E731
    items = [{"id": 1, "phrase": "a", "freq": 50, "urls": u(1, 2, 3, 4, 5, 6)},
             {"id": 2, "phrase": "b", "freq": 10, "urls": u(1, 2, 3, 4, 9, 10)},      # 4 общих с a
             {"id": 3, "phrase": "c", "freq": 5, "urls": u(3, 4, 9, 10, 11, 12)},     # с a — 2, с b — 4
             {"id": 4, "phrase": "d", "freq": 1, "urls": u(20, 21, 22)}]
    soft = sem.cluster_keywords(items, 4, "soft")
    assert [[m["id"] for m in cl] for cl in soft] == [[1, 2], [3], [4]]          # soft — сравнение с главным
    hard = sem.cluster_keywords(items, 4, "hard")
    assert [[m["id"] for m in cl] for cl in hard] == [[1, 2], [3], [4]]
    soft2 = sem.cluster_keywords(items, 2, "soft")
    assert [m["id"] for m in soft2[0]] == [1, 2, 3]
    hard2 = sem.cluster_keywords(items, 4, "hard")
    assert len(hard2) == 3


def test_wordstat_operators_and_text_stats():
    assert sem.YandexWordstat.operators("колесо фортуны для сайта") == (
        "колесо фортуны для сайта", '"колесо фортуны для сайта"', '"!колесо !фортуны !для !сайта"')
    st = sem.text_stats("Колесо фортуны для сайта. Колёса фортуны крутят на сайте, колесо даёт приз. Приз и скидка.", "колесо фортуны для сайта")
    assert st["words"] == 15 and st["lemmas"]["колесо"] == 3 and st["lemmas"]["сайт"] == 2 and "для" not in st["lemmas"]
    assert st["key_occ"] == 3 + 2 + 2 and st["key_exact"] == 1 and st["nausea_classic"] == round(3 ** 0.5, 2)


def test_parse_page_structure():
    html = """<html><head><title>Колесо фортуны — виджет</title><meta name="description" content="Описание">
    <script type="application/ld+json">{"@context":"https://schema.org","@graph":[{"@type":"FAQPage"},{"@type":"Organization"}]}</script></head>
    <body><h1>Колесо фортуны на сайт</h1><h2>Как работает?</h2><h2>Сколько стоит?</h2><h3>Можно ли бесплатно?</h3>
    <table><tr><td>1</td></tr></table><iframe src="https://rutube.ru/play/embed/1"></iframe>
    <p>""" + "Колесо фортуны помогает собирать заявки с сайта. " * 20 + "</p></body></html>"
    p = sem.parse_page(html, "https://x.ru/")
    assert p["title"] == "Колесо фортуны — виджет" and p["h1"] == ["Колесо фортуны на сайт"] and len(p["h2"]) == 2
    assert p["tables"] == 1 and p["video"] and p["faq"] and {"FAQPage", "Organization"} <= set(p["schema"])
    assert "заявки" in p["text"]


def test_aggregate_top_and_tz_export():
    pages = []
    for i in range(4):
        text = ("колесо фортуны для сайта виджет приз скидка промокод " * (10 + i)) + (["альфа ", "бета ", "гамма ", "дельта "][i]) * 3
        st = sem.text_stats(text, "колесо фортуны для сайта")
        pages.append({"position": i + 1, "url": f"https://s{i}.ru/", "ok": True, "stats": st,
                      "page": {"h1": ["H1"], "h2": ["Как работает", "Цены"], "h3": [], "faq": i % 2 == 0, "tables": 1, "video": False,
                               "schema": ["FAQPage"], "questions": ["Сколько стоит?"], "title": "T"}})
    pages.append({"position": 5, "url": "https://bad.ru/", "ok": False, "error": "HTTP 403"})
    agg = sem.aggregate_top(pages, "колесо фортуны для сайта", None)
    lem = [x["lemma"] for x in agg["lsi"]]
    assert "виджет" in lem and "приз" in lem and "колесо" not in lem and "альфа" not in lem
    assert agg["pages_ok"] == 4 and agg["share"]["faq"] == 0.5 and agg["h2_common"] == ["как работает", "цены"]
    r = {**agg, "cluster": "K01", "region": 213, "serp_date": "2026-12-01", "ours": None,
         "pages": [{"position": p["position"], "url": p["url"], "ok": p["ok"], "error": p.get("error", "")} for p in pages]}
    assert sem.tz_xlsx(r)[:2] == b"PK" and sem.tz_docx(r)[:2] == b"PK"


def test_expand_frequencies_gap_clusters_api(monkeypatch):
    pid = T._project("sem", "sem-test.ru")
    client.post(f"/api/v1/seo/projects/{pid}/competitors", headers=ADMIN, json={"domain": "comp.ru"})
    client.put(f"/api/v1/seo/projects/{pid}/settings", headers=ADMIN, json={"yc_folder_id": "b1g", "yc_api_key": "AQVN-test-key-123456"})

    async def fake_suggest(part, region=213, http=None):
        return [part.strip() + " онлайн", "колесо фортуны промокод"] if part.endswith(" ") else []

    class FakeWS:
        def __init__(self, *a, **k):
            pass

        async def top(self, phrase, regions=None, num=50):
            return {"totalCount": "81", "results": [{"phrase": phrase, "count": "81"}, {"phrase": "виджет колесо фортуны", "count": "62"}],
                    "associations": [{"phrase": "колесо фортуны рулетка", "count": "429"}, {"phrase": "шины фортуна", "count": "178"}]}

        async def frequencies(self, phrase, regions=None):
            return 81, 10, 8

    monkeypatch.setattr(sem, "suggest", fake_suggest)
    monkeypatch.setattr(sem, "YandexWordstat", FakeWS)
    monkeypatch.setattr(sem, "SUGGEST_PAUSE", 0)
    with closing(seo.connect(SEO_DB)) as c:
        c.execute("INSERT INTO seo_minus(project_id,word) VALUES(?,?)", (pid, "промокод"))
        c.commit()
    res = asyncio.run(sem.run_expand(SEO_DB, pid, ["колесо фортуны"], tails=False))
    assert res["added"] == 4                                   # «… онлайн», сам запрос, «виджет…», «…рулетка»; промокод — минус
    pool = client.get(f"/api/v1/seo/projects/{pid}/pool", headers=VIEWER).json()["rows"]
    phrases = {r["phrase"]: r for r in pool}
    assert "колесо фортуны промокод" not in phrases and "шины фортуна" not in phrases and phrases["колесо фортуны рулетка"]["freq_broad"] == 429
    assert "wordstat" in phrases["виджет колесо фортуны"]["source"]
    ids = [r["id"] for r in pool]
    fr = asyncio.run(sem.run_frequencies(SEO_DB, pid, ids[:2], [225]))
    assert fr["done"] == 2 and fr["cost"] == round(2 * 3 * 20 / 1000, 2)
    with closing(seo.connect(SEO_DB)) as c:
        assert seo.month_spent(c, pid) == round(res["cost"] + fr["cost"], 2)
        # выдача: «виджет…» — конкурент в ТОП, нас нет; «…рулетка» — мы на 2, конкурент на 1
        kw = {r["phrase"]: r["id"] for r in pool}
        base = ["https://comp.ru/w", "https://a.ru/", "https://b.ru/", "https://c.ru/", "https://d.ru/"]
        _snap(c, kw["виджет колесо фортуны"], "2026-12-01", base)
        _snap(c, kw["колесо фортуны"], "2026-12-01", base[:4] + ["https://e.ru/"])
        _snap(c, kw["колесо фортуны рулетка"], "2026-12-01", ["https://comp.ru/r", "https://sem-test.ru/r", "https://x.ru/", "https://y.ru/"])
        c.commit()
    g = client.get(f"/api/v1/seo/projects/{pid}/gap", headers=VIEWER).json()
    gap_phr = [r["phrase"] for r in g["rows"]]
    assert "виджет колесо фортуны" in gap_phr and "колесо фортуны" in gap_phr and "колесо фортуны рулетка" not in gap_phr
    assert g["domains"][0]["domain"] == "comp.ru" and g["domains"][0]["queries"] == 3 and g["domains"][0]["competitor"]
    cl = client.get(f"/api/v1/seo/projects/{pid}/serp-clusters?threshold=4", headers=VIEWER).json()
    sizes = sorted(x["size"] for x in cl["clusters"])
    assert sizes == [1, 2]                                     # «виджет…» + «колесо фортуны» (4 общих URL), «…рулетка» отдельно
    big = next(x for x in cl["clusters"] if x["size"] == 2)
    assert big["main"] == "колесо фортуны" or big["main"] == "виджет колесо фортуны"
    assert client.post(f"/api/v1/seo/projects/{pid}/serp-clusters/apply", headers=VIEWER, json={}).status_code == 403
    ap = client.post(f"/api/v1/seo/projects/{pid}/serp-clusters/apply", headers=ADMIN, json={"threshold": 4, "region": 213}).json()
    assert ap == {"clusters": 1, "keywords": 2}
    pr = client.post(f"/api/v1/seo/projects/{pid}/pool/promote", headers=ADMIN, json={"keyword_ids": [kw["виджет колесо фортуны"]]}).json()
    assert pr["promoted"] == 1
    kws = client.get(f"/api/v1/seo/projects/{pid}/keywords", headers=VIEWER).json()["keywords"]
    assert [k["phrase"] for k in kws] == ["виджет колесо фортуны"] and kws[0]["cluster"] == "S01"


def test_top_analysis_flow(monkeypatch):
    pid = T._project("top", "top-test.ru")
    with closing(seo.connect(SEO_DB)) as c:
        kid = _kw(c, pid, "колесо фортуны для сайта", 8, cluster="K01", target="/products/wheel/")
        _snap(c, kid, "2026-12-01", ["https://a.ru/1", "https://top-test.ru/products/wheel/", "https://b.ru/2"])
        c.commit()
    seen = []

    async def fake_analyze(urls, key):
        seen.append(list(urls))
        return [{"position": i, "url": u, "ok": True,
                 "stats": sem.text_stats("колесо фортуны для сайта виджет приз виджет приз " * 30, key),
                 "page": {"h1": ["H"], "h2": ["Цены"], "h3": [], "faq": True, "tables": 0, "video": False, "schema": [], "questions": [], "title": "T"}}
                for i, u in enumerate(urls, 1)]
    monkeypatch.setattr(sem, "analyze_urls", fake_analyze)
    with closing(seo.connect(SEO_DB)) as c:
        aid = c.execute("INSERT INTO seo_top_analysis(project_id,cluster,created_at) VALUES(?,?,?)", (pid, "K01", time.time())).lastrowid
        c.commit()
    asyncio.run(sem.run_top_analysis(SEO_DB, aid))
    assert seen[0] == ["https://a.ru/1", "https://b.ru/2"]                  # свой домен в лидеры не попадает
    assert seen[1] == ["https://top-test.ru/products/wheel/"]               # наша страница — отдельно
    r = client.get(f"/api/v1/seo/projects/{pid}/top-analysis/{aid}", headers=VIEWER).json()
    assert r["status"] == "done" and r["result"]["keyword"] == "колесо фортуны для сайта" and r["result"]["ours"]["missing_lsi"] == []
    x = client.get(f"/api/v1/seo/projects/{pid}/top-analysis/{aid}/export?fmt=docx", headers=VIEWER)
    assert x.status_code == 200 and x.content[:2] == b"PK"
