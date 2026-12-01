"""SEO, этап 3: Вебмастер, битые входящие, проверка ссылки, доноры конкурентов, размещения, анкоры."""
import asyncio
import time
from contextlib import closing

import httpx

import test_seo as T
from app import seo, seo_links as sl, seo_semantics as sem

client, ADMIN, VIEWER, SEO_DB = T.client, T.ADMIN, T.VIEWER, T.SEO_DB

DONOR = """<html><head><meta name="robots" content="index,follow"></head><body>
<p>Смотрите <a href="https://www.lassox.ru/products/wheel/" rel="nofollow">колесо фортуны для сайта</a> и
<a href="https://lassox.ru/">Lasso</a>, а ещё <a href="/local">внутренняя</a> и <a href="https://other.ru/">чужая</a>.</p></body></html>"""


def test_find_link_anchor_rel_noindex():
    r = sl.find_link(DONOR, "https://donor.ru/post", "lassox.ru")
    assert r["found"] and r["count"] == 2 and r["link"]["rel"] == "follow" and r["link"]["anchor"] == "Lasso"
    r2 = sl.find_link(DONOR, "https://donor.ru/post", "lassox.ru", "https://lassox.ru/products/wheel")
    assert r2["count"] == 1 and r2["link"]["rel"] == "nofollow" and r2["link"]["anchor"] == "колесо фортуны для сайта"
    assert not sl.find_link(DONOR, "https://donor.ru/post", "wlab.pro")["found"]
    assert sl.find_link('<meta name="robots" content="noindex"><a href="https://lassox.ru">x</a>', "https://d.ru/", "lassox.ru")["noindex"]


def _mock_client(pages: dict[str, tuple[int, str]]) -> httpx.AsyncClient:
    def handler(req: httpx.Request) -> httpx.Response:
        code, body = pages.get(str(req.url), (404, ""))
        return httpx.Response(code, text=body, headers={"content-type": "text/html"})
    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


def test_check_link_statuses():
    sem._robots.clear()
    pages = {"https://donor.ru/robots.txt": (200, "User-agent: *\nDisallow: /private"),
             "https://donor.ru/post": (200, DONOR), "https://donor.ru/gone": (404, ""), "https://donor.ru/nolink": (200, "<a href='https://x.ru'>x</a>")}

    async def run():
        async with _mock_client(pages) as cl:
            return [await sl.check_link(cl, u, "lassox.ru") for u in
                    ("https://donor.ru/post", "https://donor.ru/gone", "https://donor.ru/nolink", "https://donor.ru/private/a")]
    live, gone, nolink, blocked = asyncio.run(run())
    assert live["status"] == "live" and live["anchor"] == "Lasso" and live["rel"] == "follow" and live["noindex"] == 0
    assert gone["status"] == "lost" and gone["http_code"] == 404
    assert nolink["status"] == "lost" and nolink["http_code"] == 200
    assert blocked["robots_blocked"] == 1 and blocked["status"] == "unknown"


def test_same_site():
    assert sl.same_site("sgrc.cyberosnova.ru", "152fz.cyberosnova.ru") and sl.same_site("www.game-lead.ru", "game-lead.ru")
    assert not sl.same_site("yapl.ru", "game-lead.ru") and sl.reg_domain("a.b.msk.ru") == "b.msk.ru"


def test_classify_anchor():
    phrases, lem = {"колесо фортуны для сайта"}, sem.content_lemmas("колесо фортуны для сайта")
    brand = {"lassox", "lasso"}
    c = lambda a: sl.classify_anchor(a, phrases, lem, brand)  # noqa: E731
    assert c("Колесо фортуны для сайта") == "точные"
    assert c("виджет колеса фортуны") == "разбавленные"
    assert c("Lasso Колесо") == "бренд"
    assert c("https://lassox.ru/") == "URL" and c("lassox.ru") in ("URL", "бренд")
    assert c("подробнее") == "безанкорные" and c("") == "безанкорные"


def test_sync_webmaster_broken_and_anchors(monkeypatch):
    pid = T._project("links", "links-test.ru")
    client.put(f"/api/v1/seo/projects/{pid}/settings", headers=ADMIN, json={"wm_token": "y0_AgAAAAtesttoken1234"})

    class FakeWM:
        def __init__(self, token):
            assert token == "y0_AgAAAAtesttoken1234"

        async def host_id(self, d):
            return "https:links-test.ru:443"

        async def external_links(self, hid):
            return 3, [{"source_url": "https://d1.ru/a", "destination_url": "https://links-test.ru/ok", "discovery_date": "2026-11-20"},
                       {"source_url": "https://d2.ru/b", "destination_url": "https://links-test.ru/old", "discovery_date": "2026-11-21"},
                       {"source_url": "https://d3.ru/c", "destination_url": "https://links-test.ru/ok", "discovery_date": "2026-11-22"}]

        async def history(self, hid):
            return [{"date": "2026-11-01T00:00:00,000+0300", "value": 2}]

        async def broken_internal(self, hid):
            return [{"source_url": "https://links-test.ru/a", "destination_url": "https://links-test.ru/404", "discovery_date": "2026-11-25"}]

    async def fake_codes(urls):
        return {u: (404 if u.endswith("/old") else 200) for u in urls}
    monkeypatch.setattr(sl, "Webmaster", FakeWM)
    monkeypatch.setattr(sl, "url_codes", fake_codes)
    r = asyncio.run(sl.sync_webmaster(SEO_DB, pid))
    assert r == {"ok": True, "total": 3, "fetched": 3, "broken_incoming": 1, "broken_internal": 1}
    ov = client.get(f"/api/v1/seo/projects/{pid}/links/overview", headers=VIEWER).json()
    assert ov["has_token"] and ov["ours"]["total"] == 3 and ov["broken"] == {"incoming": 1, "internal": 1}
    assert {h["date"] for h in ov["history"]} >= {"2026-11-01", seo.today()}
    br = client.get(f"/api/v1/seo/projects/{pid}/links/broken", headers=VIEWER).json()["rows"]
    assert any(b["kind"] == "incoming" and b["http_code"] == 404 and b["source_url"] == "https://d2.ru/b" for b in br)
    # анкоры: 3 точных из 4 → предупреждение (> 25 %)
    with closing(seo.connect(SEO_DB)) as c:
        c.execute("INSERT INTO seo_keywords(project_id,phrase,created_at) VALUES(?,?,?)", (pid, "колесо фортуны для сайта", time.time()))
        for i, a in enumerate(["колесо фортуны для сайта", "колесо фортуны для сайта", "колесо фортуны для сайта"]):
            c.execute("UPDATE seo_backlinks SET status='live', anchor=? WHERE id=(SELECT id FROM seo_backlinks WHERE project_id=? ORDER BY id LIMIT 1 OFFSET ?)",
                      (a, pid, i))
        c.execute("INSERT INTO seo_link_placements(project_id,donor_url,status,found_anchor,created_at) VALUES(?,?,?,?,?)",
                  (pid, "https://p.ru/x", "live", "links-test", time.time()))
        c.commit()
    an = client.get(f"/api/v1/seo/projects/{pid}/links/anchors", headers=VIEWER).json()
    d = {x["type"]: x["count"] for x in an["distribution"]}
    assert an["total"] == 4 and d["точные"] == 3 and d["бренд"] == 1 and an["warn"] is True


def test_opportunities_and_placements_alert(monkeypatch):
    pid = T._project("opps", "opps-test.ru")
    with closing(seo.connect(SEO_DB)) as c:
        for comp, src in (("c1.ru", "https://blog.ru/1"), ("c2.ru", "https://blog.ru/2"), ("c1.ru", "https://news.ru/x"), ("c1.ru", "https://our-donor.ru/z")):
            sl.upsert_backlink(c, pid, comp, src, "", "mentions")
        sl.upsert_backlink(c, pid, "opps-test.ru", "https://our-donor.ru/y", "", "webmaster")
        c.execute("UPDATE seo_backlinks SET status='live', rel='follow' WHERE project_id=?", (pid,))
        c.commit()
        opp = sl.opportunities(c, pid)
    assert [o["donor"] for o in opp] == ["blog.ru", "news.ru"] and opp[0]["n_competitors"] == 2   # наш донор исключён
    sent = []

    async def fake_check(cl, url, dom, target=""):
        return {"status": "lost", "http_code": 404, "anchor": None, "rel": "", "noindex": None, "robots_blocked": 0}

    async def fake_tg(token, chat, text):
        sent.append(text)
    monkeypatch.setattr(sl, "check_link", fake_check)
    monkeypatch.setattr(seo, "send_telegram", fake_tg)
    monkeypatch.setattr(sl, "CHECK_PAUSE", 0)
    client.put(f"/api/v1/seo/projects/{pid}/settings", headers=ADMIN, json={"tg_bot_token": "123:abc", "tg_chat": "@x"})
    with closing(seo.connect(SEO_DB)) as c:
        plid = c.execute("INSERT INTO seo_link_placements(project_id,donor_url,status,created_at) VALUES(?,?,?,?)",
                         (pid, "https://bought.ru/post", "live", time.time())).lastrowid
        c.commit()
    r = asyncio.run(sl.check_placements(SEO_DB, pid))
    assert r["lost_alerts"] == 1 and "bought.ru" in sent[0]
    r2 = asyncio.run(sl.check_placements(SEO_DB, pid))          # повторно не алертим
    assert r2["lost_alerts"] == 0 and len(sent) == 1
    rows = client.get(f"/api/v1/seo/projects/{pid}/links/placements", headers=VIEWER).json()["rows"]
    assert rows[0]["id"] == plid and rows[0]["status"] == "lost" and rows[0]["http_code"] == 404
    assert client.post(f"/api/v1/seo/projects/{pid}/links/placements", headers=VIEWER, json={"donor_url": "https://z.ru/a"}).status_code == 403
