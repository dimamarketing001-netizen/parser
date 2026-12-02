"""SEO (этап 1): разбор выдачи, позиции, видимость, импорт ядра, идемпотентный съём, бюджет, алерты, API."""
import asyncio
import base64
import io
import os
import sqlite3
import tempfile
import time
from contextlib import closing
from pathlib import Path

os.environ.setdefault("PARSYA_ADMIN_USER", "test-admin")
os.environ.setdefault("PARSYA_ADMIN_PASSWORD", "test-password-do-not-use")
os.environ.setdefault("PARSYA_SECRET_KEY", "test-secret-key-that-is-long-enough-00000000")
os.environ.setdefault("PARSYA_WORKER_TOKEN", "test-worker-token-that-is-long-enough-00000000")
os.environ.setdefault("PARSYA_COOKIE_SECURE", "0")
os.environ.setdefault("PARSYA_SQLITE_PATH", str(Path(tempfile.gettempdir()) / f"parsya-test-{os.getpid()}.sqlite3"))
os.environ.setdefault("STUDIO_SQLITE_PATH", str(Path(tempfile.gettempdir()) / f"studio-test-{os.getpid()}.sqlite3"))
os.environ.setdefault("SEO_SQLITE_PATH", str(Path(tempfile.gettempdir()) / f"seo-test-{os.getpid()}.sqlite3"))
os.environ["SEO_SCHEDULER"] = "0"

import sys
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pytest  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402
from app import main as M  # noqa: E402
from app import seo, seo_providers as sp  # noqa: E402

client = TestClient(M.app)
SEO_DB = Path(os.environ["SEO_SQLITE_PATH"])

XML = """<?xml version="1.0" encoding="utf-8"?><yandexsearch version="1.0"><response><found priority="all">1200</found>
<results><grouping>
<group><doc><url>https://game-lead.ru/wheel</url><domain>game-lead.ru</domain><title>Колесо <hlword>фортуны</hlword></title></doc></group>
<group><doc><url>https://www.lassox.ru/products/wheel/</url><domain>www.lassox.ru</domain><title>Lasso</title></doc></group>
<group><doc><url>https://blog.wlab.pro/fortune/</url><domain>blog.wlab.pro</domain><title>WLab</title></doc></group>
<group><doc><url>https://lassox.ru/blog/x/</url><domain>lassox.ru</domain><title>Второй</title></doc></group>
</grouping></results></response></yandexsearch>"""


def _user(email: str, role: str) -> dict:
    with closing(M.connect()) as db:
        row = db.execute("SELECT id FROM users WHERE email=?", (email,)).fetchone()
        if row:
            uid = row["id"]
            db.execute("UPDATE users SET role=? WHERE id=?", (role, uid))
        else:
            uid = db.execute("INSERT INTO users(email,password_hash,role,is_active,created_at) VALUES(?,?,?,1,?)",
                             (email, M.hash_password("x" * 12), role, time.strftime("%Y-%m-%d %H:%M:%S"))).lastrowid
        db.commit()
        token = M.issue_user_token(db, uid)
        db.commit()
    return {"Authorization": f"Bearer {token}"}


ADMIN = _user("seo-admin@test", "superuser")
VIEWER = _user("seo-viewer@test", "marketer")


class FakeProvider:
    name, deferred = "yandex_sync", False
    calls = 0

    async def submit(self, query, region, depth, device):
        FakeProvider.calls += 1
        return None, sp.parse_yandex_xml(XML)

    async def fetch(self, ticket):
        return None


def test_parse_xml_and_positions_from_one_snapshot():
    res = sp.parse_yandex_xml(XML)
    assert [i.position for i in res.items] == [1, 2, 3, 4] and res.found == 1200
    assert res.items[0].title == "Колесо фортуны" and res.items[1].domain == "lassox.ru"
    pos = sp.positions_for(res.items, ["lassox.ru", "game-lead.ru", "wlab.pro", "widster.ru"])
    assert pos["lassox.ru"] == (2, "https://www.lassox.ru/products/wheel/")     # первое вхождение, www не мешает
    assert pos["game-lead.ru"][0] == 1 and pos["wlab.pro"][0] == 3                # поддомен считается за домен
    assert pos["widster.ru"] == (None, "")
    assert sp.parse_yandex_xml('<yandexsearch><response><error code="15">нет</error></response></yandexsearch>').items == []
    with pytest.raises(sp.SerpError):
        sp.parse_yandex_xml('<yandexsearch><response><error code="32">лимит</error></response></yandexsearch>')


def test_url_key_same_page():
    assert sp.url_key("https://www.lassox.ru/products/wheel/") == sp.url_key("http://lassox.ru/products/wheel?utm=1")
    assert sp.url_key("lassox.ru/a/") != sp.url_key("lassox.ru/b/")


def test_visibility():
    v = sp.visibility([(1, 100), (5, 10), (None, 50), (12, 0)])
    assert v["top3"] == 25.0 and v["top10"] == 50.0 and v["keywords"] == 4
    # 0.28*100 + 0.065*10 + 0 + 0.01*1 против 0.28*(100+10+50+1)
    assert v["weighted"] == round(100 * (28 + 0.65 + 0.01) / (0.28 * 161), 2)
    assert sp.visibility([]) == {"top3": 0.0, "top10": 0.0, "weighted": 0.0, "keywords": 0}


def test_yandex_cloud_body_and_auth():
    y = sp.YandexCloudSearch("b1gfolder", "AQVNkey", deferred=True)
    b = y.body("колесо фортуны", 213, 50)
    assert b["groupSpec"]["groupsOnPage"] == "50" and b["region"] == "213" and b["folderId"] == "b1gfolder"
    assert y._headers() == {"Authorization": "Api-Key AQVNkey"} and y.name == "yandex_deferred"
    assert y.decode(base64.b64encode(XML.encode()).decode()).startswith("<?xml")


def _xlsx() -> bytes:
    import openpyxl
    wb = openpyxl.Workbook()
    s = wb.active
    s.title = "Сводка"
    s.append(["Семантическое ядро"])
    s.append(["Кластер", "Страница", "URL", "Тип", "Приоритет", *[""] * 9, "Итоговый приоритет"])
    s.append(["K01", "Колесо для сайта", "/products/wheel/", "Ком", "P2", *[""] * 9, "P1 (продуктовая)"])
    k = wb.create_sheet("Ключи")
    k.append(["Запрос", "Частота (широкая)", "Кластер", "Роль", "В потенциал", "Интент", "Комментарий", "Точная", "Фразовая"])
    k.append(["Колесо фортуны для сайта", 81, "K01", "Главный", 1, "Коммерческий", "", 8, 10])
    k.append(["рулетка промокод", 429, "K01", "Доп", 0, "Смешанный", "", 1, None])
    k.append([])
    k.append(["Вывод: широкая частота по cookie-запросам завышена в 10–100 раз (хвосты, автоматические запросы)."])
    m = wb.create_sheet("Минус-слова")
    m.append(["Слова", "Почему"])
    m.append(["промокод, промокоды", "Игры"])
    t = wb.create_sheet("ТОП-10 Яндекса")
    t.append(["Кластер", "Запрос", "Позиция", "URL", "Title"])
    t.append(["K01", "колесо фортуны для сайта", 1, "game-lead.ru/wheel", "GL"])
    t.append(["K01", "колесо фортуны для сайта", 2, "lassox.ru/products/wheel/", "Lasso"])
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def _project(name="lassox", domain="lassox.ru") -> int:
    r = client.post("/api/v1/seo/projects", headers=ADMIN, json={"name": name, "domain": "https://" + domain + "/"})
    assert r.status_code == 200, r.text
    assert r.json()["domain"] == domain
    return r.json()["id"]


def test_api_import_positions_card_export_and_roles(monkeypatch):
    pid = _project()
    assert client.post(f"/api/v1/seo/projects/{pid}/competitors", headers=VIEWER, json={"domain": "x.ru"}).status_code == 403
    r = client.post(f"/api/v1/seo/projects/{pid}/competitors", headers=ADMIN, json={"domain": "game-lead.ru, wlab.pro"})
    assert [c["domain"] for c in r.json()["competitors"]] == ["game-lead.ru", "wlab.pro"]
    r = client.post(f"/api/v1/seo/projects/{pid}/import", headers=ADMIN, json={
        "filename": "lassox-seo-yadro.xlsx", "data_base64": base64.b64encode(_xlsx()).decode(), "import_serp_date": "2026-11-30"})
    assert r.status_code == 200, r.text
    n = r.json()
    assert n["keywords"] == 2 and n["clusters"] == 1 and n["minus"] == 2 and n["serp"] == 1
    kw = client.get(f"/api/v1/seo/projects/{pid}/keywords", headers=VIEWER).json()
    main = next(k for k in kw["keywords"] if k["phrase"] == "колесо фортуны для сайта")
    assert main["priority"] == "P1" and main["target_url"] == "/products/wheel/" and main["freq_exact"] == 8
    assert next(k for k in kw["keywords"] if k["phrase"] == "рулетка промокод")["minus_hit"] is True
    # снимок из файла → позиции нашего домена и конкурентов
    t = client.get(f"/api/v1/seo/projects/{pid}/positions?days=30", headers=VIEWER).json()
    assert t["dates"] == ["2026-11-30"]
    assert next(r for r in t["rows"] if r["id"] == main["id"])["positions"] == [2]
    gl = client.get(f"/api/v1/seo/projects/{pid}/positions?domain=game-lead.ru", headers=VIEWER).json()
    assert next(r for r in gl["rows"] if r["id"] == main["id"])["last"] == 1
    # ручной съём фейковым провайдером: минус-ключ не снимается, повтор за дату не дублирует
    monkeypatch.setattr(seo, "make_provider", lambda st, engine, mode: FakeProvider())
    monkeypatch.setattr(seo, "SUBMIT_PAUSE", 0)
    FakeProvider.calls = 0
    res = asyncio.run(seo.collect(SEO_DB, pid, "sync", "manual"))
    assert res["requests"] == 2 and FakeProvider.calls == 2        # 1 ключ × регионы 213, 225
    res2 = asyncio.run(seo.collect(SEO_DB, pid, "sync", "manual"))
    assert res2["requests"] == 0 and res2["skipped"] == 2
    with closing(sqlite3.connect(SEO_DB)) as c:
        assert c.execute("SELECT COUNT(*) FROM seo_snapshots WHERE date=?", (seo.today(),)).fetchone()[0] == 2
    vis = client.get(f"/api/v1/seo/projects/{pid}/visibility?region=213", headers=VIEWER).json()
    s = {x["domain"]: x["last"] for x in vis["series"]}
    assert s["game-lead.ru"]["top3"] == 100.0 and s["lassox.ru"]["top10"] == 100.0
    card = client.get(f"/api/v1/seo/projects/{pid}/keywords/{main['id']}/card", headers=VIEWER).json()
    assert len(card["history"]["lassox.ru"]) == 2 and card["snapshots"][0]["items"][0]["domain"] == "game-lead.ru"
    assert card["url_changes"] == [] and card["cannibalization"] is False
    x = client.get(f"/api/v1/seo/projects/{pid}/export?view=positions&fmt=xlsx", headers=VIEWER)
    assert x.status_code == 200 and x.content[:2] == b"PK"
    cs = client.get(f"/api/v1/seo/projects/{pid}/export?view=keywords&fmt=csv", headers=VIEWER)
    assert "колесо фортуны для сайта" in cs.content.decode("utf-8-sig")


def test_budget_stops_collection(monkeypatch):
    pid = _project("budget", "budget-test.ru")
    client.post(f"/api/v1/seo/projects/{pid}/keywords", headers=ADMIN, json={"phrases": "раз\nдва\nтри"})
    client.put(f"/api/v1/seo/projects/{pid}/settings", headers=ADMIN, json={"budget_rub": 1.0, "price_yandex_sync": 400})
    monkeypatch.setattr(seo, "make_provider", lambda st, engine, mode: FakeProvider())
    monkeypatch.setattr(seo, "SUBMIT_PAUSE", 0)
    res = asyncio.run(seo.collect(SEO_DB, pid, "sync", "manual"))
    assert res["requests"] == 2 and any("Бюджет" in n for n in res["notes"])     # 0.4 ₽ × 2 = 0.8, третий не влезает
    t = client.get(f"/api/v1/seo/projects/{pid}/tasks", headers=VIEWER).json()
    assert t["spent_month"] == 0.8 and t["tasks"][0]["requests"] == 2


def test_secrets_encrypted_and_masked():
    pid = _project("secrets", "secrets-test.ru")
    r = client.put(f"/api/v1/seo/projects/{pid}/settings", headers=ADMIN, json={"yc_api_key": "AQVN-secret-123456", "yc_folder_id": "b1g"})
    assert r.json()["settings"]["yc_api_key"] == "••••3456"
    with closing(sqlite3.connect(SEO_DB)) as c:
        raw = c.execute("SELECT value FROM seo_settings WHERE project_id=? AND key='yc_api_key'", (pid,)).fetchone()[0]
    assert "AQVN" not in raw and "enc:" in raw
    client.put(f"/api/v1/seo/projects/{pid}/settings", headers=ADMIN, json={"yc_api_key": "••••3456"})   # маска не затирает
    with closing(seo.connect(SEO_DB)) as c:
        assert seo.get_settings(c, pid, reveal=True)["yc_api_key"] == "AQVN-secret-123456"


def test_alerts():
    pid = _project("alerts", "alerts-test.ru")
    with closing(seo.connect(SEO_DB)) as c:
        kid = c.execute("INSERT INTO seo_keywords(project_id,phrase,priority,created_at) VALUES(?,?,?,?)", (pid, "ключ п1", "P1", time.time())).lastrowid
        kid2 = c.execute("INSERT INTO seo_keywords(project_id,phrase,priority,created_at) VALUES(?,?,?,?)", (pid, "ключ п3", "P3", time.time())).lastrowid
        rows = [(kid, "2026-11-29", 2, "https://alerts-test.ru/a"), (kid, "2026-11-30", 6, "https://alerts-test.ru/b"),
                (kid2, "2026-11-29", 8, "https://alerts-test.ru/c"), (kid2, "2026-11-30", None, "")]
        for k, d, p, u in rows:
            c.execute("INSERT INTO seo_positions(keyword_id,domain,date,engine,region,position,url) VALUES(?,?,?,?,?,?,?)",
                      (k, "alerts-test.ru", d, "yandex", 213, p, u))
        c.commit()
        lines = seo.build_alerts(c, pid, "2026-11-30")
    text = "\n".join(lines)
    assert "P1 «ключ п1»: 2 → 6" in text and "сменилась релевантная страница" in text
    assert "«ключ п3» вышел из ТОП-10: 8 → нет в ТОП" in text


def test_alerts_wait_for_running_collection():
    pid = _project("alerts-run", "alerts-run.ru")
    with closing(seo.connect(SEO_DB)) as c:
        kid = c.execute("INSERT INTO seo_keywords(project_id,phrase,created_at) VALUES(?,?,?)", (pid, "к", time.time())).lastrowid
        c.execute("INSERT INTO seo_snapshots(keyword_id,date,engine,region,device,provider,status,created_at) "
                  "VALUES(?,?,'yandex',213,'desktop','yandex_sync','done',?)", (kid, seo.today(), time.time()))
        tid = c.execute("INSERT INTO seo_tasks(project_id,kind,date,started_at) VALUES(?,?,?,?)", (pid, "daily", seo.today(), time.time())).lastrowid
        c.commit()
    assert asyncio.run(seo.maybe_alert(SEO_DB, pid, seo.today(), None)) is False      # съём ещё идёт
    with closing(seo.connect(SEO_DB)) as c:
        c.execute("UPDATE seo_tasks SET finished_at=? WHERE id=?", (time.time(), tid))
        c.commit()
    assert asyncio.run(seo.maybe_alert(SEO_DB, pid, seo.today(), None)) is True


def test_csv_import_generic():
    data = "Запрос;Кластер;Целевой URL;Приоритет\nвиджет колесо;K01;/w/;P1\n".encode("utf-8")
    parsed = seo.parse_import("keys.csv", data)
    assert parsed["keywords"][0] == {"phrase": "виджет колесо", "cluster": "K01", "target_url": "/w/", "priority": "P1",
                                     "freq_exact": None, "freq_phrase": None, "freq_broad": None}


def test_visibility_skips_partial_days():
    pid = _project("cover", "cover-test.ru")
    with closing(seo.connect(SEO_DB)) as c:
        ids = [c.execute("INSERT INTO seo_keywords(project_id,phrase,created_at) VALUES(?,?,?)", (pid, f"к{i}", time.time())).lastrowid for i in range(5)]
        for kid in ids:   # полный съём
            c.execute("INSERT INTO seo_positions(keyword_id,domain,date,engine,region,position,url) VALUES(?,?,?,?,?,?,?)",
                      (kid, "cover-test.ru", "2026-12-02", "yandex", 213, 5, ""))
        c.execute("INSERT INTO seo_positions(keyword_id,domain,date,engine,region,position,url) VALUES(?,?,?,?,?,?,?)",
                  (ids[0], "cover-test.ru", "2026-12-01", "yandex", 213, 1, ""))   # пробный запрос по одному ключу
        c.commit()
        v = seo.visibility_series(c, pid, "yandex", 213, 30)
    assert v["dates"] == ["2026-12-02"]
