"""SEO: подключение Яндекс ID из ЛК — приложение, старт, callback, автопоиск счётчика и целей, продление."""
import asyncio
import time
from contextlib import closing
from urllib.parse import parse_qs, urlsplit

import test_seo as T
from app import seo, seo_oauth as so

client, ADMIN, VIEWER, SEO_DB = T.client, T.ADMIN, T.VIEWER, T.SEO_DB


def test_oauth_flow(monkeypatch):
    pid = T._project("oauth", "oauth-test.ru")
    assert client.post(f"/api/v1/seo/projects/{pid}/oauth/start", headers=ADMIN).status_code == 422      # приложения ещё нет
    assert client.put("/api/v1/seo/oauth/app", headers=VIEWER, json={"client_id": "a" * 32}).status_code == 403
    r = client.put("/api/v1/seo/oauth/app", headers=ADMIN, json={"client_id": "cid0123456789abcdef", "client_secret": "sec0123456789",
                                                                  "mode": "callback"})
    assert r.status_code == 200 and r.json()["has_secret"] and r.json()["redirect_uri"].endswith("/api/v1/seo/oauth/callback")
    with closing(seo.connect(SEO_DB)) as c:
        raw = c.execute("SELECT value FROM seo_settings WHERE project_id=0 AND key='oauth_client_secret'").fetchone()[0]
    assert "sec0123456789" not in raw
    url = client.post(f"/api/v1/seo/projects/{pid}/oauth/start", headers=ADMIN).json()["url"]
    q = parse_qs(urlsplit(url).query)
    assert url.startswith(so.AUTHORIZE_URL) and q["client_id"] == ["cid0123456789abcdef"] and q["response_type"] == ["code"]
    state = q["state"][0]
    calls = {}

    async def fake_exchange(cid, secret, data, http=None):
        calls["exchange"] = (cid, secret, data)
        return {"access_token": "y0_AT_tok", "refresh_token": "1:RT", "expires_in": 31536000}

    async def fake_login(token):
        return "seo.owner"

    async def fake_after(path, pid_, token, notify=None):
        calls["after"] = (pid_, token)
    monkeypatch.setattr(so, "exchange", fake_exchange)
    monkeypatch.setattr(so, "yandex_login", fake_login)
    monkeypatch.setattr(so, "after_connect", fake_after)
    r = client.get(f"/api/v1/seo/oauth/callback?code=123456&state={state}", follow_redirects=False)
    assert r.status_code == 303 and r.headers["location"].endswith("#seo-settings&oauth=ok")
    assert calls["exchange"] == ("cid0123456789abcdef", "sec0123456789", {"grant_type": "authorization_code", "code": "123456"})
    st = client.get(f"/api/v1/seo/projects/{pid}/oauth", headers=VIEWER).json()
    assert st["connected"] and st["via_oauth"] and st["login"] == "seo.owner" and st["expires_at"] > time.time() + 300 * 86400
    with closing(seo.connect(SEO_DB)) as c:
        rv = seo.get_settings(c, pid, reveal=True)
    assert rv["wm_token"] == rv["metrika_token"] == "y0_AT_tok" and rv["oauth_refresh"] == "1:RT"
    # state одноразовый; отказ пользователя
    assert client.get(f"/api/v1/seo/oauth/callback?code=1&state={state}", follow_redirects=False).headers["location"].endswith("oauth=expired")
    st2 = parse_qs(urlsplit(client.post(f"/api/v1/seo/projects/{pid}/oauth/start", headers=ADMIN).json()["url"]).query)["state"][0]
    assert client.get(f"/api/v1/seo/oauth/callback?error=access_denied&state={st2}", follow_redirects=False).headers["location"].endswith("oauth=denied")
    # продление за 30 дней до истечения
    with closing(seo.connect(SEO_DB)) as c:
        seo.put_settings(c, pid, {"oauth_expires_at": time.time() + 10 * 86400})
        c.commit()

    async def fake_refresh(cid, secret, data, http=None):
        assert data == {"grant_type": "refresh_token", "refresh_token": "1:RT"}
        return {"access_token": "y0_NEW", "refresh_token": "1:RT2", "expires_in": 31536000}
    monkeypatch.setattr(so, "exchange", fake_refresh)
    assert asyncio.run(so.refresh_if_needed(SEO_DB, pid)) is True
    with closing(seo.connect(SEO_DB)) as c:
        assert seo.get_settings(c, pid, reveal=True)["wm_token"] == "y0_NEW"
    assert asyncio.run(so.refresh_if_needed(SEO_DB, pid)) is False      # теперь до истечения далеко


def test_oauth_paste_code(monkeypatch):
    """Приложение с Redirect URI verification_code: ссылка без redirect_uri, код вставляют в ЛК."""
    pid = T._project("oauth-code", "oauth-code.ru")
    client.put("/api/v1/seo/oauth/app", headers=ADMIN, json={"client_id": "cid0123456789abcdef", "client_secret": "••••", "mode": "code"})
    r = client.post(f"/api/v1/seo/projects/{pid}/oauth/start", headers=ADMIN).json()
    assert r["mode"] == "code" and "redirect_uri" not in parse_qs(urlsplit(r["url"]).query)
    got = {}

    async def fake_exchange(cid, secret, data, http=None):
        got["data"] = data
        return {"access_token": "y0_CODE", "expires_in": 31536000}

    async def fake_login(token):
        return ""

    async def fake_after(path, pid_, token, notify=None):
        got["after"] = token
    monkeypatch.setattr(so, "exchange", fake_exchange)
    monkeypatch.setattr(so, "yandex_login", fake_login)
    monkeypatch.setattr(so, "after_connect", fake_after)
    assert client.post(f"/api/v1/seo/projects/{pid}/oauth/code", headers=VIEWER, json={"code": "1234567"}).status_code == 403
    res = client.post(f"/api/v1/seo/projects/{pid}/oauth/code", headers=ADMIN, json={"code": " 1234567 "}).json()
    assert res["connected"] and got["data"] == {"grant_type": "authorization_code", "code": "1234567"}
    assert client.get(f"/api/v1/seo/projects/{pid}/oauth", headers=VIEWER).json()["connected"]


def test_autodetect_counter_and_goals(monkeypatch):
    pid = T._project("detect", "detect-test.ru")

    async def fake_get(token, path, http=None):
        if path.startswith("/counters"):
            return {"counters": [{"id": 1, "site": "other.ru"}, {"id": 777, "site": "www.detect-test.ru", "name": "Сайт"}]}
        assert path == "/counter/777/goals"
        return {"goals": [{"id": 11, "name": "Регистрация"}, {"id": 12, "name": "Оплата"}]}
    monkeypatch.setattr(so, "metrika_get", fake_get)
    r = asyncio.run(so.autodetect(SEO_DB, pid, "tok"))
    assert r["set"] == {"metrika_counter": "777", "metrika_goals": "11,12"}
    r2 = asyncio.run(so.autodetect(SEO_DB, pid, "tok"))                    # уже заданы — не перетираем
    assert r2["set"] == {}
