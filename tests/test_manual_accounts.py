"""Ручное добавление Яндекс-аккаунтов из ЛК (2026-11-30)."""
import os
import tempfile
import time
from pathlib import Path

os.environ.setdefault("PARSYA_ADMIN_USER", "test-admin")
os.environ.setdefault("PARSYA_ADMIN_PASSWORD", "test-password-do-not-use")
os.environ.setdefault("PARSYA_SECRET_KEY", "test-secret-key-that-is-long-enough-00000000")
os.environ.setdefault("PARSYA_WORKER_TOKEN", "test-worker-token-that-is-long-enough-00000000")
os.environ.setdefault("PARSYA_COOKIE_SECURE", "0")
os.environ.setdefault("PARSYA_SQLITE_PATH", str(Path(tempfile.gettempdir()) / f"parsya-test-{os.getpid()}.sqlite3"))

import sys
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from fastapi.testclient import TestClient
import app.main as m
import app.manual_accounts as ma

client = TestClient(m.app)
TOKEN = "addavto-test-token-long-enough-000000"
A = {"Authorization": f"Bearer {TOKEN}"}


class _Resp:
    def raise_for_status(self):
        pass

    def json(self):
        return {"items": [{"id": 5}]}


def _setup(monkeypatch, uid=1):
    monkeypatch.setattr(m, "ADDAVTO_TOKEN", TOKEN)
    m.app.dependency_overrides[m.public_api_principal] = lambda: {"kind": "user", "user_id": uid, "email": "u@x", "role": "user"}
    monkeypatch.setattr(ma.httpx, "get", lambda *a, **k: _Resp())
    ma._SESSIONS.clear()
    started = []
    monkeypatch.setattr(ma, "_run", lambda sid, payload: started.append(payload))
    return started


def teardown_function(_):
    m.app.dependency_overrides.clear()
    ma._SESSIONS.clear()


def _start(**kw):
    return client.post("/api/v1/manual-accounts/start", json={"connection_id": 5, "mode": "main", **kw})


def test_inn_checksum():
    assert ma.valid_inn("7707083893") and ma.valid_inn("500100732259")
    assert not ma.valid_inn("7707083894") and not ma.valid_inn("123") and not ma.valid_inn("500100732258")


def test_session_flow_and_privacy(monkeypatch):
    started = _setup(monkeypatch)
    r = _start(mode="org", org_inn="7707083893", org_phone="+79990000000")
    assert r.status_code == 202, r.text
    sid = r.json()["session_id"]
    time.sleep(0.2)
    assert started[0]["mode"] == "org" and started[0]["org_inn"] == "7707083893" and started[0]["connection_id"] == 5
    assert _start().status_code == 409  # второй сеанс того же человека
    url = f"/api/v1/manual-accounts/sessions/{sid}"
    assert client.post(url + "/command", json={"action": "text", "text": "secret"}).status_code == 200
    assert client.post(url + "/command", json={"action": "click"}).status_code == 422
    assert client.post(url + "/command", json={"action": "scroll", "dy": 99999}).status_code == 422
    s = client.post(f"/api/addavto/manual-login/{sid}/state", headers=A, json={"phase": "login", "screenshot_b64": "AAA"}).json()
    assert s["commands"][0]["text"] == "secret" and not s["cancelled"]
    # выданная команда стёрта
    assert client.post(f"/api/addavto/manual-login/{sid}/state", headers=A, json={}).json()["commands"] == []
    assert client.get(url).json()["screenshot_b64"] == "AAA" and "commands" not in client.get(url).json()
    # чужой сеанс не виден и не управляется
    m.app.dependency_overrides[m.public_api_principal] = lambda: {"kind": "user", "user_id": 2, "email": "z@x", "role": "user"}
    assert client.get(url).status_code == 404
    assert client.post(url + "/command", json={"action": "refresh"}).status_code == 404
    m.app.dependency_overrides[m.public_api_principal] = lambda: {"kind": "user", "user_id": 1, "email": "u@x", "role": "user"}
    client.post(url + "/cancel")
    assert client.post(f"/api/addavto/manual-login/{sid}/state", headers=A, json={}).json()["cancelled"]


def test_rejects(monkeypatch):
    _setup(monkeypatch)
    assert _start(connection_id=6).status_code == 404
    assert _start(mode="org", org_inn="7707083894").status_code == 422
    assert _start(mode="x").status_code == 422
    assert _start(mode="org").status_code == 422  # организацию без ИНН не создать
    assert client.post("/api/addavto/manual-login/zzz/state", json={}).status_code == 401
    # неизвестный (после рестарта сервиса) сеанс — скрипту велено закрыться
    assert client.post("/api/addavto/manual-login/zzz/state", headers=A, json={}).json()["cancelled"]


def test_provision_passes_bound(monkeypatch):
    _setup(monkeypatch)
    calls = []
    monkeypatch.setattr(m, "_run_addavto_selenium_script",
                        lambda script, args, stdin, t, d: (calls.append(stdin) or {"account_id": 1}, None, ""))
    client.post("/api/addavto/provision-direct-account", headers=A, json={"clickru": {"connection_id": 5}, "bound": True})
    client.post("/api/addavto/provision-direct-account", headers=A, json={"clickru": {"connection_id": 5}})
    assert calls[0]["bound"] is True and "bound" not in calls[1]
