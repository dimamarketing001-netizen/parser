"""SEO: подключение Яндекс ID из ЛК (2026-12-02) — токены Вебмастера и Метрики без ручного копирования.

Приложение OAuth (одно на платформу) создаёт владелец на oauth.yandex.ru: платформа «веб-сервисы», доступы
webmaster:hostinfo и metrika:read, Redirect URI — <адрес ЛК>/api/v1/seo/oauth/callback. ClientID и секрет
вписывает создатель в ЛК (SEO → Настройки → «Приложение Яндекс OAuth»); секрет хранится зашифрованным.

Поток: «Подключить Яндекс ID» в проекте → oauth.yandex.ru/authorize (response_type=code, state) → callback меняет
code на токен (oauth.yandex.ru/token) → токен пишется в проект как токен Вебмастера и Метрики → автоматически:
счётчик Метрики по домену проекта и его цели (если не заданы), затем синхронизация Вебмастера, Метрики и ссылок.
Токен продлевается refresh_token'ом за 30 дней до истечения (раз в сутки, вместе с отчётами).
"""
from __future__ import annotations

import asyncio
import os
import secrets
import time
from contextlib import closing
from pathlib import Path
from typing import Any, Callable
from urllib.parse import urlencode

import httpx
from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import RedirectResponse
from pydantic import BaseModel, Field

from . import seo
from . import seo_providers as sp

AUTHORIZE_URL = "https://oauth.yandex.ru/authorize"
TOKEN_URL = "https://oauth.yandex.ru/token"
METRIKA_MGMT = "https://api-metrika.yandex.net/management/v1"
STATE_TTL = 900
APP = 0          # project_id для настроек уровня платформы (приложение OAuth)
LK_PATH = "/app/ad-intelligence.html"

OAUTH_SCHEMA = """
CREATE TABLE IF NOT EXISTS seo_oauth_states (state TEXT PRIMARY KEY, project_id INTEGER NOT NULL, user_id INTEGER,
    created_at REAL NOT NULL);
"""


def init_oauth(path: Path) -> None:
    with closing(seo.connect(path)) as c:
        c.executescript(OAUTH_SCHEMA)
        c.commit()


def public_base(request: Request | None = None) -> str:
    base = (os.environ.get("SEO_PUBLIC_BASE") or "").rstrip("/")
    if base:
        return base
    if request is not None:
        proto = request.headers.get("x-forwarded-proto") or request.url.scheme
        host = request.headers.get("x-forwarded-host") or request.headers.get("host") or request.url.netloc
        return f"{proto}://{host}"
    return "https://xn--80ak2afbe.xn--b1ajdba5acbodeeeaj1qb.xn--p1ai"


def app_settings(c, reveal: bool = False) -> dict[str, Any]:
    st = seo.get_settings(c, APP, reveal=reveal)
    return {"client_id": st.get("oauth_client_id") or "", "client_secret": st.get("oauth_client_secret") or "",
            # code — у приложения Redirect URI https://oauth.yandex.ru/verification_code: Яндекс показывает код, его вставляют в ЛК;
            # callback — Redirect URI на наш адрес, возврат в ЛК сам (2026-12-02)
            "mode": st.get("oauth_mode") or "code"}


async def connect_with_code(path: Path, pid: int, code: str, notify: Callable | None = None) -> dict[str, Any]:
    """Обменять код (из callback или вставленный вручную) на токен, сохранить, запустить автопоиск и синхронизацию."""
    with closing(seo.connect(path)) as c:
        a = app_settings(c, reveal=True)
    j = await exchange(a["client_id"], a["client_secret"], {"grant_type": "authorization_code", "code": code.strip()})
    login = await yandex_login(j["access_token"])
    save_token(path, pid, j, login)
    seo._bg_tasks.add(asyncio.get_event_loop().create_task(after_connect(path, pid, j["access_token"], notify)))
    return {"connected": True, "login": login}


async def exchange(cid: str, secret: str, data: dict[str, str], http: httpx.AsyncClient | None = None) -> dict[str, Any]:
    cl = http or httpx.AsyncClient(timeout=30)
    try:
        r = await cl.post(TOKEN_URL, data={**data, "client_id": cid, "client_secret": secret})
    finally:
        if http is None:
            await cl.aclose()
    j = r.json() if r.headers.get("content-type", "").startswith("application/json") else {}
    if r.status_code >= 400 or not j.get("access_token"):
        raise HTTPException(status_code=502, detail=f"Яндекс OAuth: {j.get('error_description') or j.get('error') or r.text[:200]}")
    return j


async def metrika_get(token: str, path: str, http: httpx.AsyncClient | None = None) -> dict[str, Any]:
    cl = http or httpx.AsyncClient(timeout=30)
    try:
        r = await cl.get(METRIKA_MGMT + path, headers={"Authorization": f"OAuth {token}"})
    finally:
        if http is None:
            await cl.aclose()
    if r.status_code >= 400:
        raise RuntimeError(f"Метрика {r.status_code}: {r.text[:200]}")
    return r.json()


async def autodetect(path: Path, pid: int, token: str) -> dict[str, Any]:
    """Счётчик Метрики по домену проекта и его цели — только если в настройках ещё пусто."""
    with closing(seo.connect(path)) as c:
        p = c.execute("SELECT * FROM seo_projects WHERE id=?", (pid,)).fetchone()
        st = seo.get_settings(c, pid)
    out: dict[str, Any] = {}
    try:
        counters = (await metrika_get(token, "/counters?per_page=1000")).get("counters") or []
        match = [x for x in counters if sp.domain_match(sp.norm_host(str(x.get("site") or "")), p["domain"])
                 or sp.domain_match(p["domain"], sp.norm_host(str(x.get("site") or "")))]
        out["counters"] = [{"id": x.get("id"), "site": x.get("site"), "name": x.get("name")} for x in counters][:50]
        counter = str(st.get("metrika_counter") or "") or (str(match[0]["id"]) if match else "")
        upd: dict[str, Any] = {}
        if counter and not st.get("metrika_counter"):
            upd["metrika_counter"] = counter
        if counter and not st.get("metrika_goals"):
            goals = (await metrika_get(token, f"/counter/{counter}/goals")).get("goals") or []
            upd["metrika_goals"] = ",".join(str(g["id"]) for g in goals[:9] if g.get("id"))
            out["goals"] = [{"id": g.get("id"), "name": g.get("name")} for g in goals]
        if upd:
            with closing(seo.connect(path)) as c:
                seo.put_settings(c, pid, upd)
                c.commit()
        out["set"] = upd
    except Exception as exc:  # noqa: BLE001
        out["error"] = str(exc)[:200]
    return out


async def after_connect(path: Path, pid: int, token: str, notify: Callable | None = None) -> None:
    from . import seo_links, seo_reports
    det = await autodetect(path, pid, token)
    for name, coro in (("Вебмастер: ссылки", seo_links.sync_webmaster(path, pid)),
                       ("Вебмастер: запросы", seo_reports.sync_webmaster_stats(path, pid)),
                       ("Метрика", seo_reports.sync_metrika(path, pid))):
        try:
            await asyncio.wait_for(coro, 1800)
        except Exception as exc:  # noqa: BLE001
            print(f"[seo] после подключения Яндекс ID, {name}: {type(exc).__name__}: {exc}", flush=True)
    print(f"[seo] Яндекс ID подключён к проекту {pid}: {det.get('set')}", flush=True)


async def refresh_if_needed(path: Path, pid: int) -> bool:
    """Продлить токен за 30 дней до истечения (refresh_token)."""
    with closing(seo.connect(path)) as c:
        st = seo.get_settings(c, pid, reveal=True)
        app = app_settings(c, reveal=True)
    exp = float(st.get("oauth_expires_at") or 0)
    if not st.get("oauth_refresh") or not exp or exp - time.time() > 30 * 86400 or not app["client_id"]:
        return False
    j = await exchange(app["client_id"], app["client_secret"], {"grant_type": "refresh_token", "refresh_token": st["oauth_refresh"]})
    save_token(path, pid, j, st.get("oauth_login") or "")
    return True


async def yandex_login(token: str) -> str:
    """Логин аккаунта (login.yandex.ru/info) — для подписи «подключён как …»; без доступа login:info — пусто."""
    try:
        async with httpx.AsyncClient(timeout=15) as cl:
            r = await cl.get("https://login.yandex.ru/info?format=json", headers={"Authorization": f"OAuth {token}"})
        return (r.json().get("login") or "") if r.status_code == 200 else ""
    except (httpx.HTTPError, ValueError):
        return ""


def save_token(path: Path, pid: int, j: dict[str, Any], login: str = "") -> None:
    exp = time.time() + int(j.get("expires_in") or 0) if j.get("expires_in") else 0
    with closing(seo.connect(path)) as c:
        seo.put_settings(c, pid, {"wm_token": j["access_token"], "metrika_token": j["access_token"],
                                  "oauth_refresh": j.get("refresh_token") or "", "oauth_expires_at": exp,
                                  "oauth_login": login, "oauth_connected_at": time.time()})
        c.commit()


class AppIn(BaseModel):
    client_id: str = Field(min_length=10, max_length=64)
    client_secret: str = Field(default="", max_length=128)
    mode: str = Field(default="code", pattern="^(code|callback)$")


class CodeIn(BaseModel):
    code: str = Field(min_length=4, max_length=64)


def register(router: APIRouter, path: Path, principal_dep: Callable, user: Callable, editor: Callable, proj: Callable,
             notify: Callable | None = None) -> None:
    init_oauth(path)

    def need_editor(principal: dict = Depends(principal_dep)) -> dict:
        editor(principal)
        return principal

    def need_user(principal: dict = Depends(principal_dep)) -> dict:
        user(principal)
        return principal

    @router.get("/oauth/app")
    def get_app(request: Request, principal: dict = Depends(need_user)):
        with closing(seo.connect(path)) as c:
            a = app_settings(c)
        return {"client_id": a["client_id"], "has_secret": bool(a["client_secret"]), "mode": a["mode"],
                "verification_uri": "https://oauth.yandex.ru/verification_code",
                "redirect_uri": public_base(request) + "/api/v1/seo/oauth/callback", "can_edit": principal.get("role") == "superuser",
                "scopes": ["webmaster:hostinfo", "metrika:read"]}

    @router.put("/oauth/app")
    def put_app(body: AppIn, request: Request, principal: dict = Depends(need_editor)):
        if principal.get("role") != "superuser":
            raise HTTPException(status_code=403, detail="Приложение Яндекс OAuth настраивает создатель")
        with closing(seo.connect(path)) as c:
            data = {"oauth_client_id": body.client_id.strip(), "oauth_mode": body.mode}
            if body.client_secret and not body.client_secret.startswith("••••"):
                data["oauth_client_secret"] = body.client_secret.strip()
            seo.put_settings(c, APP, data)
            c.commit()
        return get_app(request, principal)

    @router.get("/projects/{pid}/oauth")
    def status(pid: int, principal: dict = Depends(need_user)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
            st = seo.get_settings(c, pid)
            a = app_settings(c)
        return {"connected": bool(st.get("wm_token")), "via_oauth": bool(st.get("oauth_connected_at")),
                "connected_at": st.get("oauth_connected_at") or None, "expires_at": st.get("oauth_expires_at") or None,
                "login": st.get("oauth_login") or "", "app_ready": bool(a["client_id"] and a["client_secret"]),
                "metrika_counter": st.get("metrika_counter"), "metrika_goals": st.get("metrika_goals")}

    @router.post("/projects/{pid}/oauth/start")
    def start(pid: int, request: Request, principal: dict = Depends(need_editor)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
            a = app_settings(c, reveal=True)
            if not a["client_id"] or not a["client_secret"]:
                raise HTTPException(status_code=422, detail="Не настроено приложение Яндекс OAuth (Настройки SEO → «Приложение Яндекс OAuth»)")
            state = secrets.token_urlsafe(24)
            c.execute("DELETE FROM seo_oauth_states WHERE created_at<?", (time.time() - STATE_TTL,))
            c.execute("INSERT INTO seo_oauth_states(state,project_id,user_id,created_at) VALUES(?,?,?,?)",
                      (state, pid, principal.get("user_id"), time.time()))
            c.commit()
        q = {"response_type": "code", "client_id": a["client_id"], "state": state, "force_confirm": "yes"}
        if a["mode"] == "callback":
            q["redirect_uri"] = public_base(request) + "/api/v1/seo/oauth/callback"
        # mode=code: redirect_uri не передаём — Яндекс берёт адрес приложения (verification_code) и показывает код
        return {"url": AUTHORIZE_URL + "?" + urlencode(q), "mode": a["mode"]}

    @router.post("/projects/{pid}/oauth/code")
    async def paste_code(pid: int, body: CodeIn, principal: dict = Depends(need_editor)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
            a = app_settings(c, reveal=True)
        if not a["client_id"] or not a["client_secret"]:
            raise HTTPException(status_code=422, detail="Не настроено приложение Яндекс OAuth")
        return await connect_with_code(path, pid, body.code, notify)

    @router.get("/oauth/callback")
    async def callback(request: Request, code: str = "", state: str = "", error: str = "", error_description: str = ""):
        lk = public_base(request) + LK_PATH + "#seo-settings"
        with closing(seo.connect(path)) as c:
            row = c.execute("SELECT * FROM seo_oauth_states WHERE state=?", (state,)).fetchone()
            c.execute("DELETE FROM seo_oauth_states WHERE state=?", (state,))
            c.commit()
            a = app_settings(c, reveal=True)
        if not row or time.time() - row["created_at"] > STATE_TTL:
            return RedirectResponse(lk + "&oauth=expired", status_code=303)
        if error or not code:
            return RedirectResponse(lk + "&oauth=denied", status_code=303)
        try:
            await connect_with_code(path, int(row["project_id"]), code, notify)
        except HTTPException:
            return RedirectResponse(lk + "&oauth=error", status_code=303)
        return RedirectResponse(lk + "&oauth=ok", status_code=303)

    @router.post("/projects/{pid}/oauth/disconnect")
    def disconnect(pid: int, principal: dict = Depends(need_editor)):
        with closing(seo.connect(path)) as c:
            proj(c, pid)
            for k in ("wm_token", "metrika_token", "oauth_refresh", "oauth_login"):
                c.execute("DELETE FROM seo_settings WHERE project_id=? AND key=?", (pid, k))
            for k in ("oauth_expires_at", "oauth_connected_at"):
                c.execute("DELETE FROM seo_settings WHERE project_id=? AND key=?", (pid, k))
            c.commit()
        return {"disconnected": True}
