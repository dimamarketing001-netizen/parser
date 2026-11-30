"""Ручное добавление Яндекс-аккаунтов из ЛК «Реклама» (2026-11-30).

Человек входит в Яндекс ID в Chrome на ПК (WSL) через живой экран в ЛК;
скрипт ParsYa manual_account_login.py сохраняет cookies и, в режиме org,
создаёт организацию. Аккаунт сразу привязан к подключению Click.ru.

Экран входа и ввод — личные: сеанс видит только тот, кто его начал, всё
хранится в памяти процесса, команды (в них бывает пароль) стираются сразу
после выдачи скрипту и никуда не пишутся.
"""
from __future__ import annotations

import json
import os
import re
import secrets
import signal
import subprocess
import threading
import time
from pathlib import Path
from typing import Any, Callable, Literal

import httpx
from fastapi import APIRouter, Depends, Header, HTTPException
from pydantic import BaseModel, Field

PARSYA_ROOT = Path(__file__).resolve().parent.parent.parent
SCRIPT = "manual_account_login.py"
SESSION_SECONDS = 1200
MAX_ACTIVE = 3
_SID_RE = re.compile(r"^[A-Za-z0-9_-]{16,64}$")
_LOGIN_RE = re.compile(r"^[A-Za-z0-9._%+@-]{1,128}$")
_SESSIONS: dict[str, dict[str, Any]] = {}
_LOCK = threading.Lock()


class StartIn(BaseModel):
    connection_id: int = Field(ge=1)
    mode: Literal["main", "org"]
    login: str = Field(default="", max_length=128)
    org_inn: str = Field(default="", max_length=14)
    org_phone: str = Field(default="", max_length=30)
    org_email: str = Field(default="", max_length=120)


class CommandIn(BaseModel):
    action: Literal["click", "drag", "key", "text", "refresh", "scroll"]
    dy: float | None = Field(default=None, ge=-3000, le=3000)
    x_ratio: float | None = Field(default=None, ge=0, le=1)
    y_ratio: float | None = Field(default=None, ge=0, le=1)
    to_x_ratio: float | None = Field(default=None, ge=0, le=1)
    to_y_ratio: float | None = Field(default=None, ge=0, le=1)
    key: str = Field(default="", max_length=20)
    text: str = Field(default="", max_length=500)


class StateIn(BaseModel):
    phase: str = Field(default="", max_length=20)
    message: str = Field(default="", max_length=500)
    interactive: bool = True
    url: str = Field(default="", max_length=2000)
    screenshot_b64: str = Field(default="", max_length=4_000_000)
    viewport_width: int = 0
    viewport_height: int = 0


class BindIn(BaseModel):
    connection_id: int = Field(ge=1)
    mode: Literal["main", "org"]


def valid_inn(inn: str) -> bool:
    """Контрольные цифры ИНН (10 — юрлицо, 12 — ИП/самозанятый)."""
    if not re.fullmatch(r"\d{10}|\d{12}", inn):
        return False
    d = [int(x) for x in inn]

    def check(weights: list[int]) -> int:
        return sum(w * x for w, x in zip(weights, d)) % 11 % 10
    if len(d) == 10:
        return check([2, 4, 10, 3, 5, 9, 4, 6, 8]) == d[9]
    return (check([7, 2, 4, 10, 3, 5, 9, 4, 6, 8]) == d[10]
            and check([3, 7, 2, 4, 10, 3, 5, 9, 4, 6, 8]) == d[11])


def _gc() -> None:
    cutoff = time.time() - 3600
    for sid in [s for s, v in _SESSIONS.items() if not v["active"] and v["touched"] < cutoff]:
        _SESSIONS.pop(sid, None)


def _run(sid: str, payload: dict[str, Any]) -> None:
    """Поток: процесс скрипта от старта до результата."""
    result: dict[str, Any] = {}
    error = ""
    proc = None
    try:
        env = dict(os.environ)
        env.setdefault("DISPLAY", ":0")
        env.setdefault("WAYLAND_DISPLAY", "wayland-0")
        proc = subprocess.Popen(
            [str(PARSYA_ROOT / ".venv" / "bin" / "python3"), str(PARSYA_ROOT / SCRIPT)], cwd=str(PARSYA_ROOT), env=env,
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        out, err = proc.communicate(input=json.dumps(payload), timeout=SESSION_SECONDS + 120)
        for line in out.splitlines():
            if line.startswith("RESULT_JSON:"):
                result = json.loads(line[len("RESULT_JSON:"):])
            elif line.startswith("ERROR_JSON:"):
                error = json.loads(line[len("ERROR_JSON:"):]).get("error") or "Ошибка"
        if not result and not error:
            error = f"Скрипт завершился без результата: {err[-300:]}"
    except subprocess.TimeoutExpired:
        error = "Время сеанса вышло"
        proc.send_signal(signal.SIGTERM)
        try:
            proc.communicate(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.communicate()
    except Exception as exc:  # noqa: BLE001 — сеанс не должен остаться «активным»
        error = f"{type(exc).__name__}: {exc}"
    with _LOCK:
        s = _SESSIONS.get(sid)
        if s:
            s.update(active=False, result=result or None, error=error, commands=[], screenshot_b64="", touched=time.time())


def build_router(principal_dep: Callable, require_user: Callable, addavto_auth: Callable,
                 mysql_config: Callable, base_url: str, admin_user: str, admin_password: str) -> APIRouter:
    router = APIRouter()

    def own(sid: str, principal: dict) -> dict[str, Any]:
        uid = require_user(principal)
        if not _SID_RE.match(sid or ""):
            raise HTTPException(status_code=400, detail="Некорректный id сеанса")
        s = _SESSIONS.get(sid)
        if not s or s["user_id"] != uid:
            raise HTTPException(status_code=404, detail="Сеанс не найден")
        return s

    def check_connection(connection_id: int) -> None:
        try:
            r = httpx.get(f"{base_url}/api/clickru-connections", auth=(admin_user, admin_password), timeout=30)
            r.raise_for_status()
            ids = {int(i["id"]) for i in r.json().get("items", [])}
        except (httpx.HTTPError, ValueError) as exc:
            raise HTTPException(status_code=502, detail="Не удалось проверить подключение Click.ru — повторите") from exc
        if connection_id not in ids:
            raise HTTPException(status_code=404, detail="Подключение Click.ru не найдено")

    def account(login: str) -> dict[str, Any]:
        import mysql.connector
        if not _LOGIN_RE.match(login or ""):
            raise HTTPException(status_code=422, detail="Некорректный логин")
        conn = mysql.connector.connect(**mysql_config())
        try:
            cur = conn.cursor(dictionary=True)
            cur.execute("SELECT id, login, source, clickru_connection_id, launch_mode, org_name, direct_account_id, "
                        "direct_integration_id FROM yandex_accounts WHERE login=%s", (login,))
            row = cur.fetchone()
        finally:
            conn.close()
        if not row or row["source"] != "manual":
            raise HTTPException(status_code=404, detail="Вручную добавленный аккаунт не найден")
        return row

    @router.post("/api/v1/manual-accounts/start", status_code=202)
    def start(payload: StartIn, principal: dict = Depends(principal_dep)):
        uid = require_user(principal)
        inn = re.sub(r"\D", "", payload.org_inn)
        if inn and not valid_inn(inn):
            raise HTTPException(status_code=422, detail="ИНН с ошибкой: проверьте цифры")
        if payload.login:
            row = account(payload.login)  # продолжение: привязка и режим — из пула
            if row["clickru_connection_id"] != payload.connection_id or row["launch_mode"] != payload.mode:
                raise HTTPException(status_code=409, detail="Привязка аккаунта изменилась — обновите страницу")
        if payload.mode == "org" and not inn and not (payload.login and row["org_name"]):
            raise HTTPException(status_code=422, detail="Для создания организации нужен ИНН")
        check_connection(payload.connection_id)
        with _LOCK:
            _gc()
            active = [s for s in _SESSIONS.values() if s["active"]]
            if any(s["user_id"] == uid for s in active):
                raise HTTPException(status_code=409, detail="У вас уже открыт сеанс входа — завершите или отмените его")
            if len(active) >= MAX_ACTIVE:
                raise HTTPException(status_code=503, detail="Сейчас открыто слишком много сеансов входа — повторите позже")
            sid = secrets.token_urlsafe(24)
            _SESSIONS[sid] = {"user_id": uid, "active": True, "cancelled": False, "commands": [], "phase": "start",
                              "message": "Открываю Chrome…", "interactive": False, "screenshot_b64": "", "url": "",
                              "result": None, "error": "", "touched": time.time()}
        script_payload = {"session_id": sid, "connection_id": payload.connection_id, "mode": payload.mode,
                          "login": payload.login, "org_inn": inn, "org_phone": payload.org_phone,
                          "org_email": payload.org_email, "added_by": str(principal.get("email") or ""),
                          "timeout": SESSION_SECONDS}
        threading.Thread(target=_run, args=(sid, script_payload), daemon=True).start()
        return {"session_id": sid}

    @router.get("/api/v1/manual-accounts/sessions/{sid}")
    def state(sid: str, principal: dict = Depends(principal_dep)):
        s = own(sid, principal)
        with _LOCK:
            return {k: s[k] for k in ("active", "phase", "message", "interactive", "screenshot_b64", "result", "error")}

    @router.post("/api/v1/manual-accounts/sessions/{sid}/command")
    def command(sid: str, payload: CommandIn, principal: dict = Depends(principal_dep)):
        s = own(sid, principal)
        if payload.action in ("click", "drag") and (payload.x_ratio is None or payload.y_ratio is None):
            raise HTTPException(status_code=422, detail="Нужны координаты")
        if payload.action == "drag" and (payload.to_x_ratio is None or payload.to_y_ratio is None):
            raise HTTPException(status_code=422, detail="Для перетаскивания нужны to_x_ratio/to_y_ratio")
        with _LOCK:
            if not s["active"]:
                raise HTTPException(status_code=409, detail="Сеанс уже завершён")
            if len(s["commands"]) >= 50:
                raise HTTPException(status_code=429, detail="Слишком много действий подряд — подождите секунду")
            s["commands"].append(payload.model_dump(exclude_none=True))
        return {"ok": True}

    @router.post("/api/v1/manual-accounts/sessions/{sid}/cancel")
    def cancel(sid: str, principal: dict = Depends(principal_dep)):
        s = own(sid, principal)
        with _LOCK:
            s.update(cancelled=True, commands=[])
        return {"ok": True}

    @router.put("/api/v1/manual-accounts/{login}/binding")
    def rebind(login: str, payload: BindIn, principal: dict = Depends(principal_dep)):
        """Сменить Click.ru или режим — пока аккаунт не подключён к Click.ru."""
        require_user(principal)
        row = account(login)
        if row["direct_account_id"] is not None or row["direct_integration_id"] is not None:
            raise HTTPException(status_code=409, detail="Аккаунт уже подключён к Click.ru — привязку менять нельзя")
        check_connection(payload.connection_id)
        import mysql.connector
        conn = mysql.connector.connect(**mysql_config())
        try:
            cur = conn.cursor()
            cur.execute("UPDATE yandex_accounts SET clickru_connection_id=%s, launch_mode=%s WHERE id=%s "
                        "AND direct_account_id IS NULL AND direct_integration_id IS NULL",
                        (payload.connection_id, payload.mode, row["id"]))
            changed = cur.rowcount
            conn.commit()
        finally:
            conn.close()
        if not changed and (row["clickru_connection_id"], row["launch_mode"]) != (payload.connection_id, payload.mode):
            raise HTTPException(status_code=409, detail="Аккаунт только что взят в запуск")
        return {"ok": True}

    # --- скрипт -> сервис
    @router.post("/api/addavto/manual-login/{sid}/state")
    def script_state(sid: str, payload: StateIn, authorization: str | None = Header(default=None)):
        addavto_auth(authorization)
        with _LOCK:
            s = _SESSIONS.get(sid)
            if not s:
                return {"cancelled": True, "commands": []}  # сервис перезапускали — сеанс потерян
            shot = payload.screenshot_b64 or s["screenshot_b64"]
            s.update(payload.model_dump(), screenshot_b64=shot, touched=time.time())
            commands, s["commands"] = s["commands"], []
            return {"cancelled": s["cancelled"], "commands": commands}

    return router
