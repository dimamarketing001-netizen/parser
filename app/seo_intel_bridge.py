"""Прослойка SEO → Разведка (2026-12-03): реклама конкурента по домену из базы креативов платформы.

Только чтение (sqlite URI mode=ro). Домен ищется в домене объявления (creatives.domain) и в итоговом домене
посадочной страницы после редиректов (creative_utm.final_url_domain); поддомены считаются тем же сайтом.
"""
from __future__ import annotations

import os
import sqlite3
from contextlib import closing
from pathlib import Path
from typing import Any

from . import seo_providers as sp


def _db() -> Path:
    """Тот же путь, что у Разведки, без импорта app.main (у него побочные эффекты при импорте)."""
    import sys
    m = sys.modules.get("app.main")
    if m is not None and getattr(m, "DB_PATH", None):
        return Path(m.DB_PATH)
    return Path(os.getenv("PARSYA_SQLITE_PATH") or Path(__file__).resolve().parents[1] / "data" / "control.sqlite3")


def ads_for_domain(domain: str, limit: int = 12) -> dict[str, Any]:
    d = sp.norm_host(domain)
    if not d:
        return {"total": 0, "items": []}
    path = _db()
    if not path or not path.exists():
        return {"total": 0, "items": [], "error": "база Разведки не найдена"}
    like = "%." + d
    where = ("(LOWER(c.domain) IN (?, ?) OR LOWER(c.domain) LIKE ? OR LOWER(u.final_url_domain) IN (?, ?) "
             "OR LOWER(u.final_url_domain) LIKE ?)")
    args = (d, "www." + d, like, d, "www." + d, like)
    with closing(sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=10)) as c:
        c.row_factory = sqlite3.Row
        c.execute("PRAGMA busy_timeout=10000")
        base = f"FROM creatives c LEFT JOIN creative_utm u ON u.creative_id=c.id WHERE {where}"
        total = c.execute(f"SELECT COUNT(*) {base}", args).fetchone()[0]
        plat = [dict(r) for r in c.execute(f"SELECT c.platform platform, COUNT(*) n {base} GROUP BY c.platform ORDER BY n DESC", args)]
        items = [dict(r) for r in c.execute(
            f"SELECT c.id, c.platform, c.title, c.description AS text, c.image_url, c.captured_at, u.utm_campaign {base} "
            f"ORDER BY c.captured_at DESC LIMIT ?", (*args, int(limit)))]
        first = c.execute(f"SELECT MIN(c.captured_at), MAX(c.captured_at) {base}", args).fetchone()
    return {"total": total, "platforms": plat, "items": items, "first_seen": first[0], "last_seen": first[1]}
