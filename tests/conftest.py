"""Общее для тестов: база SEO — временная (иначе app.main при первом импорте возьмёт DATA_DIR рабочего сервиса)."""
import os
import tempfile
from pathlib import Path

os.environ.setdefault("SEO_SQLITE_PATH", str(Path(tempfile.gettempdir()) / f"seo-test-{os.getpid()}.sqlite3"))
os.environ.setdefault("SEO_SCHEDULER", "0")
