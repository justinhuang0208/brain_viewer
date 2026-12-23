"""Crash-safe local files and process leases shared by CLI and worker."""
from contextlib import contextmanager
import os
from pathlib import Path
import sqlite3
import tempfile


@contextmanager
def lease(path, timeout=30):
    """SQLite releases the write reservation even on abrupt process exit."""
    conn = sqlite3.connect(path, timeout=timeout)
    try:
        try:
            conn.execute("BEGIN IMMEDIATE")
        except sqlite3.OperationalError as exc:
            if timeout or exc.sqlite_errorcode != sqlite3.SQLITE_BUSY:
                raise
            yield False
        else:
            yield True
    finally:
        conn.close()


@contextmanager
def atomic_text(path):
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    temp = tempfile.NamedTemporaryFile(mode="w", dir=target.parent, encoding="utf-8",
                                       newline="", delete=False)
    try:
        with temp:
            yield temp
            temp.flush()
            os.fsync(temp.fileno())
        os.replace(temp.name, target)
    finally:
        Path(temp.name).unlink(missing_ok=True)
