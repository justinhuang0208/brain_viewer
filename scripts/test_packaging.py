"""Regression tests for offline migration and separation of code from user data."""
from contextlib import closing
from datetime import datetime
import json
import os
from pathlib import Path
import pickle
import sqlite3
import subprocess
import sys
import tempfile
import unittest

from brain_viewer.migration import copy_home
from brain_viewer.wq_session import load_persisted_session


class PackageHome(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.src = root / "old checkout"
        self.dst = root / "new home"
        self.src.mkdir()
        self.dst.mkdir()
        (self.src / "credentials.json").write_text('{"email":"fixture","password":"fixture"}')

    def test_offline_copy(self):
        src, dst = self.src, self.dst
        (src / "session.pkl").write_bytes(pickle.dumps({"test": "fixture"}))
        (src / "login_time.pkl").write_bytes(pickle.dumps(datetime.now()))
        (src / ".env").write_text("TELEGRAM_CHAT_ID=fixture")
        (src / "unrelated.txt").touch()
        jobs = src / ".brain_cli/jobs"
        jobs.mkdir(parents=True)
        record = {"status": "done", "result_file": str(src / "data/result.csv"),
                  "params": {"credentials_path": str(src / "credentials.json")}}
        (jobs / "job.json").write_text(json.dumps(record))
        with closing(sqlite3.connect(src / ".brain_cli/alphas.sqlite")) as db:
            db.execute("CREATE TABLE sample (id INTEGER)")
            db.execute("INSERT INTO sample VALUES (42)")
            db.commit()
        copy_home(src, dst)
        self.assertTrue((src / "session.pkl").exists())
        self.assertFalse((dst / "unrelated.txt").exists())
        self.assertEqual(dst.stat().st_mode & 0o777, 0o700)
        for name in ("credentials.json", "session.pkl", ".env"):
            self.assertEqual((dst / name).stat().st_mode & 0o777, 0o600)
        session = load_persisted_session(dst / "credentials.json", dst / "session.pkl", dst / "login_time.pkl")
        self.assertEqual(session.cookies["test"], "fixture")
        job = json.loads((dst / ".brain_cli/jobs/job.json").read_text())
        self.assertEqual(job["result_file"], str(dst / "data/result.csv"))
        self.assertEqual(job["params"]["credentials_path"], str(dst / "credentials.json"))
        self.assertEqual(json.loads((jobs / "job.json").read_text()), record)
        with closing(sqlite3.connect(dst / ".brain_cli/alphas.sqlite")) as db:
            self.assertEqual(db.execute("SELECT id FROM sample").fetchone(), (42,))
        with self.assertRaises(ValueError):
            copy_home(src, dst)

    def test_reject_symlink(self):
        (self.src / ".env").symlink_to(self.src / "credentials.json")
        with self.assertRaises(ValueError):
            copy_home(self.src, self.dst)
        self.assertFalse(any(self.dst.iterdir()))

    def test_reject_unfinished_jobs(self):
        jobs = self.src / ".brain_cli/jobs"
        jobs.mkdir(parents=True)
        for status in ("pending", "running", "starting"):
            (jobs / "job.json").write_text(json.dumps({"status": status}))
            with self.assertRaises(ValueError):
                copy_home(self.src, self.dst)
            self.assertFalse(any(self.dst.iterdir()))

    def test_cli_migration(self):
        env = dict(os.environ, BRAIN_VIEWER_HOME=str(self.dst))
        subprocess.run([sys.executable, "brain_cli.py", "migrate", "--from", str(self.src)],
                       env=env, check=True, capture_output=True)
        self.assertEqual((self.dst / "credentials.json").read_bytes(),
                         (self.src / "credentials.json").read_bytes())

    def test_cli_and_server_share_home(self):
        env = dict(os.environ, BRAIN_VIEWER_HOME=str(self.dst), BRAIN_MCP_WORKSPACE=str(self.src))
        code = """
from brain_viewer import brain_mcp, cli_services, wq_session, alpha_registry, telegram_integration
from brain_viewer.paths import HOME
from pathlib import Path
import os
assert HOME == Path(os.environ["BRAIN_VIEWER_HOME"]) == brain_mcp.ROOT
assert brain_mcp.FILES == Path(os.environ["BRAIN_MCP_WORKSPACE"])
assert Path(wq_session.DEFAULT_CREDENTIALS_PATH) == HOME / 'credentials.json'
assert Path(cli_services.CREDS_PATH) == HOME / 'credentials.json'
assert Path(alpha_registry.DEFAULT_DB_PATH) == HOME / '.brain_cli/alphas.sqlite'
assert Path(telegram_integration.STATE_DIR) == HOME / '.brain_cli/telegram'
"""
        subprocess.run([sys.executable, "-c", code], env=env, check=True)
