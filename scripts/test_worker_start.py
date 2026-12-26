import io
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

from brain_viewer import brain_cli
from brain_viewer import brain_worker as worker


class WorkerStartup(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        shutil.copytree(Path(worker.SCRIPT_DIR) / "brain_viewer", root / "brain_viewer")
        shutil.copyfile(Path(worker.SCRIPT_DIR) / "brain_cli.py", root / "brain_cli.py")
        # Empty queue, no credentials, no inherited bot tokens or dotenv files.
        (root / ".env").touch()
        self.root = root
        state = root / ".brain_cli"
        state.mkdir()
        self.state = state / "worker.json"
        self.enterContext(patch.object(worker, "SCRIPT_DIR", str(root)))
        self.enterContext(patch.object(worker.svc, "CLI_STATE_DIR", str(state)))
        self.enterContext(patch.object(worker, "WORKER_STATE_FILE", str(self.state)))
        self.children = []
        self.addCleanup(self.shutdown)
        popen = subprocess.Popen

        def spawn(*args, **kwargs):
            child = popen(*args, **kwargs, env={"BRAIN_VIEWER_HOME": str(root), "PYTHONDONTWRITEBYTECODE": "1",
                                               "OPENBLAS_NUM_THREADS": "1"})
            self.children.append(child)
            return child

        self.enterContext(patch.object(worker.subprocess, "Popen", side_effect=spawn))

    def shutdown(self):
        for child in self.children:
            if child.poll() is None:
                child.kill()
            child.wait(timeout=10)

    def launch(self):
        return subprocess.Popen([sys.executable, "-B", "brain_cli.py", "worker", "run",
                                 "--poll-interval", "1"], cwd=self.root, stderr=subprocess.DEVNULL)

    def wait_for_start_or_exit(self, child):
        deadline = time.monotonic() + 15
        while child.poll() is None:
            if worker.worker_status()["pid"] == child.pid:
                return
            if time.monotonic() >= deadline:
                self.fail("Worker neither started nor exited")
            time.sleep(0.05)

    def test_unrelated_live_pid_is_not_a_worker(self):
        self.state.write_text(json.dumps({"pid": os.getpid(), "started_at": "2024-01-01"}))
        self.assertFalse(worker.worker_status()["running"])
        self.assertIsNone(worker.worker_status()["pid"])

    def test_simultaneous_background_requests_spawn_once(self):
        start = threading.Barrier(3)

        def request():
            start.wait(timeout=10)
            return worker.ensure_background_worker_running(str(self.root / "credentials.json"), 1)

        with ThreadPoolExecutor(max_workers=3) as pool:
            futures = [pool.submit(request) for _ in range(3)]
            statuses = [future.result(timeout=20) for future in futures]
        self.assertEqual(len(self.children), 1)
        self.assertEqual([s["pid"] for s in statuses], [self.children[0].pid] * 3)

    def test_cli_duplicate_cannot_replace_owner_and_can_restart_after_stop(self):
        first = self.launch()
        self.wait_for_start_or_exit(first)
        status = worker.worker_status()
        self.assertEqual(status["pid"], first.pid)
        self.assertEqual(status["poll_interval"], 1)
        self.assertFalse(status["telegram"]["configured"])
        self.assertEqual(status["telegram"]["restarts"], 0)
        self.assertEqual(worker.ensure_background_worker_running()["pid"], first.pid)
        duplicate = self.launch()
        self.wait_for_start_or_exit(duplicate)
        self.assertIsNotNone(duplicate.poll())
        self.assertNotEqual(duplicate.returncode, 0)
        self.assertEqual(worker.worker_status()["pid"], first.pid)
        first.terminate()
        self.assertEqual(first.wait(timeout=10), 0)
        self.assertFalse(worker.worker_status()["running"])
        restarted = self.launch()
        self.wait_for_start_or_exit(restarted)
        self.assertEqual(worker.worker_status()["pid"], restarted.pid)

    def test_crashed_worker_releases_ownership(self):
        first = self.launch()
        self.wait_for_start_or_exit(first)
        self.assertEqual(worker.worker_status()["pid"], first.pid)
        first.kill()
        first.wait(timeout=10)
        self.assertFalse(worker.worker_status()["running"])
        restarted = self.launch()
        self.wait_for_start_or_exit(restarted)
        self.assertEqual(worker.worker_status()["pid"], restarted.pid)

    def test_cli_respects_mcp_telegram_poller(self):
        runs = self.state.parent / "mcp_runs"
        runs.mkdir()
        lock = sqlite3.connect(runs / "poller.lock")
        self.addCleanup(lock.close)
        lock.execute("BEGIN EXCLUSIVE")
        child = self.launch()
        self.wait_for_start_or_exit(child)
        self.assertIsNotNone(child.poll())
        self.assertNotEqual(child.returncode, 0)
        self.assertFalse(worker.worker_status()["running"])

    def test_telegram_cli_cannot_poll_while_worker_owns_queue(self):
        child = self.launch()
        self.wait_for_start_or_exit(child)
        self.assertEqual(worker.worker_status()["pid"], child.pid)
        argv = ["brain_cli.py", "telegram", "run", "--once", "--json"]
        with patch.object(sys, "argv", argv), patch.object(brain_cli, "_JSON_MODE", False), \
                patch.object(brain_cli, "_configure_foreground_logging"), \
                patch.object(worker.tg, "TelegramBotRunner") as runner, patch("sys.stdout", io.StringIO()) as out:
            with self.assertRaises(SystemExit) as failure:
                brain_cli.main()
            self.assertEqual(failure.exception.code, 1)
            self.assertFalse(json.loads(out.getvalue())["ok"])
            runner.assert_not_called()
