from __future__ import annotations

import datetime
import json
import logging
import os
import signal
import sqlite3
import subprocess
import sys
import threading
import time
from contextlib import closing, contextmanager
from pathlib import Path
from typing import Optional

from job_files import atomic_text, lease
import cli_services as svc
import telegram_integration as tg

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
WORKER_STATE_FILE = os.path.join(svc.CLI_STATE_DIR, "worker.json")
DEFAULT_POLL_INTERVAL = 3
SCAN_SUMMARY_INTERVAL_SECONDS = 30


def _ensure_state_dir():
    os.makedirs(svc.CLI_STATE_DIR, exist_ok=True)


class PollerBusyError(RuntimeError):
    pass


@contextmanager
def polling_lease():
    """Hold the lease in the process that polls, even if its supervisor exits."""
    runs = Path(svc.CLI_STATE_DIR, "mcp_runs")
    runs.mkdir(parents=True, exist_ok=True)
    with lease(runs / "poller.lock", timeout=0) as acquired:
        if not acquired:
            raise PollerBusyError("A Brain worker or Telegram poller is already running.")
        yield


def _owner_path(pid: int) -> Path:
    return Path(WORKER_STATE_FILE).with_name(f"worker.{pid}.lock")


def _owns_worker_lock(pid: Optional[int]) -> bool:
    # A reused PID cannot inherit the worker's SQLite reservation. Probe with a
    # read, so simultaneous status checks never look like a live worker.
    if type(pid) is not int or pid <= 0:
        return False
    path = _owner_path(pid)
    if not path.exists():
        return False
    try:
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=0)) as conn:
            conn.execute("PRAGMA schema_version").fetchone()
    except sqlite3.OperationalError as exc:
        return exc.sqlite_errorcode == sqlite3.SQLITE_BUSY
    return False


def _load_worker_state() -> dict:
    try:
        with open(WORKER_STATE_FILE, "r", encoding="utf-8") as fh:
            data = json.load(fh)
    except (FileNotFoundError, ValueError):
        return {}
    return data if isinstance(data, dict) else {}


def _write_worker_state(payload: dict):
    _ensure_state_dir()
    with atomic_text(WORKER_STATE_FILE) as fh:
        json.dump(payload, fh, ensure_ascii=False, indent=2)


def _clear_worker_state():
    Path(WORKER_STATE_FILE).unlink(missing_ok=True)


def worker_status() -> dict:
    state = _load_worker_state()
    pid = state.get("pid")
    running = _owns_worker_lock(pid)
    return {
        "running": running,
        "telegram": state.get("telegram", {}) if running else {"thread_alive": False},
        "pid": pid if running else None,
        "started_at": state.get("started_at") if running else None,
        "poll_interval": state.get("poll_interval") if running else None,
    }


def _status_counts(jobs: list[dict]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for job in jobs:
        status = str(job.get("status") or "unknown")
        counts[status] = counts.get(status, 0) + 1
    return counts


class BrainWorker:
    def __init__(self, credentials_path: str = svc.CREDS_PATH, poll_interval: int = DEFAULT_POLL_INTERVAL):
        self.credentials_path = credentials_path
        self.poll_interval = poll_interval
        self._stop_requested = False
        self._telegram_thread: Optional[threading.Thread] = None
        self._telegram_stop = threading.Event()
        self._state = {"pid": os.getpid(), "poll_interval": poll_interval,
                       "telegram": dict(configured=False, thread_alive=False, restarts=0,
                                        last_successful_poll_at=None, consecutive_errors=0, last_error=None)}
        self._last_scan_summary_at = 0.0
        self._last_scan_signature: Optional[tuple] = None

    def request_stop(self, *_args):
        self._stop_requested = True

    def _telegram_health(self, **changes):
        health = self._state["telegram"]
        health.update(changes)
        if "last_error" in changes:
            health["consecutive_errors"] = health["consecutive_errors"] + 1 if changes["last_error"] else 0
        if not self._telegram_stop.is_set():
            try:
                _write_worker_state(self._state)
            except OSError:
                logging.exception("Could not persist polling health")

    def _monitor_telegram(self):
        while not self._telegram_stop.is_set():
            try:
                runner = tg.TelegramBotRunner(credentials_path=self.credentials_path,
                                              poll_timeout=tg.DEFAULT_POLL_TIMEOUT)
                self._telegram_health(configured=True, thread_alive=True)
                runner.run(health=self._telegram_health, stop=self._telegram_stop)
                if not self._telegram_stop.is_set():
                    self._telegram_health(last_error="UnexpectedExit")
            except tg.TelegramConfigError:
                self._telegram_health(configured=False, thread_alive=False)
                return
            except Exception as exc:
                self._telegram_health(last_error=type(exc).__name__)
            finally:
                self._telegram_health(thread_alive=False)
            if not self._telegram_stop.wait(5):
                self._telegram_health(restarts=self._state["telegram"]["restarts"] + 1)

    def _start_telegram_thread(self):
        self._telegram_thread = threading.Thread(target=self._monitor_telegram,
                                                  name="brain-telegram-worker", daemon=True)
        self._telegram_thread.start()

    def _next_pending_simulation_job(self, jobs: list[dict]) -> Optional[dict]:
        if any(job.get("status") == "running" for job in jobs):
            return None
        pending_jobs = [
            job for job in jobs
            if job.get("status") == "pending"
            and svc._simulation_job_executor(job) == "worker"
        ]
        pending_jobs.sort(key=lambda job: str(job.get("created_at", "")))
        return pending_jobs[0] if pending_jobs else None

    def _log_scan_summary(self, jobs: list[dict], *, force: bool = False):
        counts = _status_counts(jobs)
        pending_jobs = [
            job for job in jobs
            if job.get("status") == "pending"
            and svc._simulation_job_executor(job) == "worker"
        ]
        pending_jobs.sort(key=lambda job: str(job.get("created_at", "")))
        pending_ids = tuple(job.get("id") for job in pending_jobs)
        running_ids = tuple(job.get("id") for job in jobs if job.get("status") == "running")
        signature = (tuple(sorted(counts.items())), pending_ids[:3], running_ids[:3])
        now = time.monotonic()
        if (
            not force
            and signature == self._last_scan_signature
            and now - self._last_scan_summary_at < SCAN_SUMMARY_INTERVAL_SECONDS
        ):
            return

        self._last_scan_signature = signature
        self._last_scan_summary_at = now
        next_pending = pending_ids[0] if pending_ids else None
        logging.info(
            "Worker scan: total=%s pending=%s running=%s done=%s failed=%s stopped=%s next_pending=%s",
            len(jobs),
            counts.get("pending", 0),
            counts.get("running", 0),
            counts.get("done", 0),
            counts.get("failed", 0),
            counts.get("stopped", 0),
            next_pending or "-",
        )

    def _run_pending_jobs_once(self):
        cleanup = svc.simulate_cleanup_stale(resume=True)
        if cleanup.get("cleaned_count"):
            logging.info("Cleaned stale simulation jobs: %s", cleanup.get("cleaned"))
        jobs = svc.simulate_list()
        self._log_scan_summary(jobs)
        while (job := self._next_pending_simulation_job(jobs)) is not None:
            job_id = job["id"]
            logging.info("Worker picked pending simulation job %s", job_id)
            try:
                result = svc.simulate_run(
                    job_id,
                    progress_cb=lambda msg: logging.info("[simulate %s] %s", job_id, msg),
                )
            except (KeyError, TypeError, AttributeError, ValueError, OSError, sqlite3.Error) as exc:
                logging.error("Could not claim job %s (%s)", job_id, type(exc).__name__)
            else:
                if result["status"] not in ("needs_reconcile", "error"):
                    return
                logging.warning("Skipped job %s: %s", job_id, result.get("error") or result.get("message"))
            jobs.remove(job)
            # A competing worker may have won the claim since the initial snapshot.
            if any(j.get("status") == "running" for j in svc.simulate_list()):
                return

    def run_forever(self):
        with polling_lease():
            pid = os.getpid()
            owner = _owner_path(pid)
            with closing(sqlite3.connect(owner)) as conn:
                conn.execute("BEGIN EXCLUSIVE")
                self._state["pid"] = pid
                try:
                    self._run_owned()
                finally:
                    self._telegram_stop.set()
                    if self._telegram_thread is not None:
                        self._telegram_thread.join(timeout=1)
                    _clear_worker_state()
            owner.unlink(missing_ok=True)

    def _run_owned(self):
        signal.signal(signal.SIGTERM, self.request_stop)
        signal.signal(signal.SIGINT, self.request_stop)
        self._state["started_at"] = datetime.datetime.now().isoformat()
        _write_worker_state(self._state)
        logging.info(
            "Brain worker state written: pid=%s poll_interval=%ss state_file=%s",
            os.getpid(),
            self.poll_interval,
            WORKER_STATE_FILE,
        )
        self._start_telegram_thread()

        logging.info("Brain worker started (pid=%s).", os.getpid())
        self._log_scan_summary(svc.simulate_list(), force=True)
        while not self._stop_requested:
            try:
                self._run_pending_jobs_once()
            except (OSError, sqlite3.Error, ValueError, KeyError, TypeError, AttributeError):
                logging.exception("Simulation scan failed, will retry")
            time.sleep(self.poll_interval)
        logging.info("Brain worker stopping.")


def ensure_background_worker_running(credentials_path: str = svc.CREDS_PATH,
                                     poll_interval: int = DEFAULT_POLL_INTERVAL) -> dict:
    _ensure_state_dir()
    with lease(Path(svc.CLI_STATE_DIR, "worker.start.lock")):
        status = worker_status()
        if status["running"]:
            return status
        child = subprocess.Popen(
            [sys.executable, os.path.join(SCRIPT_DIR, "brain_cli.py"),
             "--credentials", credentials_path, "worker", "run", "--poll-interval", str(poll_interval)],
            cwd=SCRIPT_DIR,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
        threading.Thread(target=child.wait, daemon=True).start()
        deadline = time.monotonic() + 15
        while child.returncode is None and time.monotonic() < deadline:
            status = worker_status()
            if status["running"]:
                return status
            time.sleep(0.05)
        return worker_status()
