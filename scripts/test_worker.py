import unittest
from unittest.mock import Mock, patch

from brain_viewer import brain_worker as worker
from brain_viewer import telegram_integration as tg
from brain_viewer import wq_session


class WorkerQueue(unittest.TestCase):
    def test_busy_worker_reports_first_eligible_job_and_waits(self):
        service = worker.BrainWorker()
        jobs = [
            dict(id="later", status="pending", created_at="2026-01-03"),
            dict(id="manual", status="pending", created_at="2026-01-01", executor="inline"),
            dict(id="first", status="pending", created_at="2026-01-02"),
            dict(id="busy", status="running"),
        ]
        with patch.object(worker.svc, "simulate_cleanup_stale", return_value={}), \
                patch.object(worker.svc, "simulate_list", return_value=jobs), \
                patch.object(worker.svc, "simulate_run", return_value={"status": "done"}) as run:
            with self.assertLogs(level="INFO") as logs:
                service._run_pending_jobs_once()
            self.assertIn("next_pending=first", logs.output[0])
            run.assert_not_called()
            jobs.pop()
            service._run_pending_jobs_once()
            self.assertEqual([c.args[0] for c in run.call_args_list], ["first"])


class Polling(unittest.TestCase):
    def setUp(self):
        import tempfile
        directory = self.enterContext(tempfile.TemporaryDirectory(dir="."))
        self.enterContext(patch.object(tg, "STATE_DIR", directory))

    @classmethod
    def setUpClass(cls):
        # Import FastMCP settings from an empty working directory.
        import tempfile
        from contextlib import chdir
        with tempfile.TemporaryDirectory(dir=".") as tmp, chdir(tmp):
            from brain_viewer import brain_mcp
        cls.mcp = brain_mcp

    def test_failed_handler_does_not_ack_or_duplicate_later_update(self):
        runner = object.__new__(tg.TelegramBotRunner)
        runner._load_offset = Mock(return_value=1)
        runner._get_updates = Mock(return_value=[dict(update_id=i, message=i) for i in (1, 2)])
        runner._handle_message = Mock(side_effect=[ValueError(), None, None])
        runner._save_offset = Mock()
        stop = Mock()
        stop.is_set.side_effect = [False, False, False, True]
        with self.assertLogs(level="ERROR"):
            runner.run(stop=stop)
        self.assertEqual([c.args[0] for c in runner._handle_message.call_args_list], [1, 2, 1])
        self.assertEqual([c.args[0] for c in runner._save_offset.call_args_list], [2, 3])
        self.assertEqual([c.args[0] for c in runner._get_updates.call_args_list], [1, 1])

    def test_second_poller_stands_by_until_lock_released(self):
        import fcntl
        import os
        import threading
        runner = object.__new__(tg.TelegramBotRunner)
        runner._load_offset = Mock(return_value=0)
        polled = threading.Event()
        runner._get_updates = Mock(side_effect=lambda offset: polled.set() or [])
        stop = threading.Event()
        holder = open(os.path.join(tg.STATE_DIR, "polling.lock"), "a+")
        fcntl.flock(holder, fcntl.LOCK_EX | fcntl.LOCK_NB)
        thread = threading.Thread(target=runner.run, kwargs=dict(stop=stop))
        thread.start()
        try:
            self.assertFalse(polled.wait(0.5))
            fcntl.flock(holder, fcntl.LOCK_UN)
            holder.close()
            self.assertTrue(polled.wait(10))
        finally:
            stop.set()
            thread.join(timeout=10)
            if not holder.closed:
                holder.close()
        self.assertFalse(thread.is_alive())

    def test_update_already_acked_by_other_poller_is_skipped(self):
        runner = object.__new__(tg.TelegramBotRunner)
        # First load is our stale in-memory offset; the recheck sees the
        # other poller already acknowledged update 5.
        runner._load_offset = Mock(side_effect=[5, 6])
        runner._get_updates = Mock(return_value=[dict(update_id=5, message="/refresh")])
        runner._handle_message = Mock()
        runner._save_offset = Mock()
        runner.run(once=True)
        runner._handle_message.assert_not_called()
        runner._save_offset.assert_not_called()

    def test_health_and_restart(self):
        service = worker.BrainWorker()
        first, second = Mock(), Mock()
        first.run.side_effect = RuntimeError("private")
        second.run.side_effect = lambda **kwargs: service._telegram_stop.set()
        with patch.object(worker, "_write_worker_state"), patch.object(
                tg, "TelegramBotRunner", side_effect=[first, second]), patch.object(
                service._telegram_stop, "wait", side_effect=[False, True]):
            service._monitor_telegram()
        health = service._state["telegram"]
        self.assertEqual(health["last_error"], "RuntimeError")
        self.assertEqual(health["restarts"], 1)
        self.assertEqual(health["consecutive_errors"], 1)
        second.run.assert_called_once()

    def test_save_failure_retries_without_replaying_handler(self):
        runner = object.__new__(tg.TelegramBotRunner)
        runner._load_offset = Mock(return_value=4)
        runner._get_updates = Mock(return_value=[dict(update_id=4, callback_query={})])
        runner._save_offset = Mock(side_effect=[OSError(), None])
        runner._handle_callback = Mock()
        stop = Mock()
        stop.is_set.side_effect = [False, False, False, True]
        with self.assertLogs(level="ERROR"):
            runner.run(stop=stop)
        self.assertEqual(runner._save_offset.call_count, 2)
        runner._handle_callback.assert_called_once()

    def test_persona_expired(self):
        brain_mcp = self.mcp
        session = Mock()
        session.post.return_value.ok = False
        session.post.return_value.status_code = 410
        with patch.object(brain_mcp, "auth_status", return_value=dict(data=dict(status="persona_pending"))), \
             patch.object(wq_session, "load_pending_persona_session", return_value=(session, "fixture")):
            self.assertEqual(brain_mcp.auth_login(action="complete")["next_action"], "renew")

    def test_refresh_prompts_only_after_saving_persona_once(self):
        session = Mock()
        url = f"{wq_session.BRAIN_API_BASE}/authentication/persona"
        session.post.return_value = Mock(status_code=401, text="", url=url,
                                         headers={"WWW-Authenticate": "Persona", "Location": url})
        for persisted in (True, False):
            save = Mock(return_value=persisted)
            with self.subTest(persisted=persisted), patch.object(tg, "load_persisted_session", return_value=session), \
                    patch.object(wq_session, "save_pending_persona_session", save), \
                    patch.object(tg, "save_pending_persona_session", save), \
                    patch.object(tg, "send_telegram_message") as send:
                result = tg.request_session_refresh("fixture")
                save.assert_called_once_with(session, url)
                send.assert_called_once()
                if persisted:
                    self.assertEqual(result, dict(status="persona_required", persona_url=url,
                                                  session=session, persisted=True))
                    self.assertIn(url, send.call_args.args[0])
                else:
                    self.assertEqual(result["status"], "error")
                    self.assertNotIn(url, send.call_args.args[0])

    def test_nested_workspace(self):
        brain_mcp = self.mcp
        from pathlib import Path
        import tempfile
        with tempfile.TemporaryDirectory(dir=".") as tmp:
            root = Path(tmp).resolve()
            folder = root / "experiments"
            folder.mkdir()
            path = folder / "items.json"
            path.write_text("[]")
            with patch.object(brain_mcp, "FILES", root):
                self.assertEqual(brain_mcp.file_path("experiments/items.json", [".json"]), str(path))
                with self.assertRaises(ValueError):
                    brain_mcp.file_path("../example.json", [".json"], output=True)

    def test_persona_before_expired_answer(self):
        runner = object.__new__(tg.TelegramBotRunner)
        runner.authorized_chat_id = "42"
        runner._answer_callback = Mock(side_effect=RuntimeError("expired"))
        runner._handle_persona_complete = Mock()
        runner._handle_callback(dict(id="123", data=tg.PERSONA_CALLBACK_DATA, message=dict(chat=dict(id=42))))
        runner._handle_persona_complete.assert_called_once()
        runner._answer_callback.assert_called_once()

    def test_permanent_update_quarantined(self):
        import tempfile
        import json
        from pathlib import Path
        runner = object.__new__(tg.TelegramBotRunner)
        runner._load_offset = Mock(return_value=1)
        runner._get_updates = Mock(side_effect=lambda offset: (
            [dict(update_id=1, message="bad"), dict(update_id=2, message="ok")] if offset == 1
            else [dict(update_id=3, message="/refresh")]))
        def handle(msg):
            if msg == "bad":
                raise ValueError("private")
        runner._handle_message = Mock(side_effect=handle)
        runner._save_offset = Mock()
        stop = Mock()
        stop.is_set.side_effect = [False]*5 + [True]
        with tempfile.TemporaryDirectory(dir=".") as tmp, patch.object(tg, "STATE_DIR", tmp), self.assertLogs(level="ERROR"):
            runner.run(stop=stop)
            self.assertEqual([c.args[0] for c in runner._save_offset.call_args_list], [2, 3, 4])
            record = json.loads(Path(tmp, "quarantine", "1.json").read_text())
            self.assertEqual((record["update_id"], record["attempts"], record["error"]), (1, 3, "ValueError"))
            self.assertNotIn("private", str(record))
        self.assertEqual([c.args[0] for c in runner._handle_message.call_args_list], ["bad", "ok", "bad", "bad", "/refresh"])

    def test_inner_poll_errors_escape_to_monitor(self):
        runner = object.__new__(tg.TelegramBotRunner)
        runner._load_offset = Mock(return_value=0)
        runner._get_updates = Mock(side_effect=ConnectionError("private"))
        stop = Mock()
        stop.is_set.side_effect = [False]*5 + [True]
        with self.assertLogs(level="ERROR"), self.assertRaises(ConnectionError):
            runner.run(stop=stop, health=Mock())
        self.assertEqual(runner._get_updates.call_count, 3)

    def test_quarantine_survives_restarts(self):
        from pathlib import Path
        for attempt in range(4):
            runner = object.__new__(tg.TelegramBotRunner)
            runner._load_offset = Mock(return_value=7)
            runner._get_updates = Mock(return_value=[dict(update_id=7, message="private")])
            runner._handle_message = Mock(side_effect=ValueError("token"))
            runner._save_offset = Mock()
            if attempt < 2:
                with self.assertLogs(level="ERROR"), self.assertRaises(ValueError):
                    runner.run(once=True)
                runner._save_offset.assert_not_called()
            else:
                runner.run(once=True)
                runner._save_offset.assert_called_once_with(8)
            self.assertEqual(runner._handle_message.call_count, int(attempt < 3))
        self.assertFalse(Path(tg.STATE_DIR, "retry", "7.json").exists())
        self.assertTrue(Path(tg.STATE_DIR, "quarantine", "7.json").exists())
