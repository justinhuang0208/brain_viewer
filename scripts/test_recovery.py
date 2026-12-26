import csv
import json
import multiprocessing
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import requests

from brain_viewer import cli_services as svc
from brain_viewer.alpha_registry import AlphaRegistry
from brain_viewer.cli_services import JobStore


def response(http=200, **payload):
    r = requests.Response()
    r.status_code = http
    r.url = "https://api.worldquantbrain.com/simulations"
    r.headers["Retry-After"] = "0"
    r._content = json.dumps(payload).encode()
    return r


def details():
    return response(**{"is": {"sharpe": 1.8, "fitness": 1.2, "turnover": .1}})


def increment(directory, job):
    svc.JOBS_DIR = directory
    for i in range(20):
        JobStore.mutate(job, lambda j: j.update(counter=j["counter"] + 1))


class Recovery(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(dir=".")
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        for name in ("DATA_DIR", "ALPHA_DETAILS_DIR", "JOBS_DIR", "STOP_DIR", "CLI_STATE_DIR"):
            path = self.root / name
            path.mkdir()
            self.enterContext(patch.object(svc, name, str(path)))
        self.registry = AlphaRegistry(str(self.root / "db"))
        self.enterContext(patch.object(svc, "get_registry", return_value=self.registry))
        self.enterContext(patch.object(svc, "load_persisted_session", return_value=requests.Session()))
        self.enterContext(patch.object(svc, "get_session_for_request", return_value=(requests.Session(), None, None)))
        self.enterContext(patch.object(svc, "_notify_simulation_job_complete"))
        self.send = self.enterContext(patch.object(requests.Session, "send", side_effect=AssertionError("network")))
        self.get = self.enterContext(patch.object(svc.CLISimulationSession, "get", side_effect=self.fixture))
        self.post = self.enterContext(patch.object(svc.CLISimulationSession, "post", side_effect=AssertionError("POST")))
        self.path = str(self.root / "job.csv")

    def fixture(self, url, **kwargs):
        if "/alphas/" in url:
            return details()
        return response(200, status="COMPLETE", alpha="A" + url.split("/")[-1])

    def job(self, n):
        self.params = [dict(code="rank(close)", uuid=str(i), decay=i) for i in range(n)]
        return JobStore.create("simulate", {"params": self.params}, dict(status="running", result_file=self.path))

    def item(self, i):
        return dict(uuid=str(i), alpha="rank(close)", simulation_url=f"https://api.worldquantbrain.com/simulations/{i}")

    def count(self):
        with self.registry._connect() as conn:
            return conn.execute("SELECT COUNT(*) FROM simulations WHERE status='done'").fetchone()[0]

    def test_checked_zero_and_idempotence(self):
        job = self.job(20)
        completed = [dict(self.item(i), row=[0]*15) for i in range(5)]
        # These legacy rows already exist on disk and have no verifiable alpha ID.
        svc._sync_results(self.path, completed)
        items = [self.item(i) for i in reversed(range(12))]
        items.extend(dict(uuid=str(i), state="pending") for i in range(12, 20))
        JobStore.update(job, completed_rows=completed, simulation_items=items)
        report = svc.simulate_reconcile(job)
        for k, n in dict(checked_count=7, recovered_count=7, completed_count=12,
                         not_started_count=8, new_submissions=0).items():
            self.assertEqual(report[k], n, report["errors"])
        for row in report["recovered"]:
            self.assertEqual(row["row"][4], int(row["uuid"]))
        before = Path(self.path).stat().st_mtime_ns
        for i in range(3):
            again = svc.simulate_reconcile(job)
            self.assertEqual(again["recovered_count"], 0)
            self.assertEqual(again["job"], report["job"])
        self.assertEqual(self.count(), 7)
        with open(self.path, newline="") as fh:
            rows = list(csv.DictReader(fh))
        self.assertEqual(len(rows), 12)
        self.assertEqual(sum(list(row.values()) == ["0"] * 15 for row in rows), 5)
        self.assertEqual(Path(self.path).stat().st_mtime_ns, before)
        self.assertEqual(svc.simulate_results(job)["total"], 12)
        self.post.assert_not_called()

    def test_zero_repair_and_duplicates(self):
        job = self.job(1)
        item = dict(self.item(0), alpha_id="A0")
        JobStore.update(job, failed_items=[item, {"simulation_url": item["simulation_url"]}],
                        simulation_items=[item])
        svc._sync_results(self.path, [{"row": [0]*13 + ["https://platform.worldquantbrain.com/alpha/A0", "rank(close)"]}])
        self.get.side_effect = [response(500), details()]
        self.assertEqual(svc.simulate_reconcile(job)["skipped"][0]["reason"], "retryable")
        report = svc.simulate_reconcile(job)
        self.assertEqual(report["duplicate_count"], 2)
        self.assertFalse(report["job"]["failed_items"])
        self.assertEqual(report["job"]["completed_rows"][0]["row"][6:8], [1.8, 1.2])
        result = svc.simulate_results(job)
        self.assertEqual(result["total"], 1)
        self.assertEqual(result["rows"][0]["sharpe"], 1.8)
        with open(self.path, newline="") as fh:
            rows = list(csv.DictReader(fh))
            self.assertEqual([(r["sharpe"], r["fitness"]) for r in rows], [("1.8", "1.2")])
        with self.registry._connect() as conn:
            metrics = conn.execute("SELECT metrics_json FROM simulations").fetchone()[0]
            self.assertEqual(json.loads(metrics)["fitness"], 1.2)
        self.post.assert_not_called()

    def test_reconcile_trailing_newline_twice(self):
        job = self.job(1)
        self.params[0]["code"] = "  rank(close)\n"
        JobStore.update(job, params={"params": self.params}, failed_items=[self.item(0)])
        self.get.side_effect = [response(status="RUNNING"), response(status="COMPLETE", alpha="A0"), details()]
        first = svc.simulate_reconcile(job)
        self.assertEqual(first["still_running_count"], 1)
        self.assertEqual(first["job"]["simulation_items"][0]["alpha"], "rank(close)")
        second = svc.simulate_reconcile(job)
        self.assertEqual(second["ambiguous_count"], 0)
        self.assertEqual(second["recovered_count"], 1)
        self.assertEqual(second["recovered"][0]["alpha"], "rank(close)")
        self.post.assert_not_called()

    def test_reconcile_normalizes_existing_alpha_and_committed_code(self):
        job = self.job(2)
        JobStore.update(job, failed_items=[self.item(0)],
                        simulation_items=[dict(self.item(0), alpha=" rank(close)\n")])
        committed = {"1": dict(alpha_id="A1", params=dict(code=" rank(close)\n"))}
        candidates = list(svc._reconcile_candidates(JobStore.get(job), committed))
        self.assertEqual([(item["alpha"], conflict) for item, conflict, _ in candidates],
                         [("rank(close)", False), ("rank(close)", False)])

    def test_partial_and_ambiguous(self):
        job = self.job(7)
        items = [self.item(i) for i in range(5)]
        items.extend([dict(alpha="rank(close)", simulation_url="other"), dict(state="submit_unknown")])
        JobStore.update(job, simulation_items=items)
        self.get.side_effect = [response(200, status="COMPLETE", alpha="A"), details(),
                                response(200, status="WARNING", alpha="B"), details(),
                                response(200, status="RUNNING"), response(503), response(401)]
        result = svc.simulate_reconcile(job)
        self.assertEqual([i["reason"] for i in result["skipped"]], ["still_running", "retryable", "auth_required"])
        self.assertEqual(result["recovered_count"], 2)
        self.assertEqual(result["ambiguous_count"], 1)
        self.assertEqual(result["unresolved_count"], 1)
        self.post.assert_not_called()

    def test_crash_after_registry_or_csv(self):
        job = self.job(1)
        JobStore.update(job, simulation_items=[dict(self.item(0), alpha_id="A0")])
        with patch.object(svc, "_sync_results", side_effect=OSError("disk full")):
            self.assertEqual(svc.simulate_reconcile(job)["error_count"], 1)
        with patch.object(JobStore, "_write", side_effect=OSError("interrupted")):
            self.assertEqual(svc.simulate_reconcile(job)["error_count"], 1)
        self.assertEqual(svc.simulate_reconcile(job)["completed_count"], 1)
        self.assertEqual(self.count(), 1)
        self.assertEqual(svc.simulate_results(job)["total"], 1)

    def test_live_save_error_leaves_result_for_reconcile(self):
        job = svc.simulate_enqueue([dict(code="rank(close)")])
        self.post.side_effect = [self.created()]
        # The initial CSV sync succeeds, then the write after the registry commit fails.
        with patch.object(svc, "_sync_results", side_effect=[None, OSError("disk full")]), \
             patch.object(svc.CLISimulationSession, "_save_failure") as failure:
            result = svc.simulate_run(job)
        failure.assert_not_called()
        self.assertFalse(result["failed_items"])
        self.assertEqual(result["processed_count"], 0)
        self.assertEqual(result["simulation_items"][0]["alpha_id"], "Axyz")
        self.assertEqual(self.count(), 1)
        self.get.reset_mock()
        report = svc.simulate_reconcile(job)
        self.assertEqual(report["recovered_count"], 1)
        self.assertTrue(report["job"]["fully_successful"])
        self.get.assert_not_called()
        self.post.assert_called_once()

    def test_live_registry_error_does_not_lose_other_results(self):
        job = self.job(2)
        JobStore.update(job, simulation_items=[self.item(0), self.item(1)], failed_items=[])
        session = svc.CLISimulationSession(existing_session=requests.Session(), job_id=job, output_csv=self.path)
        record = self.registry.record_simulation_row

        def save(row, *, job_id, params):
            if params["uuid"] == "0":
                raise OSError("registry locked")
            return record(row, job_id=job_id, params=params)

        with patch.object(self.registry, "record_simulation_row", side_effect=save):
            completed = session.simulate(self.params)
        self.assertEqual([r["uuid"] for r in completed], ["1"])
        self.assertFalse(JobStore.get(job)["failed_items"])
        self.assertEqual(svc.simulate_reconcile(job)["completed_count"], 2)
        self.assertEqual(self.count(), 2)
        self.post.assert_not_called()

    def test_live_and_stopped(self):
        job = self.job(1)
        JobStore.update(job, pid=os.getpid(), simulation_items=[self.item(0)])
        self.assertEqual(svc.simulate_reconcile(job)["status"], "error")
        JobStore.update(job, status="stopped")
        with svc._execution_lease(job):
            self.assertEqual(svc.simulate_reconcile(job)["status"], "error")
        self.assertEqual(svc.simulate_reconcile(job)["job"]["status"], "stopped")
        self.post.assert_not_called()

    def test_concurrent_atomic(self):
        job = self.job(1)
        JobStore.update(job, counter=0)
        workers = [multiprocessing.Process(target=increment, args=(svc.JOBS_DIR, job)) for _ in range(4)]
        for proc in workers:
            proc.start()
        for proc in workers:
            proc.join(10)
            self.assertEqual(proc.exitcode, 0)
        with patch("brain_viewer.job_files.os.replace", side_effect=OSError("disk full")), self.assertRaises(OSError):
            JobStore.update(job, counter=-1)
        self.assertEqual(JobStore.get(job)["counter"], 80)

    def created(self):
        r = response(201)
        r.headers["Location"] = "/simulations/xyz"
        return r

    def test_cli_auto_run_default_settings_reach_simulation(self):
        from brain_viewer import brain_cli
        command = [
            "brain_cli.py", "evolution", "auto-run", "--template", "rank({field})", "--pool", "field=close",
            "--rounds", "1", "--generations", "1", "--pop-size", "1", "--top-k", "1",
            "--json", "--credentials", "fixture.json",
        ]
        self.post.side_effect = [self.created()]
        with patch("sys.argv", command), patch.object(brain_cli, "_JSON_MODE", True), \
             patch.object(brain_cli, "_out") as output:
            brain_cli.main()
        summary = output.call_args.args[0]
        self.assertEqual(summary["status"], "ok", summary.get("error"))
        self.assertEqual(summary["history"][0]["matched_results"], 1)
        self.post.assert_called_once()
        settings = self.post.call_args.kwargs["json"]["settings"]
        for key, value in dict(region="USA", delay=1, neutralization="SUBINDUSTRY",
                               decay=4, truncation=0.08, universe="TOP3000").items():
            self.assertEqual(settings[key], value, key)

    def test_auto_run_stop_interrupts_child_waiting_for_login(self):
        other = svc.simulate_enqueue([dict(code="other")])
        def stop_parent(*args):
            [parent] = JobStore.list_jobs("evolution")
            svc.evolution_stop(parent["id"])
            return {"status": "expired"}

        with patch.object(svc, "get_session_for_request", return_value=(None, "persona", "fixture")), \
             patch.object(svc, "_notify_login_issue"), \
             patch.object(svc, "auth_login_status", side_effect=stop_parent) as status, \
             patch.object(svc.time, "sleep", side_effect=AssertionError("kept waiting after stop")):
            result = svc.evolution_auto_run("rank(close)", {}, rounds=1)
        status.assert_called_once()
        self.assertEqual(result["status"], "stopped")
        child = JobStore.get(result["history"][0]["simulation_job_id"])
        self.assertEqual(child["status"], "stopped")
        self.assertFalse(child["auth_waiting"])
        self.assertFalse(JobStore.is_stop_requested(other))
        self.assertEqual(JobStore.get(other)["status"], "pending")
        self.post.assert_not_called()

    def test_auto_run_literal_formula_finishes_and_can_run_again(self):
        self.post.side_effect = [self.created(), self.created()]
        with patch.object(svc, "SIMULATION_SUBMIT_INTERVAL_SECONDS", 0):
            for _ in range(2):
                result = svc.evolution_auto_run("rank(close)", {}, rounds=1)
                self.assertEqual(result["status"], "ok")
                self.assertEqual(result["history"][0]["matched_results"], 1)
                self.assertEqual(JobStore.get(result["job_id"])["status"], "done")
        self.assertEqual(self.post.call_count, 2)

    def test_poll_recovers_after_fractional_retry_and_connection_loss(self):
        job = svc.simulate_enqueue([dict(code="x")])
        self.post.side_effect = [self.created()]
        waiting = response(status="RUNNING", progress=0.5)
        waiting.headers["Retry-After"] = "0.01"
        self.get.side_effect = [waiting, requests.ConnectionError(), response(status="COMPLETE", alpha="A"), details()]
        with patch.object(svc, "SIMULATION_POLL_BACKOFF_MAX_SECONDS", 0.01):
            done = svc.simulate_run(job)
        self.assertTrue(done["fully_successful"])
        self.assertEqual(self.get.call_count, 4)
        self.post.assert_called_once()

    def test_failed_poll_keeps_remote_reference_and_stops_timer(self):
        for reply, message in [
            (response(status="ERROR", message="invalid input"), "invalid input"),
            (response(status="COMPLETE"), "no alpha id"),
            (response(403), "403 Client Error"),
            (ValueError("malformed response"), "malformed response"),
        ]:
            with self.subTest(message=message), patch.object(svc, "SIMULATION_SUBMIT_INTERVAL_SECONDS", 0):
                job = svc.simulate_enqueue([dict(code="rank(close)")])
                self.post.side_effect = [self.created()]
                self.get.side_effect = [reply]
                [failure] = svc.simulate_run(job)["failed_items"]
                self.assertIn(message, failure["error"])
                self.assertEqual(failure["simulation_url"], svc.BRAIN_API_BASE + "/simulations/xyz")
                self.assertEqual(failure["active_timer_state"], "stopped")
                self.assertEqual(failure["state"], "failed")
                self.assertFalse(failure["retryable"])

    def test_killed_poll_resumes_in_worker(self):
        from brain_viewer import brain_worker
        job = svc.simulate_enqueue([dict(code="rank(close)")])
        uid = JobStore.get(job)["params"]["params"][0]["uuid"]

        def run():
            self.post.side_effect = [self.created()]
            self.get.side_effect = lambda *a, **k: os._exit(33)
            svc.simulate_run(job)
        child = multiprocessing.get_context("fork").Process(target=run)
        child.start()
        child.join(15)
        self.assertEqual(child.exitcode, 33)
        stale = JobStore.get(job)
        self.assertTrue(stale["heartbeat_at"])
        self.assertEqual(stale["simulation_items"][0]["state"], "submitted")
        brain_worker.BrainWorker()._run_pending_jobs_once()
        done = JobStore.get(job)
        self.assertEqual(done["status"], "done", done.get("error"))
        self.assertEqual(done["completed_rows"][0]["uuid"], uid)
        self.assertEqual(done["resume_count"], 1)
        self.post.assert_not_called()

    def test_progress_unknown_and_pending(self):
        job = svc.simulate_enqueue([dict(code="rank(close)", uuid="same")]*3)
        j = JobStore.get(job)
        items = j["simulation_items"]
        self.assertEqual(len({i["uuid"] for i in items}), 3)
        items[0].update(alpha_id="first")
        items[1].update(state="submitting")
        JobStore.update(job, simulation_items=items, status="running")
        svc.simulate_reconcile(job)
        svc.simulate_cleanup_stale(resume=True)
        self.post.side_effect = [self.created()]
        done = svc.simulate_run(job)
        self.assertEqual(done["completed_count"], 2)
        self.assertEqual(done["failed_items"][0]["error_code"], "submit_unknown")
        self.assertEqual(done["status"], "failed")
        self.assertEqual(svc.simulate_results(job)["total"], 2)
        self.post.assert_called_once()

    def test_stop_and_competing_claim(self):
        job = svc.simulate_enqueue([dict(code="x")])
        with svc._execution_lease(job):
            self.assertEqual(svc.simulate_run(job)["status"], "error")
        svc.simulate_stop(job)
        self.assertEqual(JobStore.get(job)["status"], "stopped")
        self.assertEqual(svc.simulate_run(job)["status"], "error")
        self.post.assert_not_called()

    def test_future_exception(self):
        job = svc.simulate_enqueue([dict(code="x")])
        with patch.object(svc.CLISimulationSession, "_process_one", side_effect=RuntimeError("bad parse")):
            done = svc.simulate_run(job)
        self.assertEqual(done["status"], "failed")
        self.assertEqual(done["processed_count"], 1)
        self.assertEqual(done["failed_items"][0]["error"], "bad parse")
        self.assertFalse(done["fully_successful"])

    def test_failure_strips_alpha_in_both_item_lists(self):
        code = "  rank(close)\n"
        job = svc.simulate_enqueue([dict(code=code)])
        self.post.side_effect = [self.created()]
        self.get.side_effect = [response(status="ERROR", message="bad formula")]
        failed = svc.simulate_run(job)
        for key in ("failed_items", "simulation_items"):
            self.assertEqual(failed[key][0]["alpha"], "rank(close)")
        self.assertEqual(failed["params"]["params"][0]["code"], code)

    def test_run_retries_only_pending_after_login_expired(self):
        job = svc.simulate_enqueue([dict(code="x"), dict(code="y")])
        second = self.created()
        second.headers["Location"] += "2"
        self.post.side_effect = [self.created(), second]
        fetch = svc.CLISimulationSession._fetch_alpha_row

        def expire(session, *args, **kwargs):
            result = fetch(session, *args, **kwargs)
            session.login_expired = True
            return result

        with patch.object(svc, "SIMULATION_MAX_WORKERS", 1), \
             patch.object(svc, "SIMULATION_SUBMIT_INTERVAL_SECONDS", 0), \
             patch.object(svc.CLISimulationSession, "_fetch_alpha_row", autospec=True, side_effect=expire):
            paused = svc.simulate_run(job)
        self.assertEqual(paused["status"], "login_expired")
        self.assertEqual(paused["summary"]["status"], paused["status"])
        self.assertEqual([i["state"] for i in paused["simulation_items"]], ["done", "pending"])
        self.assertFalse(paused["failed_items"])
        self.post.assert_called_once()
        done = svc.simulate_run(job)
        self.assertTrue(done["fully_successful"])
        self.assertIsNone(done["error"])
        self.assertEqual([c.kwargs["json"]["regular"] for c in self.post.call_args_list], ["x", "y"])

    def test_worker_login_failure_requires_explicit_retry(self):
        from brain_viewer import brain_worker
        job = svc.simulate_enqueue([dict(code="x")])
        items = JobStore.get(job)["simulation_items"]
        items[0].update(state="submitted", simulation_url=self.item(0)["simulation_url"])
        JobStore.update(job, status="running", simulation_items=items)
        worker = brain_worker.BrainWorker()
        with patch.object(svc, "get_session_for_request", return_value=(None, "error", "expired")) as login, \
             patch.object(svc, "_notify_login_issue"):
            worker._run_pending_jobs_once()
            worker._run_pending_jobs_once()
        login.assert_called_once()
        self.assertEqual(JobStore.get(job)["status"], "login_expired")
        self.assertTrue(svc.simulate_run(job)["fully_successful"])
        self.post.assert_not_called()

    def test_login_expired_leaves_unsubmitted_item_pending(self):
        job = svc.simulate_enqueue([dict(code="x"), dict(code="y")])
        saved = JobStore.get(job)
        params = saved["params"]["params"]
        items = saved["simulation_items"]
        items[0].update(alpha_id="A0")
        JobStore.update(job, simulation_items=items)
        session = svc.CLISimulationSession(existing_session=requests.Session(), job_id=job, output_csv=self.path)

        def expire(*args, **kwargs):
            session.login_expired = True
            return details()

        self.get.side_effect = expire
        with patch.object(svc, "SIMULATION_MAX_WORKERS", 1):
            self.assertEqual(len(session.simulate(params)), 1)
        paused = JobStore.get(job)
        self.assertFalse(paused["failed_items"])
        self.assertEqual(paused["simulation_items"][1]["state"], "pending")
        self.post.assert_not_called()
        self.get.side_effect = self.fixture
        self.post.side_effect = [self.created()]
        self.assertTrue(svc.simulate_run(job)["fully_successful"])
        self.post.assert_called_once()
        self.assertEqual(self.post.call_args.kwargs["json"]["regular"], "y")

    def test_stop_during_submit_retry(self):
        job = svc.simulate_enqueue([dict(code="x")])

        def stop(*args, **kwargs):
            JobStore.request_stop(job)
            return response(429)

        self.post.side_effect = stop
        with patch.object(self.registry, "record_simulation") as record:
            result = svc.simulate_run(job)
        self.assertEqual(result["status"], "stopped")
        self.assertFalse(result["failed_items"])
        record.assert_not_called()

    def test_retry_submit_poll_details(self):
        job = svc.simulate_enqueue([dict(code="x")])
        self.post.side_effect = [response(429), self.created()]
        self.get.side_effect = [response(503), response(200, alpha="ABC"), response(502), details()]
        with patch.object(svc, "SIMULATION_SUBMIT_INTERVAL_SECONDS", 0):
            done = svc.simulate_run(job)
        self.assertTrue(done["fully_successful"], done)
        self.assertEqual(self.post.call_count, 2)
        self.assertEqual(self.post.call_args.kwargs["timeout"], 30)
        self.assertEqual(self.get.call_count, 4)

    def test_submit_unknown_not_retried(self):
        with patch.object(svc, "SIMULATION_SUBMIT_INTERVAL_SECONDS", 0):
            for error in [requests.ReadTimeout(), response(500), response(201), requests.exceptions.ProxyError()]:
                self.post.side_effect = [error]
                job = svc.simulate_enqueue([dict(code="x")])
                done = svc.simulate_run(job)
                self.assertEqual(done["failed_items"][0]["error_code"], "submit_unknown")
                self.assertEqual(svc.simulate_reconcile(job)["unresolved_count"], 1)
        self.assertEqual(self.post.call_count, 4)

    def test_resume_retry_budget(self):
        job = svc.simulate_enqueue([dict(code="x")])
        items = JobStore.get(job)["simulation_items"]
        items[0].update(state="submit_retry", attempt_count=2, next_retry_at="2020-01-01T00:00:00")
        JobStore.update(job, simulation_items=items)
        self.post.side_effect = [response(429)]
        result = svc.simulate_run(job)
        self.post.assert_called_once()
        self.assertEqual(result["failed_items"][0]["error_code"], "retry_exhausted")

    def test_labels_follow_uuid(self):
        job = svc.simulate_enqueue([dict(code="x", decay=4), dict(code="x", decay=8)],
                                   meta=[dict(label="four"), dict(label="eight")])
        items = JobStore.get(job)["simulation_items"]
        for index, item in enumerate(items):
            item.update(alpha_id=f"Result{index}")
        JobStore.update(job, simulation_items=items[::-1])
        svc.simulate_reconcile(job)
        rows = svc.simulate_results(job)["rows"]
        self.assertEqual([(r["label"], r["input_index"], r["settings"]["decay"]) for r in rows],
                         [("eight", 1, 8), ("four", 0, 4)])

    def test_offline_validate(self):
        with svc._datasets_db(str(self.root)) as conn:
            conn.execute("INSERT INTO dataset_fields VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                         ("ds", "price", "", "", "USA", 1, "TOP3000", .2, 1, 2, "now"))
            conn.commit()
        with patch.object(svc, "DATASETS_DIR", str(self.root)):
            result = svc.validate_simulation_params_payload([
                dict(code="rank("*65 + "price" + ")"*65),
                dict(code="rank("*64 + "price" + ")"*64, region="ASI")])
        self.assertTrue(result["valid"])
        self.assertEqual([w["index"] for w in result["warnings"]], [0, 0])
        self.assertEqual(result["warnings"][1]["coverage"], .2)

    def test_diff_and_raw(self):
        def series(key, **kwargs):
            vals = [0, 1, 4, 6, 11] if key == "x" else [0, 5, 8, None, 11]
            return dict(payload=dict(records=[[str(i), v] for i, v in reversed(list(enumerate(vals)))]))
        with patch.object(svc, "_load_or_fetch_alpha_pnl_payload", side_effect=series):
            diff = svc.alpha_correlation("x", ["y"])
            raw = svc.alpha_correlation("x", ["y"], transform="raw")
        self.assertEqual(diff["transform"], "diff")
        self.assertEqual(diff["correlations"][0]["overlap_count"], 2)
        self.assertAlmostEqual(diff["correlations"][0]["correlation"], -1)
        self.assertGreater(raw["correlations"][0]["correlation"], .8)

    def test_process_gate_and_pending_stop_during_claim(self):
        import time
        ctx = multiprocessing.get_context("fork")
        job = svc.simulate_enqueue([dict(code="x")])
        gate = Path(svc.CLI_STATE_DIR, "submit.after")
        start = ctx.Event()
        times = ctx.Queue()

        def reserve():
            session = svc.CLISimulationSession(existing_session=requests.Session())
            start.wait()
            with session._submit_window(gate) as acquired:
                if acquired:
                    times.put(time.time())
                    time.sleep(.1)
                    gate.write_text(str(time.time() + .2))

        processes = [ctx.Process(target=reserve) for _ in range(2)]
        for process in processes:
            process.start()
        start.set()
        for process in processes:
            process.join(5)
            self.assertEqual(process.exitcode, 0)
        self.assertGreaterEqual(abs(times.get(timeout=1) - times.get(timeout=1)), .29)
        JobStore.request_stop(job)
        self.assertEqual(svc.simulate_run(job)["status"], "stopped")
        self.post.assert_not_called()

    def test_heartbeat_and_busy_executor(self):
        import time
        job = svc.simulate_enqueue([dict(code="x")])
        def blocked(*args, **kwargs):
            before = JobStore.get(job)["heartbeat_at"]
            time.sleep(.25)
            self.assertNotEqual(JobStore.get(job)["heartbeat_at"], before)
            self.assertEqual(svc.simulate_cleanup_stale(resume=True)["cleaned_count"], 0)
            self.assertEqual(svc.simulate_run(job)["status"], "error")
            return self.created()
        self.post.side_effect = blocked
        with patch.object(svc, "HEARTBEAT_SECONDS", .03):
            result = svc.simulate_run(job)
        self.assertTrue(result["fully_successful"], result)

    def test_stop_during_details_retry_or_refresh(self):
        for http in (503, 401):
            with self.subTest(http=http):
                job = svc.simulate_enqueue([dict(code="x")])
                self.post.side_effect = [self.created()]

                def stop(url, **kwargs):
                    if "/alphas/" in url:
                        JobStore.request_stop(job)
                        return response(http)
                    return self.fixture(url, **kwargs)

                self.get.side_effect = stop
                with patch.object(svc, "SIMULATION_SUBMIT_INTERVAL_SECONDS", 0):
                    result = svc.simulate_run(job)
                self.assertEqual(result["status"], "stopped")
                self.assertFalse(result["failed_items"])
                self.assertEqual(result["simulation_items"][0]["alpha_id"], "Axyz")
                with self.registry._connect() as conn:
                    self.assertIsNone(conn.execute("SELECT 1 FROM simulations WHERE status='failed'").fetchone())
                self.get.side_effect = [details()]
                self.assertEqual(svc.simulate_reconcile(job)["recovered_count"], 1)

    def test_stop_during_refresh_or_poll_skips_next_details_get(self):
        for stage in ("refresh", "poll"):
            with self.subTest(stage=stage):
                job = svc.simulate_enqueue([dict(code="x")])
                self.post.side_effect = [self.created()]
                self.get.reset_mock()

                def stop_and_refresh(*args):
                    JobStore.request_stop(job)
                    return dict(status="logged_in")

                def get(url, **kwargs):
                    if "/alphas/" in url:
                        if JobStore.is_stop_requested(job):
                            return response(503 if stage == "refresh" else 404)
                        return response(401)
                    if stage == "poll":
                        JobStore.request_stop(job)
                    return self.fixture(url)

                self.get.side_effect = get
                with patch.object(svc, "SIMULATION_SUBMIT_INTERVAL_SECONDS", 0), \
                     patch.object(svc, "_notify_login_issue"), \
                     patch.object(svc, "auth_login_status", side_effect=stop_and_refresh) as refresh:
                    result = svc.simulate_run(job)
                self.assertEqual(result["status"], "stopped")
                self.assertEqual(refresh.call_count, int(stage == "refresh"))
                self.assertEqual(self.get.call_count, 2 if stage == "refresh" else 1)
                self.assertEqual(result["simulation_items"][0]["alpha_id"], "Axyz")
                self.assertFalse(result["failed_items"])
                with self.registry._connect() as conn:
                    self.assertIsNone(conn.execute("SELECT 1 FROM simulations WHERE status='failed'").fetchone())

    def test_stop_on_last_active_sleep_beats_timeout(self):
        job = svc.simulate_enqueue([dict(code="x")])
        self.post.side_effect = [self.created()]
        poll = response(status="RUNNING")
        poll.headers["Retry-After"] = "1"
        self.get.side_effect = [poll]

        def stop(seconds):
            JobStore.request_stop(job)
            clock.monotonic.return_value += seconds

        with patch.object(svc, "SIMULATION_ACTIVE_TIMEOUT_SECONDS", 1), patch.object(svc, "time") as clock:
            clock.time.return_value = clock.monotonic.return_value = 100
            clock.sleep.side_effect = stop
            result = svc.simulate_run(job)
        self.assertEqual(result["status"], "stopped")
        self.assertFalse(result["failed_items"])
        self.get.assert_called_once()

    def test_stop_preserves_inflight_success_and_remote_failure(self):
        for success in (True, False):
            with self.subTest(success=success):
                job = svc.simulate_enqueue([dict(code="x")])
                self.post.side_effect = [self.created()]

                def get(url, **kwargs):
                    if not success or "/alphas/" in url:
                        JobStore.request_stop(job)
                    return self.fixture(url) if success else response(status="ERROR", message="bad formula")

                self.get.side_effect = get
                with patch.object(svc, "SIMULATION_SUBMIT_INTERVAL_SECONDS", 0):
                    result = svc.simulate_run(job)
                self.assertEqual(result["status"], "stopped")
                if success:
                    self.assertEqual(result["completed_count"], 1)
                else:
                    self.assertEqual(result["failed_items"][0]["error"], "bad formula")

    def test_failed_details_never_write_placeholder(self):
        job = svc.simulate_enqueue([dict(code="x")])
        self.post.side_effect = [self.created()]
        self.get.side_effect = [response(200, alpha="ABC"), response(500), response(500), response(500), details()]
        done = svc.simulate_run(job)
        self.assertEqual(done["failed_items"][0]["error_code"], "retry_exhausted")
        self.assertEqual(svc.simulate_results(job)["total"], 0)
        self.assertEqual(svc.simulate_reconcile(job)["recovered_count"], 1)
        self.assertEqual(svc.simulate_results(job)["rows"][0]["fitness"], 1.2)
        self.post.assert_called_once()

    def test_conflicting_settings_and_ids(self):
        job = self.job(3)
        a = dict(self.item(0), effective_settings=dict(decay=9))
        b = dict(self.item(1), simulation_url="duplicate")
        c = dict(self.item(2), simulation_url="duplicate")
        JobStore.update(job, simulation_items=[a, b, c])
        report = svc.simulate_reconcile(job)
        self.assertEqual(report["ambiguous_count"], 2)
        self.get.assert_not_called()
        self.post.assert_not_called()

    def test_legacy_alpha_id_only(self):
        job = self.job(1)
        item = dict(alpha="rank(close)", alpha_id="Result")
        JobStore.update(job, failed_items=[item], simulation_items=[item])
        first = svc.simulate_reconcile(job)
        self.assertEqual(first["recovered_count"], 1)
        self.assertEqual(first["job"]["failed_count"], 0)
        self.assertEqual(svc.simulate_reconcile(job)["checked_count"], 0)
        self.get.assert_called_once()
        self.post.assert_not_called()

    def test_twenty_items_resume_once_each(self):
        from brain_viewer import brain_worker
        job = svc.simulate_enqueue([dict(code="rank(close)", decay=i) for i in range(20)])
        posts = self.root / "posts"
        def accept(url, json, **kwargs):
            index = json["settings"]["decay"]
            with posts.open("a") as fh:
                print(index, file=fh)
            r = self.created()
            r.headers["Location"] = f"/simulations/{index}"
            return r

        def interrupt(url, **kwargs):
            if url.endswith("/simulations/6"):
                os._exit(34)
            return self.fixture(url)

        def run():
            self.get.side_effect = interrupt
            svc.simulate_run(job)

        self.post.side_effect = accept
        with patch.object(svc, "SIMULATION_MAX_WORKERS", 1), \
             patch.object(svc, "SIMULATION_SUBMIT_INTERVAL_SECONDS", 0):
            child = multiprocessing.get_context("fork").Process(target=run)
            child.start()
            child.join(45)
            self.assertEqual(child.exitcode, 34)
            self.assertGreater(JobStore.get(job)["completed_count"], 0)
            brain_worker.BrainWorker()._run_pending_jobs_once()
        done = JobStore.get(job)
        self.assertEqual(done["status"], "done")
        self.assertEqual(done["completed_count"], 20)
        self.assertEqual(sorted(map(int, posts.read_text().splitlines())), list(range(20)))
        self.assertEqual(self.count(), 20)
        with open(done["result_file"], newline="") as fh:
            rows = list(csv.DictReader(fh))
            self.assertEqual(len(rows), 20)
            for row in rows:
                self.assertTrue(row["link"].endswith("/A"+row["decay"]))

    def test_untrusted_location_and_resume(self):
        created = self.created()
        created.headers["Location"] = "//evil.invalid/simulations/123"
        self.post.side_effect = [created]
        job = svc.simulate_enqueue([dict(code="x")])
        done = svc.simulate_run(job)
        self.get.assert_not_called()
        self.assertEqual(done["failed_items"][0]["error_code"], "submit_unknown")
        self.assertNotIn("evil.invalid", json.dumps(done))
        for url in ("https://evil.invalid/simulations/a", "http://api.worldquantbrain.com/simulations/a",
                    svc.BRAIN_API_BASE + ":444/simulations/a", svc.BRAIN_API_BASE + "/other/a",
                    "https://x@api.worldquantbrain.com/simulations/a", svc.BRAIN_API_BASE + "/simulations/%2e%2e"):
            job = svc.simulate_enqueue([dict(code="x")])
            items = JobStore.get(job)["simulation_items"]
            items[0].update(simulation_url=url, state="submitted")
            JobStore.update(job, simulation_items=items)
            self.assertEqual(svc.simulate_reconcile(job)["error_count"], 1)
            self.assertEqual(svc.simulate_run(job)["completed_count"], 0)
        self.get.assert_not_called()
        self.post.assert_called_once()

    def test_redirect_and_alpha_path_rejected(self):
        job = self.job(2)
        JobStore.update(job, simulation_items=[self.item(0), dict(self.item(1), alpha_id="../unsafe")])
        redirect = response(302, status="COMPLETE", alpha="A")
        redirect.headers["Location"] = "https://evil.invalid"
        self.get.side_effect = [redirect]
        self.assertEqual(svc.simulate_reconcile(job)["error_count"], 2)
        self.get.assert_called_once()
        self.assertIs(self.get.call_args.kwargs["allow_redirects"], False)
        session = svc.CLISimulationSession(existing_session=requests.Session())
        with self.assertRaises(requests.RequestException):
            session.send(requests.Request("GET", "https://evil.invalid").prepare())
        self.send.assert_not_called()

    def test_enqueue_registry_failure_and_uuid_replay(self):
        params = [dict(code="x", uuid="client-1")]
        with patch.object(self.registry, "record_queued_many", side_effect=OSError()), self.assertRaises(OSError):
            svc.simulate_enqueue(params)
        self.assertFalse(svc.simulate_list(statuses=["pending"]))
        job = svc.simulate_enqueue(params)
        self.assertEqual(svc.simulate_enqueue(params), job)
        self.assertEqual(len(svc.simulate_list()), 1)
        self.post.side_effect = [requests.ReadTimeout()]
        self.assertEqual(svc.simulate_run(job)["failed_items"][0]["error_code"], "submit_unknown")
        self.assertEqual(svc.simulate_enqueue(params), job)
        self.assertFalse(svc.simulate_list(statuses=["pending"]))
        self.post.assert_called_once()

    def test_request_id_replay_and_conflict(self):
        params = [dict(code="rank(close)")]
        job = svc.simulate_enqueue(params, request_id="req-1")
        self.assertEqual(svc.simulate_enqueue(params, request_id="req-1"), job)
        with self.assertRaises(ValueError):
            svc.simulate_enqueue([dict(code="other")], request_id="req-1")
        self.assertNotEqual(svc.simulate_enqueue(params, request_id="req-2"), job)

    def test_shared_location_or_alpha(self):
        for same_url in (True, False):
            first, second = self.created(), self.created()
            if not same_url:
                second.headers["Location"] += "2"
            self.post.side_effect = [first, second]
            self.get.side_effect = lambda url, **kw: (details() if "/alphas/" in url else
                                                       response(status="COMPLETE", alpha="A1"))
            job = svc.simulate_enqueue([dict(code="x", decay=d) for d in (4, 8)])
            with patch.object(svc, "SIMULATION_MAX_WORKERS", 1), patch.object(svc, "SIMULATION_SUBMIT_INTERVAL_SECONDS", 0):
                done = svc.simulate_run(job)
            self.assertEqual(done["completed_count"], 1)
            self.assertEqual(done["failed_items"][0]["state"], "ambiguous")
            self.assertEqual(done["completed_rows"][0]["row"][4], 4)
            report = svc.simulate_reconcile(job)
            self.assertEqual((report["ambiguous_count"], report["unresolved_count"]), (1, 0))
            self.assertEqual(report["checked_count"], 0)

    def test_collision_does_not_clear_failure(self):
        self.post.side_effect = [self.created(), self.created()]
        self.get.side_effect = [response(status="ERROR"), response(status="COMPLETE", alpha="A"), details()]
        job = svc.simulate_enqueue([dict(code="x", decay=d) for d in (4, 8)])
        with patch.object(svc, "SIMULATION_MAX_WORKERS", 1), patch.object(svc, "SIMULATION_SUBMIT_INTERVAL_SECONDS", 0):
            done = svc.simulate_run(job)
        self.assertEqual((done["failed_count"], done["completed_count"]), (2, 0))
        self.assertEqual(done["simulation_items"][0]["state"], "failed")
        self.assertEqual(done["simulation_items"][1]["state"], "ambiguous")

    def test_inconsistent_details(self):
        job = self.job(1)
        JobStore.update(job, simulation_items=[dict(self.item(0), alpha_id="A0")])
        for mismatch in (dict(regular={"code": "other"}), dict(settings={"decay": 8})):
            self.get.side_effect = [response(**details().json(), **mismatch)]
            self.assertEqual(svc.simulate_reconcile(job)["ambiguous_count"], 1)
        self.assertEqual(self.count(), 0)

    def test_legacy_resolve_before_get(self):
        job = self.job(1)
        partial = dict(self.item(0))
        del partial["uuid"]
        JobStore.update(job, failed_items=[dict(uuid="0", alpha_id="A0")], simulation_items=[partial])
        report = svc.simulate_reconcile(job)
        self.assertEqual((report["checked_count"], report["recovered_count"], report["completed_count"]), (1, 1, 1))
        self.get.assert_called_once()
        row = report["recovered"][0]
        row.pop("simulation_url", None)
        JobStore.update(job, completed_rows=[row], simulation_items=[dict(partial, alpha_id="A0")])
        for _ in range(3):
            again = svc.simulate_reconcile(job)
            self.assertEqual((again["checked_count"], again["recovered_count"]), (0, 0))
        self.get.assert_called_once()

    def test_unverified_csv_hidden_and_preserved(self):
        job = self.job(2)
        items = [dict(self.item(i), alpha_id=f"A{i}") for i in range(2)]
        JobStore.update(job, simulation_items=items, completed_rows=[])
        rows = [dict(row=[0]*6 + [score] + [0]*6 + [f"https://platform.worldquantbrain.com/alpha/A{i}", "rank(close)"])
                for i, score in enumerate((0, 2.3))]
        svc._sync_results(self.path, rows)
        self.get.side_effect = [response(500), response(500)]
        svc.simulate_reconcile(job)
        self.assertEqual(svc.simulate_results(job)["rows"], [])
        self.get.side_effect = [response(**{"is": dict(sharpe=0, fitness=1, turnover=.1)}), response(500)]
        svc.simulate_reconcile(job)
        self.assertEqual([r["sharpe"] for r in svc.simulate_results(job)["rows"]], [0])
        self.get.side_effect = [response(500)]
        svc.simulate_reconcile(job)
        with open(self.path) as fh:
            self.assertEqual([float(r["sharpe"]) for r in csv.DictReader(fh)], [0, 2.3])

    def test_registry_first_result_repairs_views(self):
        for target, method in ((svc, "_sync_results"), (JobStore, "_write")):
            job = self.job(1)
            JobStore.update(job, simulation_items=[dict(self.item(0), alpha_id="A0")])
            self.get.side_effect = [details(), response(**{"is": dict(sharpe=2.3, fitness=1, turnover=.1)})]
            with patch.object(target, method, side_effect=OSError("interrupted")):
                self.assertEqual(svc.simulate_reconcile(job)["error_count"], 1)
            report = svc.simulate_reconcile(job)
            self.assertEqual(report["job"]["completed_rows"][0]["row"][6], 1.8)
            self.assertEqual(svc.simulate_results(job)["rows"][0]["sharpe"], 1.8)
            with open(self.path) as fh:
                self.assertEqual(next(csv.DictReader(fh))["sharpe"], "1.8")
            with self.registry._connect() as conn:
                metrics = conn.execute("SELECT metrics_json FROM simulations WHERE job_id=?", (job,)).fetchone()
            self.assertEqual(json.loads(metrics[0])["sharpe"], 1.8)
            self.assertEqual(svc.simulate_reconcile(job)["checked_count"], 0)

    def test_reconcile_does_not_overwrite_csv_with_conflicting_manifest(self):
        job = self.job(1)
        session = svc.CLISimulationSession(existing_session=requests.Session())
        row = session._alpha_row_from_payload("A0", self.params[0], details().json())
        svc._sync_results(self.path, [dict(row=row)])
        original = Path(self.path).read_bytes()
        for column, value in ((1, 0), (14, "rank(open)")):
            with self.subTest(column=column):
                invalid = row.copy()
                invalid[column] = value
                entry = dict(uuid="0", row=invalid)
                JobStore.update(job, completed_rows=[entry])
                report = svc.simulate_reconcile(job)
                self.assertEqual(Path(self.path).read_bytes(), original)
                self.assertEqual(report["ambiguous_count"], 1)
                self.assertEqual(report["job"]["completed_rows"], [entry])
                self.assertEqual(self.count(), 0)
        self.get.assert_not_called()
        self.post.assert_not_called()

    def test_reconcile_mixed_results_only_syncs_verified_rows(self):
        job = self.job(2)
        session = svc.CLISimulationSession(existing_session=requests.Session())
        first = session._alpha_row_from_payload("A0", self.params[0], details().json())
        svc._sync_results(self.path, [dict(row=first)])
        first[1] = 0
        JobStore.update(job, completed_rows=[dict(self.item(0), row=first)],
                        simulation_items=[self.item(1)])
        for expected in (1, 0):
            report = svc.simulate_reconcile(job)
            self.assertEqual(report["ambiguous_count"], 1)
            self.assertEqual(report["recovered_count"], expected)
            with open(self.path, newline="") as fh:
                rows = list(csv.DictReader(fh))
            self.assertCountEqual([(r["decay"], r["delay"]) for r in rows], [("0", "1"), ("1", "1")])
            self.assertEqual(self.count(), 1)
        self.post.assert_not_called()

    def test_reconcile_checks_all_manifest_references_before_backfill(self):
        session = svc.CLISimulationSession(existing_session=requests.Session())
        for conflict in ("item", "uuid", "link"):
            with self.subTest(conflict=conflict):
                job = self.job(2)
                row = session._alpha_row_from_payload("A0", self.params[0], details().json())
                svc._sync_results(self.path, [dict(row=row)])
                original = Path(self.path).read_bytes()
                row[6] = 99
                completed = [dict(uuid="0", row=row)]
                items = []
                if conflict == "item":
                    items.append(dict(self.item(0), alpha_id="A1"))
                else:
                    index = 0 if conflict == "uuid" else 1
                    second = session._alpha_row_from_payload("A0", self.params[index], details().json())
                    completed.append(dict(uuid=str(index), row=second))
                JobStore.update(job, simulation_items=items, completed_rows=completed)
                report = svc.simulate_reconcile(job)
                self.assertEqual(Path(self.path).read_bytes(), original)
                self.assertTrue(report["ambiguous"])
                self.assertFalse(self.registry.completed_simulations(job))
        self.get.assert_not_called()
        self.post.assert_not_called()

    def test_resume_with_pending_result_keeps_disputed_row_out_of_csv(self):
        job = svc.simulate_enqueue([dict(code="x"), dict(code="y")])
        saved = JobStore.get(job)
        first = saved["params"]["params"][0]
        row = svc.CLISimulationSession(existing_session=requests.Session())._alpha_row_from_payload(
            "A", first, details().json())
        svc._sync_results(self.path, [dict(row=row)])
        row[1] = 0
        JobStore.update(job, completed_rows=[dict(uuid=first["uuid"], row=row)], result_file=self.path)
        self.assertEqual(svc.simulate_reconcile(job)["ambiguous_count"], 1)
        self.post.side_effect = [self.created()]
        svc.simulate_run(job)
        self.post.assert_called_once()
        with open(self.path, newline="") as fh:
            rows = list(csv.DictReader(fh))
        self.assertCountEqual([(r["code"], r["delay"]) for r in rows], [("x", "1"), ("y", "1")])
        self.assertEqual(self.count(), 1)

    def test_poll_must_not_reuse_disputed_alpha_link(self):
        job = self.job(2)
        row = svc.CLISimulationSession(existing_session=requests.Session())._alpha_row_from_payload(
            "A0", self.params[0], details().json())
        svc._sync_results(self.path, [dict(row=row)])
        original = Path(self.path).read_bytes()
        row[1] = 0
        JobStore.update(job, completed_rows=[dict(uuid="0", row=row)], simulation_items=[self.item(1)])
        self.get.side_effect = [response(status="COMPLETE", alpha="A0"), details()]
        report = svc.simulate_reconcile(job)
        self.assertEqual(Path(self.path).read_bytes(), original)
        self.assertEqual(report["recovered_count"], 0)
        self.assertEqual(self.count(), 0)
        self.post.assert_not_called()

    def test_manifest_backfills_registry(self):
        job = self.job(1)
        row = svc.CLISimulationSession(existing_session=requests.Session())._alpha_row_from_payload(
            "A0", self.params[0], details().json())
        JobStore.update(job, completed_rows=[dict(self.item(0), row=row)])
        with patch.object(self.registry, "record_simulation_row", side_effect=OSError("disk")):
            self.assertEqual(svc.simulate_reconcile(job)["error_count"], 1)
        self.assertFalse(Path(self.path).exists())
        for _ in range(2):
            self.assertEqual(svc.simulate_reconcile(job)["error_count"], 0)
        self.assertTrue(Path(self.path).is_file())
        self.assertEqual(self.count(), 1)
        self.get.assert_not_called()

    def test_legacy_pending_isolated(self):
        from brain_viewer import brain_worker
        bad = self.job(1)
        JobStore.update(bad, status="pending", simulation_items=[self.item(0)])
        good = svc.simulate_enqueue([dict(code="x")])
        self.post.side_effect = [self.created()]
        worker = brain_worker.BrainWorker()
        for _ in range(3):
            worker._run_pending_jobs_once()
        self.assertEqual(JobStore.get(good)["status"], "done")
        self.assertTrue(JobStore.get(bad)["error"])
        self.assertEqual(JobStore.get(bad)["simulation_items"], [self.item(0)])
        self.assertNotEqual(JobStore.get(bad)["status"], "pending")
        self.post.assert_called_once()

    def test_concurrent_enqueue_after_publish_crash(self):
        params = [dict(code="rank(close)")]
        with patch.object(JobStore, "mutate", side_effect=OSError("publish")), self.assertRaises(OSError):
            svc.simulate_enqueue(params, request_id="batch")
        [before] = svc.simulate_list()
        self.assertEqual(before["status"], "preparing")
        self.assertEqual(svc.simulate_run(before["id"])["status"], "error")
        ctx = multiprocessing.get_context("fork")
        receipts = ctx.Queue()

        def submit():
            receipts.put(svc.simulate_enqueue(params, request_id="batch"))

        workers = [ctx.Process(target=submit) for _ in range(4)]
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join(10)
            self.assertEqual(worker.exitcode, 0)
            self.assertEqual(receipts.get(timeout=1), before["id"])
        [after] = svc.simulate_list()
        self.assertEqual(after["status"], "pending")
        self.assertEqual(after["simulation_items"], before["simulation_items"])
        with self.registry._connect() as conn:
            self.assertEqual(conn.execute("SELECT count(*) FROM alpha_events WHERE event_type='queued'").fetchone()[0], 1)
        self.post.assert_not_called()

    def test_registry_only_resume_no_resubmission(self):
        job_id = svc.simulate_enqueue([dict(code="rank(close)")])
        job = JobStore.get(job_id)
        param = job["params"]["params"][0]
        row = svc.CLISimulationSession(existing_session=requests.Session())._alpha_row_from_payload(
            "A0", param, details().json())
        self.registry.record_simulation_row(row, job_id=job_id, params=param)
        JobStore.update(job_id, failed_items=[dict(uuid=param["uuid"], state="failed")])
        result = svc.simulate_run(job_id)
        self.assertTrue(result["fully_successful"])
        self.assertFalse(result["failed_items"])
        self.assertEqual(result["completed_rows"][0]["row"], row)
        self.assertEqual(self.count(), 1)
        self.get.assert_not_called()
        self.post.assert_not_called()

    def completed_with_failure(self, status):
        job = svc.simulate_enqueue([dict(code="x")])
        self.post.side_effect = [self.created()]
        done = svc.simulate_run(job)
        item = dict(done["simulation_items"][0], state="failed", status="failed", error_code="internal_error",
                    error="stale failure")
        JobStore.update(job, status=status, simulation_items=[item], failed_items=[item], error="incomplete")
        JobStore.mutate(job, svc._refresh_simulation_summary)
        self.get.reset_mock()
        return job

    def test_reconcile_closed_job_clears_stale_failure_twice(self):
        job = self.completed_with_failure("failed")
        self.assertEqual(JobStore.get(job)["processed_count"], 2)
        first = svc.simulate_reconcile(job)
        second = svc.simulate_reconcile(job)
        self.assertEqual(first["job"], second["job"])
        for report in (first, second):
            self.assertEqual((report["error_count"], report["ambiguous_count"], report["recovered_count"]), (0, 0, 0))
            done = report["job"]
            self.assertEqual(done["status"], "done")
            self.assertTrue(done["fully_successful"])
            self.assertEqual((done["summary"]["processed_count"], done["failed_count"]), (1, 0))
            item = done["simulation_items"][0]
            self.assertEqual((item["state"], item["status"], item["error"], item["error_code"]),
                             ("done", "done", None, None))
        self.get.assert_not_called()
        self.post.assert_called_once()

    def test_reconcile_completed_conflict_keeps_failure(self):
        job = self.completed_with_failure("failed")
        saved = JobStore.get(job)
        for key, change in (("completed_rows", dict(alpha_id="other")), ("failed_items", dict(alpha_id="other")),
                            ("failed_items", dict(effective_settings=dict(decay=99)))):
            with self.subTest(key=key, change=change):
                records = {k: saved[k] for k in ("completed_rows", "failed_items")}
                records[key] = [dict(saved[key][0], **change)]
                JobStore.update(job, **records)
                report = svc.simulate_reconcile(job)
                self.assertTrue(report["ambiguous_count"])
                self.assertEqual(report["job"]["failed_items"], records["failed_items"])
                self.assertEqual(report["job"]["simulation_items"][0]["state"], "failed")
        self.get.assert_not_called()
        self.post.assert_called_once()

    def test_resume_clears_failure_for_already_completed_row(self):
        job = self.completed_with_failure("pending")
        resumed = svc.simulate_run(job)
        self.assertFalse(resumed["failed_items"])
        self.assertEqual(resumed["processed_count"], 1)
        self.assertEqual(resumed["simulation_items"][0]["state"], "done")
        self.assertNotEqual(resumed["simulation_items"][0].get("status"), "failed")
        self.post.assert_called_once()

    def test_resume_completed_identity_conflict_does_not_block_pending(self):
        job = svc.simulate_enqueue([dict(code="x"), dict(code="y")])
        saved = JobStore.get(job)
        first, second = saved["params"]["params"]
        row = svc.CLISimulationSession(existing_session=requests.Session())._alpha_row_from_payload(
            "A", first, details().json())
        self.registry.record_simulation_row(row, job_id=job, params=first)
        items = saved["simulation_items"]
        items[0].update(state="failed", alpha_id="B", error="stale failure")
        JobStore.update(job, simulation_items=items, failed_items=[items[0]],
                        completed_rows=[dict(uuid=first["uuid"], alpha_id="A", row=row)])
        self.post.side_effect = [self.created()]

        resumed = svc.simulate_run(job)
        self.post.assert_called_once()
        self.assertEqual(self.post.call_args.kwargs["json"]["regular"], "y")
        self.assertEqual([r["uuid"] for r in resumed["completed_rows"]], [first["uuid"], second["uuid"]])
        self.assertEqual(resumed["failed_items"], [items[0]])
        self.assertEqual(resumed["status"], "failed")
        self.assertIn("Incomplete results", resumed["error"])

    def test_resume_restores_registry_metrics_before_clearing_failure(self):
        job = self.completed_with_failure("pending")
        rows = JobStore.get(job)["completed_rows"]
        rows[0]["row"][6] = 77
        JobStore.update(job, completed_rows=rows)
        resumed = svc.simulate_run(job)
        self.assertTrue(resumed["fully_successful"])
        self.assertEqual(svc.simulate_results(job)["rows"][0]["sharpe"], 1.8)
        with open(resumed["result_file"]) as fh:
            self.assertEqual([r["sharpe"] for r in csv.DictReader(fh)], ["1.8"])
        self.get.assert_not_called()
        self.post.assert_called_once()

    def test_live_details_conflict(self):
        job_id = svc.simulate_enqueue([dict(code="rank(close)", decay=1)])
        self.post.side_effect = [self.created()]
        self.get.side_effect = [response(status="COMPLETE", alpha="A"),
                                response(**details().json(), settings=dict(decay=7))]
        result = svc.simulate_run(job_id)
        self.assertEqual(result["failed_items"][0]["state"], "ambiguous")
        self.assertEqual(result["completed_count"], 0)
        self.assertEqual(svc.simulate_reconcile(job_id)["checked_count"], 0)
        self.assertEqual(self.count(), 0)
        self.assertEqual(self.get.call_count, 2)

    def test_malformed_pending_isolated(self):
        from brain_viewer import brain_worker
        bad = JobStore.create("simulate", ["bad"])
        good = svc.simulate_enqueue([dict(code="x")])
        self.post.side_effect = [self.created()]
        brain_worker.BrainWorker()._run_pending_jobs_once()
        self.assertEqual(JobStore.get(bad)["status"], "needs_reconcile")
        self.assertEqual(JobStore.get(good)["status"], "done")
        self.post.assert_called_once()

    def test_same_alpha_different_references_not_merged(self):
        job = self.job(2)
        JobStore.update(job, simulation_items=[dict(self.item(i), alpha_id="A") for i in range(2)])
        report = svc.simulate_reconcile(job)
        self.assertEqual(report["ambiguous_count"], 1)
        self.assertEqual(report["completed_count"], 0)
        self.get.assert_not_called()
        self.post.assert_not_called()

    def test_registry_repairs_missing_item_and_divergent_manifest(self):
        job = self.job(1)
        param = self.params[0]
        row = svc.CLISimulationSession(existing_session=requests.Session())._alpha_row_from_payload(
            "A0", param, details().json())
        self.registry.record_simulation_row(row, job_id=job, params=param)
        report = svc.simulate_reconcile(job)
        self.assertEqual(report["recovered_count"], 1)
        entry = report["recovered"][0]
        entry["row"][6] = 2.3
        JobStore.update(job, completed_rows=[entry], recovered_items=[entry])
        svc._sync_results(self.path, [entry])
        repaired = svc.simulate_reconcile(job)
        self.assertEqual(repaired["recovered_count"], 0)
        for key in ("completed_rows", "recovered_items"):
            self.assertEqual(repaired["job"][key][0]["row"], row)
        with open(self.path) as fh:
            self.assertEqual(next(csv.DictReader(fh))["sharpe"], "1.8")
        self.get.assert_not_called()
        self.post.assert_not_called()

    def test_legacy_settings_resolve_and_conflict(self):
        job = self.job(2)
        only_url = dict(self.item(1), effective_settings=dict(decay=1))
        del only_url["uuid"]
        JobStore.update(job, failed_items=[dict(uuid="1", alpha_id="A1")],
                        simulation_items=[only_url])
        report = svc.simulate_reconcile(job)
        self.assertEqual([r["uuid"] for r in report["recovered"]], ["1"])
        self.assertEqual(report["checked_count"], 1)
        self.assertEqual(svc.simulate_reconcile(job)["checked_count"], 0)
        self.get.assert_called_once()
        job = self.job(1)
        JobStore.update(job, failed_items=[dict(self.item(0), effective_settings=dict(decay=9))],
                        simulation_items=[dict(self.item(0), effective_settings=dict(decay=0))])
        self.assertEqual(svc.simulate_reconcile(job)["ambiguous_count"], 1)
        self.get.assert_called_once()

    def test_cancel_preparing_job_prevents_publish(self):
        params = [dict(code="x")]
        with patch.object(self.registry, "record_queued_many", side_effect=OSError()), self.assertRaises(OSError):
            svc.simulate_enqueue(params, request_id="cancel")
        [job] = svc.simulate_list()
        svc.simulate_stop(job["id"])
        self.assertEqual(svc.simulate_enqueue(params, request_id="cancel"), job["id"])
        self.assertEqual(JobStore.get(job["id"])["status"], "stopped")
        self.post.assert_not_called()
