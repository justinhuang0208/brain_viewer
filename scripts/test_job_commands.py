import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from brain_viewer import brain_cli
from brain_viewer import cli_services as svc
from brain_viewer.cli_services import JobStore


class JobCommands(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        for key in ("CLI_STATE_DIR", "JOBS_DIR", "STOP_DIR", "DATASETS_DIR", "DATA_DIR"):
            path = self.root / key
            path.mkdir()
            self.enterContext(patch.object(svc, key, str(path)))
        self.registry = self.enterContext(patch.object(svc, "get_registry")).return_value

    def cli(self, *args):
        out, err = io.StringIO(), io.StringIO()
        with patch("sys.argv", ["brain_cli.py", *args]), patch.object(brain_cli, "_JSON_MODE", False), \
                patch("sys.stdout", out), patch("sys.stderr", err):
            try:
                brain_cli.main()
                code = 0
            except SystemExit as exc:
                code = exc.code
        return code, out.getvalue(), err.getvalue()

    def test_validation_and_enqueue_reject_invalid_inputs_without_creating_jobs(self):
        for params in ([], [{"code": 123}], [{"code": "x", "neutralization": None}],
                       [{"code": "x"}, {"code": "  "}], [{"code": "x", "delay": False}],
                       [{"code": "x", "truncation": float("nan")}], [{"code": "x", "region": ""}],
                       [{"code": "x", "decay": "4"}], [{"code": "x", "universe": None}]):
            with self.subTest(params=params):
                report = svc.validate_simulation_params_payload(params)
                self.assertFalse(report["valid"])
                self.assertTrue(report["errors"])
                with self.assertRaises(ValueError):
                    svc.simulate_enqueue(params)
        self.registry.record_queued_many.assert_not_called()
        self.assertEqual(JobStore.list_jobs(), [])

    def test_cli_rejects_empty_batch_before_enqueue_or_immediate_run(self):
        with patch.object(svc, "simulate_run", return_value={"status": "done"}) as run:
            for command in ("enqueue", "run"):
                with self.subTest(command=command):
                    code, out, _ = self.cli("simulate", command, "--params-json", "[]", "--json")
                    self.assertEqual(code, 1)
                    self.assertFalse(json.loads(out)["ok"])
                    self.assertTrue(json.loads(out)["errors"])
            run.assert_not_called()
        self.assertFalse(JobStore.list_jobs())

    def test_validation_keeps_zero_settings_and_checks_metadata(self):
        params = [dict(code="rank(close)", delay=0, decay=0, truncation=0)]
        self.assertTrue(svc.validate_simulation_params_payload(params)["valid"])
        job = svc.simulate_enqueue(params)
        settings = JobStore.get(job)["simulation_items"][0]["effective_settings"]
        self.assertEqual([settings[k] for k in ("delay", "decay", "truncation")], [0, 0, 0])
        with self.assertRaises(ValueError):
            svc.simulate_enqueue(params, meta=[])
        self.assertEqual(len(JobStore.list_jobs()), 1)

    def test_invalid_saved_settings_stop_before_login(self):
        job = svc.simulate_enqueue([dict(code="rank(close)")])
        payload = JobStore.get(job)["params"]
        payload["params"][0]["neutralization"] = None
        JobStore.update(job, params=payload)
        with patch.object(svc, "CLISimulationSession") as session, patch.object(svc, "_notify_simulation_job_complete"):
            self.assertEqual(svc.simulate_run(job)["status"], "needs_reconcile")
            session.assert_not_called()

    def test_missing_backtest_fails_in_text_and_json(self):
        missing = str(self.root / "missing.csv")
        for flags in ([], ["--json"]):
            with self.subTest(flags=flags):
                code, out, err = self.cli("evolution", "from-backtest", missing, "--template",
                                          "rank({field})", "--pool", "field=close", *flags)
                self.assertEqual(code, 1)
                self.assertIn("missing.csv", out if flags else err)
                self.assertNotIn("Matched", out)
                if flags:
                    self.assertFalse(json.loads(out)["ok"])

    def test_evolution_results_in_text_and_json(self):
        job = svc.evolution_enqueue("rank({field})", {"field": ["close"]})
        path = self.root / "evolution.json"
        JobStore.update(job, status="done", result_file=str(path))
        candidates = [dict(score=0.7, candidate={"field": "close"}, code="rank(close)")]
        for saved in (candidates, dict(rounds_completed=2, history=[{}, {}], final_results=candidates),
                      dict(rounds_completed=0, history=[], final_results=[])):
            with self.subTest(saved=saved):
                path.write_text(json.dumps(saved))
                code, out, _ = self.cli("evolution", "results", job)
                self.assertEqual(code, 0)
                results = saved["final_results"] if isinstance(saved, dict) else saved
                self.assertIn(f"{len(results)} evolved candidates", out)
                if results:
                    self.assertIn("rank(close)", out)
                    self.assertIn("score=0.7000", out)
                code, out, _ = self.cli("evolution", "results", job, "--json")
                self.assertEqual(code, 0)
                self.assertEqual(json.loads(out)["data"]["results"], saved)

    def test_stop_wrong_job_type_never_mutates_manifest_or_stop_flag(self):
        for kind, command in (("evolution", "simulate"), ("simulate", "evolution")):
            with self.subTest(kind=kind):
                job = JobStore.create(kind, {})
                saved = JobStore.get(job)
                code, out, _ = self.cli(command, "stop", job, "--json")
                self.assertEqual(code, 1)
                self.assertFalse(json.loads(out)["ok"])
                self.assertEqual(JobStore.get(job), saved)
                self.assertFalse(JobStore.is_stop_requested(job))

    def test_pending_evolution_stop_is_immediate_and_survives_claim(self):
        job = svc.evolution_enqueue("rank({field})", {"field": ["close"]})
        self.assertEqual(svc.evolution_stop(job)["status"], "ok")
        self.assertEqual(JobStore.get(job)["status"], "stopped")
        with patch.object(svc, "evolution_run") as evolve:
            self.assertEqual(svc.evolution_run_job(job)["status"], "error")
            self.assertEqual(svc.evolution_auto_run("x", {}, job_id=job)["status"], "error")
            evolve.assert_not_called()
        self.assertEqual(JobStore.get(job)["status"], "stopped")

    def test_running_evolution_receives_stop_request(self):
        job = svc.evolution_enqueue("rank({field})", {"field": ["close"]}, pop_size=1, generations=2)
        def stop(_):
            self.assertEqual(svc.evolution_stop(job)["status"], "ok")
            self.assertTrue(JobStore.is_stop_requested(job))
        self.assertEqual(svc.evolution_run_job(job, progress_cb=stop)["status"], "stopped")
