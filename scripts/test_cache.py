import tempfile
from pathlib import Path
import unittest
from unittest.mock import Mock, patch

import cli_services as svc
from alpha_registry import AlphaRegistry


class Cache(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(dir=".")
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.registry = AlphaRegistry(str(self.root / "test.sqlite"))
        self.enterContext(patch.object(svc, "get_registry", return_value=self.registry))
        self.session = Mock()
        self.enterContext(patch.object(svc, "load_persisted_session", return_value=self.session))

    def test_active_snapshot(self):
        def page(ids, count=2):
            r = Mock()
            r.json.return_value = dict(count=count, results=[dict(id=i, status="ACTIVE") for i in ids])
            return r
        self.session.get.side_effect = [page(["A"]), page(["B"]), page(["C"]), page([]), page(["C"], 1)]
        result = svc.sync_active()
        self.assertEqual([x["alpha_id"] for x in result["items"]], ["A", "B"])
        self.assertTrue(result["items"][0]["fetched_at"])
        self.assertEqual(svc.sync_active()["status"], "error")
        self.assertEqual(self.registry.active_snapshot()["snapshot_id"], result["snapshot_id"])
        def payload(key, **kwargs):
            return dict(payload=dict(records=[["a", 1], ["b", 2], ["c", 4]]))
        with patch.object(svc, "_load_or_fetch_alpha_pnl_payload", side_effect=payload):
            corr = svc.alpha_correlation("A", [], target_scope="active")
        self.assertEqual(corr["correlations"][0]["target_identifier"], "B")
        self.assertEqual(len(svc.sync_active()["items"]), 1)

    def test_manual_history(self):
        r = self.registry
        r.save_active(["A"])
        r.record_platform_correlation("A", "self", "complete", 0)
        r.record_platform_correlation("B", "self", "rate_limited", retry_after=60)
        rows = r.pending_correlations(["A", "B", "C"], "self")
        self.assertEqual([x["status"] for x in rows], ["rate_limited", "unqueried"])
        self.assertFalse(rows[0]["eligible"])
        self.assertEqual(len(r.pending_correlations(["A"], "prod")), 1)
        r.save_active(["B"])
        self.assertTrue(r.pending_correlations(["A"], "self")[0]["snapshot_changed"])
        r.record_platform_correlation("A", "self", "unknown")
        self.assertEqual(len(r.platform_history("A", "self")), 2)
        with self.assertRaises(ValueError):
            r.record_platform_correlation("A", "prod", "complete", None)
        self.session.get.assert_not_called()

    def test_dataset_scopes_and_incremental(self):
        path = str(self.root)
        (self.root / "foo_fields_formatted.csv").write_text("Field,Description\nx,X\n")
        self.assertEqual(svc.datasets_scopes(path)[0]["cache_backend"], "legacy_csv")
        self.assertEqual(svc.datasets_search("foo", path, region="ASI"), [])
        def request(*args, params, **kwargs):
            response = Mock()
            response.json.return_value = dict(count=1, results=[dict(id="price" if "dataset.id" in params else "foo")])
            return self.session, response
        with patch.object(svc, "get_session_for_request", return_value=(self.session, None, None)), \
             patch.object(svc, "_dataset_api_request", side_effect=request) as api:
            svc.datasets_refresh(path, universes=["A"], dataset_id="foo")
            self.assertEqual(svc.datasets_scopes(path)[0]["universe_details"][0]["completeness"], "partial")
            self.assertEqual(svc.datasets_refresh(path, universes=["A"], incremental=True)["rows"], 1)
            refreshed = svc.datasets_refresh(path, universes=["A", "B"], incremental=True)
            self.assertEqual(refreshed["skipped_universes"], ["A"])
            self.assertEqual(api.call_count, 5)
            self.assertEqual(len(svc.datasets_search("foo", path)), 2)
            self.assertTrue(all(u["full_at"] for u in svc.datasets_scopes(path)[0]["universe_details"]))

    def test_auth_time_and_pending(self):
        import datetime
        import requests
        import time
        import wq_session
        timing = str(self.root / "timing.mock")
        now = datetime.datetime.now()
        session = requests.Session()
        session.cookies.set("fixture", "example", expires=int(time.time())+300)
        wq_session._save_timing(session, now, timing)
        info = wq_session.auth_timing(now, timing)
        self.assertTrue(0 < info["remaining_seconds"] <= 300)
        self.assertIsNone(wq_session.auth_timing(now+datetime.timedelta(hours=1), timing)["expires_at"])
        session.persona_created_at = "created"
        with patch.object(svc, "load_pending_persona_session", return_value=(session, "fixture")):
            status = svc.auth_login_status()
        self.assertEqual(status["persona_created_at"], "created")
        self.assertEqual(status["next_action"], "complete")
        self.assertEqual(status["expired_action"], "renew")
