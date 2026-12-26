import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from alpha_registry import AlphaRegistry


class RegistryMigrationTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = str(Path(tmp.name) / "alphas.sqlite")
        self.registry = AlphaRegistry(self.path)

    def record(self, alpha_id, day):
        with patch("alpha_registry.utc_now", return_value=f"2025-01-{day:02d}T00:00:00+00:00"):
            self.registry.record_simulation("rank(close)", job_id=str(day), status="done",
                                            alpha_id=alpha_id, metrics={"sharpe": day})

    def test_reopen_preserves_rejected_first_variant(self):
        self.record("A", 1)
        self.registry.reject("A", reason="high turnover")
        before = self.registry.get_alpha("A")
        self.assertEqual(before["matched_platform_alpha"]["role"], "rejected_variant")
        after = AlphaRegistry(self.path).get_alpha("A")
        self.assertEqual(after["matched_platform_alpha"]["role"], "rejected_variant")
        self.assertEqual(after, before)

    def test_reopen_is_not_a_new_observation(self):
        self.record("A", 1)
        self.record("B", 2)
        self.registry.promote("B")
        self.record("A", 3)
        before = self.registry.history("A")
        reopened = AlphaRegistry(self.path)
        self.assertEqual(reopened.get_alpha("A")["canonical_alpha_id"], "B")
        self.assertEqual(reopened.get_alpha("A")["latest_alpha_id"], "A")
        self.assertEqual(reopened.history("A"), before)

    def test_legacy_backfill_uses_observation_times_and_runs_once(self):
        self.record("A", 1)
        self.record("B", 2)
        self.record("A", 3)
        with self.registry._connect() as conn:
            conn.execute("DROP TABLE alpha_platform_ids")
            conn.execute("ALTER TABLE alphas DROP COLUMN canonical_alpha_id")
            conn.execute("ALTER TABLE alphas DROP COLUMN latest_alpha_id")

        migrated = AlphaRegistry(self.path)
        alpha = migrated.get_alpha("A")
        self.assertEqual(alpha["platform_alpha_count"], 2)
        self.assertEqual(alpha["canonical_alpha_id"], "A")
        self.assertEqual(alpha["latest_alpha_id"], "A")
        variant = alpha["matched_platform_alpha"]
        self.assertEqual(variant["metrics"], {"sharpe": 3})
        self.assertEqual(variant["last_seen_at"], "2025-01-03T00:00:00+00:00")
        before = migrated.history("A")
        self.assertEqual(AlphaRegistry(self.path).history("A"), before)

    def test_missing_variant_backfill_preserves_existing_decisions(self):
        self.record("A", 1)
        self.record("B", 2)
        self.record("C", 3)
        self.registry.reject("A", reason="low fitness")
        with self.registry._connect() as conn:
            conn.execute("UPDATE alpha_platform_ids SET role = 'submitted' WHERE alpha_id = 'B'")
            conn.execute("DELETE FROM alpha_platform_ids WHERE alpha_id = 'C'")
        decisions = [self.registry.get_alpha(k)["matched_platform_alpha"] for k in ("A", "B")]
        migrated = AlphaRegistry(self.path)
        self.assertEqual(migrated.get_alpha("C")["resolved_by"], "platform_alpha_id")
        self.assertEqual([migrated.get_alpha(k)["matched_platform_alpha"] for k in ("A", "B")],
                         decisions)
