import unittest
from tempfile import TemporaryDirectory
from pathlib import Path
from types import SimpleNamespace

from .weekly import combine_reports, monday, publish_registry, report_weeks
from .validation import digest, json_bytes


class WeeklyTests(unittest.TestCase):
    def test_disjoint_scopes_and_unchanged_approval(self):
        positions = ("2026-12-12", "2026-12-19", "2026-12-26")
        scopes = []
        for i, when in enumerate(positions):
            scope = SimpleNamespace(period=(when, when), keys={(when.replace("-", ""), str(i))},
                                    approval={"id": i},
                                    report=lambda _: dict(formal_confirmed=True, settlements=[], daily={}))
            scopes.append((scope, []))
        with TemporaryDirectory() as tmp:
            lock = Path(tmp) / "registry"
            entries = [dict(week=monday(s.period[0]), approval_sha256=digest(json_bytes(s.approval)))
                       for s, _ in scopes]
            first_lock = Path(tmp) / "registry-v1"
            publish_registry(first_lock, positions[0], entries[:1])
            publish_registry(lock, positions[0], entries[1:], previous=first_lock)
            with self.assertRaisesRegex(ValueError, "cannot be changed"):
                publish_registry(Path(tmp) / "bad", positions[0],
                                 [dict(entries[0], approval_sha256="a" * 64)], previous=lock)
            first = report_weeks(scopes[:1], lock, first=positions[0], through=positions[0])
            both = report_weeks(scopes, lock, first=positions[0], through=positions[2])
            self.assertTrue(both["formal_confirmed"])
            self.assertEqual(first["weekly_scopes"], both["weekly_scopes"][:1])
            only_first = report_weeks(scopes[:1], lock, first=positions[0], through=positions[1])
            self.assertEqual(only_first["missing_weeks"], ["2026-12-14"])
            self.assertFalse(only_first["formal_confirmed"])
            only_second = report_weeks(scopes[1:2], lock, first=positions[0], through=positions[1])
            self.assertEqual(only_second["missing_weeks"], ["2026-12-07"])
            self.assertTrue(only_second["cumulative"]["T03"]["provisional"])
            middle_missing = report_weeks([scopes[0], scopes[2]], lock, first=positions[0], through=positions[2])
            self.assertEqual(middle_missing["missing_weeks"], ["2026-12-14"])
            self.assertEqual(middle_missing["unregistered_weeks"], [])
            self.assertFalse(middle_missing["formal_confirmed"])
            with self.assertRaisesRegex(ValueError, "disjoint"):
                report_weeks([scopes[0], scopes[0]], lock, first=positions[0], through=positions[1])

    def test_milestones_and_no_double_settlement(self):
        settled = [dict(day="20261212", race_id=str(i), strategy="T00", start="10:00", state="settled",
                        gross=100, refund=0, hit=0, profit=-100) for i in range(300)]
        report = dict(formal_confirmed=True, daily={}, settlements=settled)
        self.assertEqual(combine_reports([report])["cumulative"]["T00"]["milestones"], [30, 100, 300])
        with self.assertRaisesRegex(ValueError, "duplicate settlement key"):
            combine_reports([report, report])
