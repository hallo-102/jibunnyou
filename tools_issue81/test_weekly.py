import unittest
from types import SimpleNamespace

from .weekly import combine_reports, report_weeks


class WeeklyTests(unittest.TestCase):
    def test_disjoint_scopes_and_unchanged_approval(self):
        positions = ("2026-12-12", "2026-12-19")
        scopes = []
        for i, when in enumerate(positions):
            scope = SimpleNamespace(period=(when, when), keys={(when.replace("-", ""), str(i))},
                                    approval={"id": i},
                                    report=lambda _: dict(formal_confirmed=True, settlements=[], daily={}))
            scopes.append((scope, []))
        first = report_weeks(scopes[:1])
        both = report_weeks(scopes)
        self.assertEqual(first["weekly_scopes"], both["weekly_scopes"][:1])
        with self.assertRaisesRegex(ValueError, "disjoint"):
            report_weeks([scopes[0], scopes[0]])

    def test_milestones_and_no_double_settlement(self):
        settled = [dict(day="20261212", race_id=str(i), strategy="T00", start="10:00", state="settled",
                        gross=100, refund=0, hit=0, profit=-100) for i in range(300)]
        report = dict(formal_confirmed=True, daily={}, settlements=settled)
        self.assertEqual(combine_reports([report])["cumulative"]["T00"]["milestones"], [30, 100, 300])
        with self.assertRaisesRegex(ValueError, "duplicate settlement key"):
            combine_reports([report, report])
