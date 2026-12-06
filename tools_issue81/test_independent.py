"""Checks for the independent scorer's captured input contract."""

import json
import unittest

import pandas as pd

from .independent import capture_input
from .policy import FEATURE_COLUMNS


class IndependentInputTests(unittest.TestCase):
    def test_capture_rejects_schema_loss_and_distinguishes_missing_from_zero(self):
        key = {"rid_str": "202606050101", "馬番": 1}
        features = {name: 0.0 for name in FEATURE_COLUMNS}
        features["field_size_adjusted_finish"] = float("nan")
        frame = pd.DataFrame([dict(key, **features, dl_rank_score=0.5, dl_score=0.5)])
        context = pd.DataFrame([dict(key, **{"人気": 1, "単勝オッズ": 2.5, "場所": "中山",
                                           "芝・ダ": "芝", "馬場": "良", "頭数": 5,
                                           "クラス": "1勝", "dl_bonus_factor": 0.6})])
        payload = capture_input(pd, frame, context)
        row, = json.loads(payload)
        self.assertIsNone(row["features"]["field_size_adjusted_finish"])
        self.assertEqual(row["imputation"], {"field_size_adjusted_finish": "weighted_sum_zero"})
        self.assertIsNone(row["odds_observed_at"])
        self.assertNotEqual(capture_input(pd, frame.fillna(0), context), payload)
        with self.assertRaisesRegex(ValueError, "official feature set"):
            capture_input(pd, frame.drop(columns="field_size_adjusted_finish"), context)

    def test_market_evidence_requires_per_horse_time_and_matching_source(self):
        from .integration import market_observations

        race = dict(day="20261205", race_id="202606050112", scheduled_start_at="2026-12-05T16:20+09:00")
        inputs = {1: dict(popularity=2, odds=3.4)}
        quote = dict(horse_no=1, **inputs[1], observed_at="2026-12-05T15:20+09:00")
        source = "b" * 64
        market = dict(lane="observed", day=race["day"], race_id=race["race_id"], source_sha256=source,
                      source_url="https://example.org/market", acquisition_log_sha256="a" * 64, rows=[quote])
        self.assertEqual(market_observations(market, race, inputs, source), {1: quote})
        for invalid in (None, "2026-12-05T15:20", race["scheduled_start_at"]):
            with self.assertRaisesRegex(ValueError, "pre-start odds"):
                market_observations(dict(market, rows=[dict(quote, observed_at=invalid)]), race, inputs, source)
        with self.assertRaisesRegex(ValueError, "different lane"):
            market_observations(dict(market, lane="test_clock"), race, inputs, source)
        with self.assertRaisesRegex(ValueError, "market source differs"):
            market_observations(market, race, inputs, "c" * 64)
