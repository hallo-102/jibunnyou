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
