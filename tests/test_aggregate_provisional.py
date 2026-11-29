"""保存済みランの暫定参考評価の受入試験。"""

from datetime import date
import os
from pathlib import Path

import pandas as pd
import pytest

from model_registry import sha256_file
from tools.aggregate_provisional import aggregate, checked_result, ranked_race, results_for_day


def test_results_must_be_on_target_date_sheet(tmp_path):
    path = tmp_path / "settled.xlsx"
    pd.DataFrame({"レースID": ["202608090101"]}).to_excel(path, sheet_name="20260808", index=False)
    item = {"results_workbook": path.name, "results_workbook_sha256": sha256_file(path)}
    assert results_for_day(tmp_path, item, date(2026, 8, 9), ["202608090101"]) == (
        {}, ("missing_results_date_sheet", None),
    )


def test_saved_feature_and_score_numbers_must_match():
    features = pd.DataFrame({"馬番": [1, 2, 3]})
    scores = pd.DataFrame({"馬番": [1, 2, 4], "rank": [1, 2, 3]})
    assert ranked_race(features, scores) is None


@pytest.mark.parametrize(("top", "payouts", "reason"), [
    ([1, 2, 9], {"単勝": {"1": 200}, "複勝": {"1": 100, "2": 150, "9": 200}, "3連複": {"1-2-9": 500}},
     "finish_or_payout_mismatch"),
    ([1, 2, 3], {"単勝": {"1": 200}, "複勝": {"1": 100, "2": 150, "3": 200}, "3連複": {"1-2-4": 500}},
     "finish_or_payout_mismatch"),
    ([1, 2, 3], {"単勝": {"1": 200}}, "missing_or_invalid_payout"),
])
def test_workbook_result_must_match_scored_runners_and_ticket(top, payouts, reason):
    raw = {"race_id": "202608090101", "finish_top3": top, "payouts": payouts}
    result, actual, detail = checked_result(raw, set(range(1, 9)), {"top": top, "payouts": payouts})
    assert result is None
    assert actual == reason
    assert detail


def test_saved_20260809_nas_acceptance_run(tmp_path):
    run = os.environ.get("PERIOD_ACCEPTANCE_20260809_RUN")
    inventory = os.environ.get("PERIOD_ACCEPTANCE_20260809_INVENTORY")
    if not run and not inventory:
        pytest.skip("NAS受入試験の保存済みランと開催日目録を環境変数で指定")
    assert run and inventory, "両方のパスを指定してください"
    report = aggregate(Path(run), Path(inventory), tmp_path, only_date=date(2026, 8, 9))
    assert report["included_races"] == report["excluded_races"] == 0
    assert all(row["races"] == 0 for row in report["comparison"])
