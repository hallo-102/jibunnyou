"""保存済みランの固定重み除外とベースライン照合。"""

import os
from pathlib import Path

import pandas as pd
import pytest

from model_registry import sha256_file
from test_period_model_comparison import PAYOUTS, audit  # noqa: F401
from tools import compare_period_models as period
from tools import feature_exclusion as exclusion
from tools.aggregate_provisional import COHORT, aggregate
from tools.compare_ab_models import PROJECT_ROOT, baselines_from, read_json, save_json
from tools.period_comparison_inputs import AuditInputs, inventory


def test_zero_and_dominant_weights_replay_real_purchase_decision():
    frame = pd.DataFrame({
        **dict.fromkeys(period.FEAT_COLS, 0.0),
        "rid_str": "202608090101", "馬番": list(range(1, 9)),
        "馬名": [f"馬{i}" for i in range(1, 9)], "人気": list(range(1, 9)),
        "place_name": "東京", "surface_name": "芝", "distance_m": 1600, "race_class": "1勝クラス",
        "avg_finish": list(range(100, 20, -10)), "avg_pop": list(range(1, 9)),
    })
    weights = {"__default__": {**dict.fromkeys(period.FEAT_COLS, 0.0), "avg_finish": 100.0, "avg_pop": 10.0}}
    variants = {name: vector for name, _, _, vector in
                exclusion.weight_variants(weights, exclusion.feature_groups(exclusion.weighted_features(weights)))}
    evidence = {
        "input_grade": "B", "start_at": "2026-08-09T12:00:00+09:00",
        "observed_at": "2026-08-09T11:55:00+09:00", "pop_observed_at": "2026-08-09T11:54:00+09:00",
    }
    assessment = period.load_assessment()
    ordered = period.score(frame, weights).sort_values("rank")
    race = exclusion.Race("reference", frame, evidence, {"top": [1, 2, 3], "payouts": PAYOUTS},
                          {"race_id": "202608090101", "purchase_decision": period.JUDGE_BUY},
                          ordered, True, False)

    def replay(name):
        rows = exclusion.evaluate([([race], frame)], variants[name], assessment)["reference"]
        return rows[0], period.cohort_performance(rows)

    base, expected = replay("baseline")
    zero, unchanged = replay("individual:days_off")
    assert zero == base
    assert unchanged == expected
    assert expected["own_filtered_investment_yen"] == 1000
    assert expected["own_filtered_payout_yen"] == 3000
    removed, actual = replay("individual:avg_finish")
    assert removed["top5"] == [8, 7, 6, 5, 4]
    assert removed["purchase_changed"]
    assert actual["own_filtered_purchase_races"] == 0
    assert actual["all_max_drawdown_yen"] == 1000
    assert replay("top_10") == (base, expected)


def test_top_n_uses_absolute_order_and_preserves_each_group():
    groups = exclusion.feature_groups(period.FEAT_COLS)
    assert {feature for members in groups.values() for feature in members} == set(period.FEAT_COLS)
    assert groups["dl"] == [name for name in period.FEAT_COLS if name.startswith("dl_")]
    columns = period.FEAT_COLS
    weights = {
        "__default__": {name: index for index, name in enumerate(columns)},
        ("東京", "芝"): {name: -(len(columns) - index) for index, name in enumerate(columns)},
    }
    for name, kind, _, vectors in exclusion.weight_variants(weights, groups):
        if kind == "top_n":
            count = int(name.split("_")[1])
            assert vectors["__default__"] == {
                key: weights["__default__"][key] if key in columns[-count:] else 0 for key in columns
            }
            assert vectors["東京", "芝"] == {
                key: weights["東京", "芝"][key] if key in columns[:count] else 0 for key in columns
            }


def test_completed_run_replays_both_cohorts_without_excel(audit, tmp_path, monkeypatch):
    path, days = audit
    selected = [days[0], days[2], days[4]]
    save_json(path, {"schema_version": 1, "days": selected})
    weights, metadata = baselines_from({}, PROJECT_ROOT)["github"]
    assessment = period.load_assessment()
    identity = {
        "code_sha": "synthetic", "inventory_sha256": sha256_file(path), "weights": metadata,
        "purchase_policy": assessment.policy_version(assessment.load_policy()),
    }
    run = tmp_path / "run"
    run.mkdir()
    period.run_days(inventory(path), AuditInputs(path.parent), run, identity, weights, assessment)
    report = aggregate(run, path, run)
    assert report["included_races"] == 1

    for source in tmp_path.glob("*.xlsx"):
        source.unlink()

    def unexpected(*args, **kwargs):
        pytest.fail("Excel 原本を読み込みました")

    monkeypatch.setattr(pd, "ExcelFile", unexpected)
    output = tmp_path / "output"
    payload = exclusion.run_exclusion(run, path, output)
    assert payload["baseline_verified"]
    baseline = {row["cohort"]: row for row in payload["comparison"] if row["variant"] == "baseline"}
    assert baseline[COHORT]["races"] == baseline["reference"]["races"] == 1
    assert "field_size_adjusted_finish" not in payload["feature_stats"][COHORT]
    assert len(payload["comparison"]) == 2 * (1 + 101 + len(payload["feature_groups"]) + 3)
    dl = next(row for row in payload["comparison"] if row["variant"] == "group:dl" and row["cohort"] == COHORT)
    assert dl["unevaluable"]
    assert dl["feature_stats"]["dl_rank_score"] == {"valid_values": 0, "missing_rate": 1.0, "unevaluable": True}
    assert payload == read_json(output / "feature_exclusion.json")
    assert (output / "feature_exclusion.csv").exists()

    saved = run / "comparison.json"
    comparison = read_json(saved)
    exclusion.saved_comparison(comparison, "reference")["own_filtered_profit_yen"] += 1
    save_json(saved, comparison)
    manifest_file = run / "manifest.json"
    manifest = read_json(manifest_file)
    manifest["output_sha256"]["comparison.json"] = sha256_file(saved)
    save_json(manifest_file, manifest)
    report["source_manifest_sha256"] = sha256_file(manifest_file)
    save_json(run / "provisional_comparison.json", report)
    failed = tmp_path / "failed"
    with pytest.raises(ValueError, match="ベースライン不一致.*own_filtered_profit_yen"):
        exclusion.run_exclusion(run, path, failed)
    assert not failed.exists()


def test_saved_20260809_nas_acceptance_run(tmp_path):
    run = os.environ.get("PERIOD_ACCEPTANCE_20260809_RUN")
    inventory_path = os.environ.get("PERIOD_ACCEPTANCE_20260809_INVENTORY")
    if not run and not inventory_path:
        pytest.skip("NAS受入試験の保存済みランと開催日目録を環境変数で指定")
    assert run and inventory_path, "両方のパスを指定してください"
    report = exclusion.run_exclusion(Path(run), Path(inventory_path), tmp_path)
    assert report["baseline_verified"]
