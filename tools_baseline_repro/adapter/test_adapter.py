import importlib

import pandas as pd
import pytest

from tokutyouryou_keisann.baseline import load_effective_weights_file
from tools_baseline_repro.adapter import __main__ as adapter


@pytest.fixture
def production():
    pipeline = importlib.import_module("1_keibayosou_pipeline")
    weights = load_effective_weights_file(pipeline.PRODUCTION_MODEL_SPEC.resolved_weight_path)
    return pipeline, weights


def test_variants_reuse_production_scoring_and_keep_conditions_fixed(production, tmp_path, monkeypatch):
    exclusion = pytest.importorskip("tools.feature_exclusion")
    pipeline, weights = production
    columns = exclusion.weighted_features(weights)
    saved = pd.DataFrame({
        **dict.fromkeys(pipeline.FEAT_COLS, 0.0),
        "rid_str": ["202605050801"] * 7 + ["202608050806"] * 5,
        "馬番": [*range(1, 8), *range(1, 6)],
        "場所": ["東京"] * 7 + ["京都"] * 5,
        "芝・ダ": ["芝"] * 7 + ["ダ"] * 5,
        "頭数": [7] * 7 + [5] * 5,
        "馬場": ["重"] * 7 + ["良"] * 5,
        "人気": [*range(7, 0, -1), *range(5, 0, -1)],
        "単勝オッズ": list(range(2, 14)),
        "採点時人気": [*range(1, 8), *range(1, 6)],
        "dl_rank": [*range(1, 8), *range(1, 6)],
        "avg_finish": [*range(1, 8), *range(1, 6)],
        "days_off": list(range(20, 140, 10)),
        "score": 0.0,
        "rank": 0,
    })
    baseline = adapter.reproduce(saved, pipeline, weights, "採点時人気")
    for stage in ("score", "rank", "five_block_rank", "five_block_score"):
        saved[stage] = baseline[stage]
    saved = saved.rename(columns={"rank": "予想順位"})
    feature = next(iter(next(iter(pipeline.SCORING_FEATURE_BLOCKS.values()))))
    contributions = saved.loc[[0], adapter.KEYS].assign(特徴量=feature, 正規化後の値=2.0)

    original_score = pipeline.compute_scores_with_pipeline_logic
    calls = []

    def observe(features, place, surface, risk, *, weights_map):
        scored = original_score(features, place, surface, risk, weights_map=weights_map)
        calls.append(weights_map)
        fixed = [*features.columns, "dl_bonus", "favorite_risk", "extra_penalty",
                 "risk_score", "data_confidence", "five_block_rank"]
        pd.testing.assert_frame_equal(scored[fixed], baseline[fixed])
        return scored

    monkeypatch.setattr(pipeline, "compute_scores_with_pipeline_logic", observe)
    output = tmp_path / "report"
    result = adapter.run(saved, pipeline, weights, exclusion, output,
                         popularity_column="採点時人気", contributions=contributions)
    groups = result["feature_groups"]
    expected_names = {"M00", *(f"individual:{name}" for name in columns),
                      *(f"group:{group}" for group in groups), "top_10", "top_20", "top_30"}
    assert len(calls) == len(result["variants"]) == 116
    assert {entry["variant"] for entry in result["variants"]} == expected_names
    assert sorted(name for members in groups.values() for name in members) == sorted(columns)
    for variant, vectors in zip(result["variants"], calls, strict=True):
        assert vectors.keys() == weights.keys()
        for group, original in weights.items():
            excluded = set(variant["affected_features"])
            if variant["kind"] == "top_n":
                count = int(variant["variant"].removeprefix("top_"))
                keep = sorted(columns, key=lambda name: -abs(original[name]))[:count]
                excluded = set(columns) - set(keep)
            assert vectors[group] == {
                name: 0.0 if name in excluded else value for name, value in original.items()
            }

    assert result["baseline_matches"]
    assert not result["acceptance_20261129"]
    assert result["top_mismatch_races"] == {"top5": 0, "top6": 0}
    assert result["percentiles"] == {"compared": 1, "mismatches": 1, "horses_with_mismatches": 1}
    assert "予想順位" in saved
    horses = pd.read_csv(output / "horses.csv")
    assert len(horses) == 12 * 116
    overall = pd.read_csv(output / "overall.csv").set_index("variant")
    assert len(overall) == 116
    assert overall.loc["M00", ["score_changed", "rank_changed", "top5_changed", "top6_changed"]].eq(0).all()
    assert overall["score_changed"].max() > 0
    assert overall["rank_changed"].max() > 0
    assert pd.read_csv(output / "races.csv").shape[0] == 2 * 116


    rejected = saved.assign(score=saved["score"] + 1)
    for folder, frame, options, matched in (
        ("rejected", rejected, {}, False),
        ("diagnostic", saved, {"m00_only": True}, True),
        ("wrong_cohort_size", saved, {"accept_20261129": True}, True),
    ):
        destination = tmp_path / folder
        calls.clear()
        diagnostics = adapter.run(frame, pipeline, weights, exclusion, destination,
                                  popularity_column="採点時人気", **options)
        assert len(calls) == 1
        assert diagnostics["baseline_matches"] is matched
        assert not diagnostics["acceptance_20261129"]
        assert diagnostics["variants"] == []
        assert {path.name for path in destination.iterdir()} == {
            "m00_comparison.csv", "m00_percentiles.csv", "summary.json",
        }


def test_top_membership_tracks_swaps_and_ignores_order_within_top():
    baseline = pd.DataFrame({"rid_str": "race", "馬番": range(1, 8), "rank": range(1, 8)})
    horses = baseline.assign(rank=[2, 1, 3, 4, 6, 7, 5], score_delta=0.0)
    horses["rank_delta"] = horses["rank"] - baseline["rank"]
    [result] = adapter.summarize(horses, baseline).to_dict("records")
    assert (result["top5_added"], result["top5_removed"]) == ("7", "5")
    assert (result["top6_added"], result["top6_removed"]) == ("7", "6")
    assert result["top5_changed"] == result["top6_changed"] == 1
    assert result["rank_changed"] == 5
    assert result["rank_abs_delta_sum"] == 6


def test_dense_five_block_rank_uses_display_ties_and_keeps_final_rank():
    scored = pd.DataFrame({
        "rid_str": ["one", "one", "one", "two"],
        "five_block_score": [40.33, 40.33, 20.10, 10.00],
        "five_block_score_raw": [40.334, 40.331, 20.100, 10.000],
        "five_block_rank": [1, 2, 3, 1],
        "rank": [3, 1, 2, 1],
    })
    dense = adapter.apply_five_block_rank(scored, "dense")
    assert dense["five_block_rank"].tolist() == [1, 1, 2, 1]
    pd.testing.assert_series_equal(dense["rank"], scored["rank"])
    assert adapter.apply_five_block_rank(scored, "unique")["five_block_rank"].tolist() == [1, 2, 3, 1]
    assert scored["five_block_rank"].tolist() == [1, 2, 3, 1]


def test_dense_final_rank_retains_fixed_size_top_members():
    scored = pd.DataFrame({
        "rid_str": ["race"] * 7,
        "馬番": range(1, 8),
        "score": [90.0, 90.0, 80.0, 70.0, 60.0, 60.0, 50.0],
        "rank": range(1, 8),
        "five_block_rank": [2, 1, 3, 4, 5, 6, 7],
    })
    dense = adapter.apply_final_rank(scored, "dense")
    assert dense["rank"].tolist() == [1, 1, 2, 3, 4, 4, 5]
    pd.testing.assert_series_equal(dense["five_block_rank"], scored["five_block_rank"])
    for count in (5, 6):
        assert adapter.portfolio_changes(dense, scored, "rank", count) == {"race": (set(), set())}
    assert scored["rank"].tolist() == list(range(1, 8))


def test_experiment_comparison_uses_keyed_scores_and_top_membership(tmp_path):
    from tools_baseline_repro.adapter.generations import compare_experiments

    first = pd.DataFrame({
        "variant": ["M00"] * 7,
        "rid_str": ["race"] * 7,
        "馬番": range(1, 8),
        "score": [90, 90, 90, 90, 90, 90, 50],
        "rank": [1, 1, 1, 1, 1, 1, 2],
        "portfolio_rank": range(1, 8),
    })
    second = first.copy()
    second["portfolio_rank"] = [1, 2, 3, 4, 6, 5, 7]
    second.loc[6, ["score", "rank"]] = [40, 3]
    paths = [tmp_path / name for name in ("first", "second")]
    for path, frame in zip(paths, (first, second.iloc[::-1]), strict=True):
        path.mkdir()
        frame.to_csv(path / "horses.csv", index=False)
    assert compare_experiments(paths).loc["M00"].to_dict() == {
        "score_horses": 1, "rank_horses": 1, "top5_races": 1, "top6_races": 0,
    }
