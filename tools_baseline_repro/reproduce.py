"""Compare the production legacy score against an exported 今走レース情報 CSV."""

import argparse
import importlib
import json
from pathlib import Path

import numpy as np
import pandas as pd

from model_registry import sha256_file, validate_effective_weights
from tokutyouryou_keisann.baseline import load_effective_weights_file


# Compare available saved stages in calculation order.
STAGES = (
    "total_raw", "dl_rank_score", "dl_bonus", "favorite_risk", "rest_dist_risk",
    "penalty_popular_underperformer", "penalty_good_loser", "penalty_ta_n",
    "penalty_close_loss", "penalty_rest_distance", "extra_penalty",
    "best_weight_total", "legacy_total", "score_raw", "five_block_raw_score", "five_block_score_raw",
    "five_block_rank", "five_block_score", "rank", "score",
    "best_weight_rank", "best_weight_score", "legacy_rank", "legacy_score",
)


def reproduce(saved, pipeline, weights, popularity_column):
    feature_columns = [name for name in pipeline.FEAT_COLS if name != "dl_rank_score"]
    required = ["rid_str", "馬番", "場所", "芝・ダ", "頭数", "馬場", "score", "rank", *feature_columns]
    if popularity_column:
        required.append(popularity_column)
    missing = sorted(set(required) - set(saved))
    if missing or saved.empty:
        raise ValueError(f"CSVが空、または必須列が不足しています: {missing}")

    saved["rid_str"] = pipeline._normalize_rid_series(saved["rid_str"])
    saved["馬番"] = pipeline._normalize_umaban_series(saved["馬番"])
    if saved["rid_str"].eq("").any() or saved["馬番"].isna().any():
        raise ValueError("レースIDまたは馬番に欠損があります")
    groups = saved.groupby("rid_str")
    place = groups["場所"].first().to_dict()
    surface = groups["芝・ダ"].first().to_dict()
    field_size = groups["頭数"].first().map(pipeline._to_int).to_dict()
    popularity = {}
    if popularity_column:
        for race, horse, value in zip(saved["rid_str"], saved["馬番"], saved[popularity_column]):
            number, position = pipeline._to_int(horse), pipeline._to_int(value)
            if number is not None and position is not None:
                popularity[(race, number)] = position
    risk = pipeline.build_calc_favorite_risk(
        field_size_map=field_size, pop_map=popularity, baba_map=groups["馬場"].first().to_dict()
    )

    # Production passes only the feature frame to the risk function. In particular,
    # 備考 and the workbook's result popularity are absent from that frame.
    features = saved[["rid_str", "馬番", *feature_columns]].copy()
    dl_rank = pd.to_numeric(saved.get("dl_rank", pd.Series(np.nan, index=saved.index)), errors="coerce")
    size = pd.to_numeric(saved["頭数"], errors="coerce")
    valid = size.gt(1) & dl_rank.ge(1) & dl_rank.le(size)
    features["dl_rank_score"] = ((size - dl_rank) / (size - 1).where(valid)).fillna(0.5)

    prob = pd.to_numeric(saved.get("dl_prob", pd.Series(np.nan, index=saved.index)), errors="coerce")
    prob_groups = prob.groupby(saved["rid_str"])
    minimum, maximum = prob_groups.transform("min"), prob_groups.transform("max")
    span = maximum - minimum
    prob_score = ((prob - minimum) / span.where(span.ne(0))).fillna(0.5)
    features["dl_score"] = prob_score * pipeline.DL_PROB_BLEND + features["dl_rank_score"] * pipeline.DL_RANK_BLEND
    return pipeline.compute_scores_with_pipeline_logic(features, place, surface, risk, weights_map=weights)


def compare(saved, reproduced):
    report = saved[["rid_str", "馬番"]].copy()
    report["first_mismatch"] = ""
    counts = {}
    for stage in STAGES:
        actual = reproduced[stage]
        report[f"reproduced_{stage}"] = actual
        if stage not in saved:
            continue
        expected = pd.to_numeric(saved[stage], errors="coerce")
        available = saved[stage].notna() | (stage in {"score", "rank"})
        if stage in {"score", "five_block_score", "best_weight_score", "legacy_score"}:
            match = actual.eq(expected.round(2))
        elif stage.endswith("rank"):
            match = actual.eq(expected)
        else:
            match = pd.Series(np.isclose(actual, expected, atol=1e-9, rtol=0), index=saved.index)
        mismatch = available & ~match
        report[f"saved_{stage}"] = expected
        report[f"match_{stage}"] = match.where(available)
        report.loc[mismatch & report["first_mismatch"].eq(""), "first_mismatch"] = stage
        counts[stage] = {"compared": int(available.sum()), "mismatches": int(mismatch.sum())}
    return report, counts


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("csv", type=Path, help="UTF-8 CSV exported from 今走レース情報")
    parser.add_argument("--weights", type=Path, help="production weight file from Drive")
    parser.add_argument("--output", type=Path, required=True, help="new directory for results")
    parser.add_argument("--scoring-popularity-column", help="optional column known at scoring time")
    args = parser.parse_args()

    pipeline = importlib.import_module("1_keibayosou_pipeline")
    spec = pipeline.PRODUCTION_MODEL_SPEC
    github_sha = sha256_file(spec.resolved_weight_path)
    source = args.weights or spec.resolved_weight_path
    source_sha = sha256_file(source)
    # The existing loader imports a Python module. Verify bytes before loading it.
    if source_sha != spec.file_sha256:
        parser.error(f"重みファイルのSHA-256が本番設定と一致しません: {source_sha}")
    weights = load_effective_weights_file(source)
    metadata = validate_effective_weights(spec, weights, scoring_model_version=pipeline.SCORING_MODEL_VERSION)
    saved = pd.read_csv(args.csv, encoding="utf-8-sig", dtype={"rid_str": str})
    if "rank" not in saved and "予想順位" in saved:
        saved = saved.rename(columns={"予想順位": "rank"})
    reproduced = reproduce(saved, pipeline, weights, args.scoring_popularity_column)
    report, stages = compare(saved, reproduced)
    races = int(saved["rid_str"].nunique())
    summary = {
        "races": races,
        "horses": len(saved),
        "weights": {**metadata, "input_file_sha256": source_sha, "github_file_sha256": github_sha},
        "stages": stages,
        "first_mismatches": report.loc[report["first_mismatch"].ne(""), "first_mismatch"].value_counts().to_dict(),
        "acceptance": len(saved) == 253 and races == 18
        and all(stages[stage]["mismatches"] == 0 for stage in ("score", "rank")),
    }
    args.output.mkdir(parents=True, exist_ok=False)
    report.to_csv(args.output / "horses.csv", index=False, encoding="utf-8-sig")
    result = json.dumps(summary, ensure_ascii=False, indent=2)
    (args.output / "summary.json").write_text(result + "\n", encoding="utf-8")
    print(result)
    return 0 if summary["acceptance"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
