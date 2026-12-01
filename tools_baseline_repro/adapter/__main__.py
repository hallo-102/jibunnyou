"""Replay Drive CSV scoring with the fixed-weight variants from PR #58."""

import argparse
import importlib
from itertools import chain
import json
from pathlib import Path

import numpy as np
import pandas as pd

from model_registry import normalized_weights_sha256, sha256_file, validate_effective_weights
from tokutyouryou_keisann.baseline import load_effective_weights_file
from tools_baseline_repro.adapter.ranking import apply_final_rank, apply_five_block_rank
from tools_baseline_repro.reproduce import compare, reproduce

KEYS = ["rid_str", "馬番"]
TOP_COUNTS = (5, 6)


def read_csv(path):
    return pd.read_csv(path, encoding="utf-8-sig", dtype={"rid_str": str})


def top_members(frame, rank_column, count):
    selected = frame[frame[rank_column].le(count)]
    return selected.groupby("rid_str")["馬番"].agg(set).to_dict()


def portfolio_changes(horses, baseline, rank_column, count):
    current = top_members(horses, "portfolio_rank" if "portfolio_rank" in horses else "rank", count)
    reference = top_members(baseline, rank_column, count)
    return {
        race: (current.get(race, set()) - reference.get(race, set()),
               reference.get(race, set()) - current.get(race, set()))
        for race in horses["rid_str"].unique()
    }


def summarize(horses, baseline):
    races = horses.groupby("rid_str", sort=False).agg(
        horses=("馬番", "size"),
        score_changed=("score_delta", lambda delta: delta.ne(0).sum()),
        score_delta_sum=("score_delta", "sum"),
        score_abs_delta_sum=("score_delta", lambda delta: delta.abs().sum()),
        rank_changed=("rank_delta", lambda delta: delta.ne(0).sum()),
        rank_abs_delta_sum=("rank_delta", lambda delta: delta.abs().sum()),
    )
    for count in TOP_COUNTS:
        changes = portfolio_changes(horses, baseline, "portfolio_rank" if "portfolio_rank" in baseline else "rank", count)
        races[f"top{count}_added"] = [" ".join(map(str, sorted(changes[race][0]))) for race in races.index]
        races[f"top{count}_removed"] = [" ".join(map(str, sorted(changes[race][1]))) for race in races.index]
        races[f"top{count}_entrants"] = [len(changes[race][0]) for race in races.index]
        races[f"top{count}_changed"] = [int(any(changes[race])) for race in races.index]
    return races.reset_index()


def percentile_report(saved, scored, contributions, pipeline):
    features = dict.fromkeys(feature for block in pipeline.SCORING_FEATURE_BLOCKS.values() for feature in block)
    rows = [
        saved[KEYS].assign(特徴量=feature, reproduced_percentile=scored[f"{feature}_pct"],
                           saved_percentile=pd.to_numeric(saved.get(f"{feature}_pct", np.nan), errors="coerce"))
        for feature in features
    ]
    report = pd.concat(rows, ignore_index=True)
    if contributions is not None:
        keys = [*KEYS, "特徴量"]
        required = {*keys, "正規化後の値"}
        if not required.issubset(contributions):
            raise ValueError(f"特徴量スコア寄与CSVの列不足: {sorted(required - set(contributions))}")
        reference = contributions[list(keys) + ["正規化後の値"]].copy()
        reference["rid_str"] = pipeline._normalize_rid_series(reference["rid_str"])
        reference["馬番"] = pipeline._normalize_umaban_series(reference["馬番"])
        report = report.merge(reference, how="outer", on=keys, validate="one_to_one", indicator=True)
        if report["_merge"].eq("right_only").any():
            raise ValueError("特徴量スコア寄与CSVに採点対象外のレース・馬・特徴量があります")
        values = pd.to_numeric(report.pop("正規化後の値"), errors="raise")
        report["saved_percentile"] = values.combine_first(report["saved_percentile"])
        report = report.drop(columns="_merge")
    checked = report["saved_percentile"].notna()
    match = np.isclose(report["reproduced_percentile"], report["saved_percentile"], atol=1e-9, rtol=0)
    report["match"] = pd.Series(match, dtype="boolean").where(checked)
    mismatch = checked & ~match
    return report, {
        "compared": int(checked.sum()),
        "mismatches": int(mismatch.sum()),
        "horses_with_mismatches": len(report.loc[mismatch, KEYS].drop_duplicates()),
    }


def run(saved, pipeline, weights, exclusion, output, *, popularity_column=None, contributions=None,
        metadata=None, m00_only=False, accept_20261129=False, five_block_rank_mode="unique", final_rank_mode="unique", saved_portfolios=None):
    if "rank" not in saved and "予想順位" in saved:
        saved = saved.rename(columns={"予想順位": "rank"})
    saved = saved.reset_index(drop=True)
    if "five_block_rank" not in saved:
        raise ValueError("CSVに保存済み five_block_rank が必要です")

    columns = exclusion.weighted_features(weights)
    if len(columns) != 101 or any(set(vector) != set(columns) for vector in weights.values()):
        raise ValueError("実効重みの全グループに採点対象の101特徴量が必要です")
    groups = exclusion.feature_groups(columns)
    variants = exclusion.weight_variants(weights, groups)
    _, _, _, baseline_weights = next(variants)
    def score(variant_weights):
        scored = reproduce(saved, pipeline, variant_weights, popularity_column)
        return apply_final_rank(apply_five_block_rank(scored, five_block_rank_mode), final_rank_mode)

    baseline = score(baseline_weights)
    report, stages = compare(saved, baseline)
    percentiles, percentile_counts = percentile_report(saved, baseline, contributions, pipeline)

    saved_rank = saved.assign(rank=pd.to_numeric(saved["rank"], errors="coerce"))
    top_mismatches = {}
    for count in TOP_COUNTS:
        if saved_portfolios is None:
            count_diff = sum(any(change) for change in portfolio_changes(
                baseline, saved_rank, "rank", count,
            ).values())
        else:
            rank_column = "portfolio_rank" if "portfolio_rank" in baseline else "rank"
            current = top_members(baseline, rank_column, count)
            reference = saved_portfolios[count]
            count_diff = sum(current.get(race, set()) != reference.get(race, set())
                             for race in set(current) | set(reference))
        top_mismatches[f"top{count}"] = count_diff
    races = saved["rid_str"].nunique()
    checked_stages = ("score", "rank", "five_block_rank")
    baseline_matches = not any(top_mismatches.values()) and all(
        stages[name]["compared"] == len(saved) and stages[name]["mismatches"] == 0
        for name in checked_stages
    )

    summary = {
        "races": races, "horses": len(saved), "weights": metadata, "feature_groups": groups,
        "variants": [], "stages": stages, "percentiles": percentile_counts,
        "top_mismatch_races": top_mismatches, "baseline_matches": baseline_matches,
        "acceptance_20261129": baseline_matches and races == 18 and len(saved) == 253,
    }
    output.mkdir(parents=True, exist_ok=False)
    report.to_csv(output / "m00_comparison.csv", index=False, encoding="utf-8-sig")
    percentiles.to_csv(output / "m00_percentiles.csv", index=False, encoding="utf-8-sig")

    def write_summary():
        (output / "summary.json").write_text(
            json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
        )

    accepted = summary["acceptance_20261129"] if accept_20261129 else baseline_matches
    if m00_only or not accepted:
        write_summary()
        return summary

    horse_tables, race_tables, variant_info = [], [], []
    for name, kind, affected, variant_weights in chain(
        [("M00", "baseline", [], baseline_weights)], variants
    ):
        scored = baseline if kind == "baseline" else score(variant_weights)
        horses = scored[[*KEYS, "score", "score_raw", "rank"]].copy()
        if "portfolio_rank" in scored:
            horses["portfolio_rank"] = scored["portfolio_rank"]
        horses["variant"] = name
        horses["score_delta"] = (horses["score"] - baseline["score"]).round(2)
        horses["rank_delta"] = horses["rank"] - baseline["rank"]
        race_tables.append(summarize(horses, baseline).assign(variant=name))
        horse_tables.append(horses)
        variant_info.append({
            "variant": name, "kind": kind, "affected_features": affected,
            "effective_weight_sha256": normalized_weights_sha256(variant_weights),
        })

    race_table = pd.concat(race_tables, ignore_index=True)
    numeric = race_table.select_dtypes(include="number").columns.tolist()
    totals = race_table.groupby("variant", sort=False)
    overall = totals[numeric].sum().assign(races=totals.size())
    overall["mean_absolute_score_delta"] = overall["score_abs_delta_sum"] / overall["horses"]
    overall["mean_absolute_rank_delta"] = overall["rank_abs_delta_sum"] / overall["horses"]
    for name, table in (
        ("horses", pd.concat(horse_tables, ignore_index=True)), ("races", race_table),
        ("overall", overall.reset_index()),
    ):
        table.to_csv(output / f"{name}.csv", index=False, encoding="utf-8-sig")
    summary["variants"] = variant_info
    write_summary()
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("csv", type=Path, help="今走レース情報のUTF-8 CSV")
    parser.add_argument("--weights", type=Path, help="Driveの本番重みファイル")
    parser.add_argument("--output", type=Path, required=True, help="新規出力ディレクトリ")
    parser.add_argument("--scoring-popularity-column", help="採点時に使用した人気列")
    parser.add_argument("--contributions", type=Path, help="特徴量スコア寄与のUTF-8 CSV")
    parser.add_argument("--accept-20261129", action="store_true", help="18レース・253頭も終了コードで検証")
    parser.add_argument("--m00-only", action="store_true", help="M00の照合診断のみを出力")
    args = parser.parse_args()

    try:
        from tools import feature_exclusion as exclusion
    except ImportError as error:
        parser.error(f"PR #58 固定チェックアウトを PYTHONPATH に指定してください: {error}")

    pipeline = importlib.import_module("1_keibayosou_pipeline")
    spec = pipeline.PRODUCTION_MODEL_SPEC
    source = args.weights or spec.resolved_weight_path
    source_sha = sha256_file(source)
    if source_sha != spec.file_sha256:
        parser.error(f"重みファイルのSHA-256が本番設定と一致しません: {source_sha}")
    weights = load_effective_weights_file(source)
    metadata = validate_effective_weights(spec, weights, scoring_model_version=pipeline.SCORING_MODEL_VERSION)
    summary = run(
        read_csv(args.csv), pipeline, weights, exclusion, args.output,
        popularity_column=args.scoring_popularity_column,
        m00_only=args.m00_only, accept_20261129=args.accept_20261129,
        contributions=read_csv(args.contributions) if args.contributions else None,
        metadata={**metadata, "model_name": spec.model_name, "scoring_model_version": pipeline.SCORING_MODEL_VERSION,
                  "input_file_sha256": source_sha, "input_csv_sha256": sha256_file(args.csv),
                  "scoring_popularity_column": args.scoring_popularity_column},
    )
    result = "acceptance_20261129" if args.accept_20261129 else "baseline_matches"
    print(json.dumps({name: summary[name] for name in ("races", "horses", result)}, ensure_ascii=False))
    return 0 if summary[result] else 1


if __name__ == "__main__":
    raise SystemExit(main())
