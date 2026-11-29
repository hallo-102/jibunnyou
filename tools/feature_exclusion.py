"""保存済み M00・M04 特徴量による固定重みの個別・グループ除外検証。"""

import argparse
from collections import Counter
from contextlib import closing
from dataclasses import dataclass
import os
from pathlib import Path, PureWindowsPath
import sqlite3
from tempfile import TemporaryDirectory

import numpy as np
import pandas as pd

from model_registry import normalized_weights_sha256, sha256_file
from tokutyouryou_keisann.baseline import load_effective_weights_file
from tools.ab_comparison_metrics import JUDGE_BUY, common_purchase, money, race_metrics
from tools.aggregate_provisional import (
    COHORT, bundle_reader, by_race, checked, checked_result, provisional_candidates, ranked_race,
)
from tools.compare_ab_models import read_json, save_csv, save_json
from tools.compare_period_models import (
    BOX_SIZE, FEAT_COLS, PROJECT_ROOT, UNIT_YEN, change_totals, changes, cohort_performance, decisions_for,
    load_assessment, pipeline, read_frame, result_cohort, score,
)
from tools.period_comparison_features import METHODS
from tools.period_comparison_inputs import PERIODS, digest, inventory

TARGET_METHODS = ("M00", "M04")
STAGES = ("all", *PERIODS)
COHORTS = (COHORT, "reference")
TOP_COUNTS = (10, 20, 30)
MIN_VALID_VALUES = 5
SCORE_BATCH_RACES = 32
# 名前の先頭が一致する最初のファミリー。残りは過去成績・能力の基本指標。
GROUP_PREFIXES = {
    "dl": ("dl_",),
    "race_level": ("master_", "past_racelevel_"),
    "rating": ("rating_",),
    "time_analysis": ("ta_",),
    "recent_form": ("recent3_", "recent_finish_", "recent_pop_", "recent_time_idx_trend"),
    "running_style": (
        "leg_type_", "style_", "running_style_", "course_style_", "bad_track_style_",
        "pace_adjusted_", "local_small_", "long_straight_", "lap_", "early_position_",
        "final_corner_", "position_gain_", "front_", "middle_run_", "late_run_", "escape_",
        "stalker_", "closer_", "known_style_", "inferred_pace_", "pace_reliability",
    ),
    "track_condition": ("good_track_", "bad_track_", "track_condition_", "current_track_"),
    "distance": ("dist_diff", "distance_", "recent_distance_"),
    "condition_match": ("cond_", "condition_match_", "last3f_", "time_idx_context_"),
    "rebound": (
        "delay_", "recent_delay_", "trouble_", "recent_trouble_", "recent_time_idx_maintained",
        "recent_margin_", "condition_change_", "rebound_",
    ),
}


@dataclass
class Race:
    cohort: str
    features: pd.DataFrame
    evidence: dict
    result: dict
    saved: dict
    ranking: pd.DataFrame
    other_methods_buy: bool
    without_cache: pd.DataFrame
    diagnostic_reference: tuple[pd.DataFrame, pd.DataFrame, str] | None = None


def weighted_features(weights):
    names = set().union(*weights.values())
    return [name for name in FEAT_COLS if name in names]


def feature_groups(features):
    groups = {name: [] for name in (*GROUP_PREFIXES, "historical_performance")}
    for feature in features:
        name = next((name for name, prefixes in GROUP_PREFIXES.items() if feature.startswith(prefixes)),
                    "historical_performance")
        groups[name].append(feature)
    return {name: members for name, members in groups.items() if members}


def fixed_weights(metadata, override):
    recorded = Path(metadata["weight_file"])
    filename = PureWindowsPath(metadata["weight_file"]).name
    paths = [override] if override is not None else [recorded, PROJECT_ROOT / "yosou_py" / filename]
    path = next((p for p in paths if p.is_file() and sha256_file(p) == metadata["weight_sha256"]), None)
    if path is None:
        raise ValueError("run.json に記録された重みファイルの SHA に一致しません（--weights で指定できます）")
    weights = load_effective_weights_file(path)
    if normalized_weights_sha256(weights) != metadata["effective_weight_sha256"]:
        raise ValueError("run.json と実効重みの SHA が一致しません")
    return weights


def weight_variants(weights, groups):
    columns = weighted_features(weights)
    yield "baseline", "baseline", [], weights
    for kind, selections in (("individual", ((name, [name]) for name in columns)),
                             ("group", groups.items())):
        for name, features in selections:
            yield f"{kind}:{name}", kind, features, {
                group: {**vector, **dict.fromkeys(features, 0.0)} for group, vector in weights.items()
            }
    for count in TOP_COUNTS:
        vectors = {}
        omitted = set()
        for group, vector in weights.items():
            keep = sorted(columns, key=lambda name: -abs(vector.get(name, 0)))[:count]
            vectors[group] = {name: vector.get(name, 0.0) if name in keep else 0.0 for name in columns}
            omitted.update(set(columns) - set(keep))
        yield f"top_{count}", "top_n", [name for name in columns if name in omitted], vectors


def saved_provisional(path, manifest_path, manifest, days):
    if not path.exists():
        return None, set()
    report = read_json(path)
    allowed_date = next(iter(days)).isoformat() if len(days) == 1 else None
    if (report["cohort"] != COHORT or report["source_code_sha"] != manifest["code_sha"]
            or report["date_filter"] not in {None, allowed_date}
            or report.get("source_manifest_sha256", sha256_file(manifest_path)) != sha256_file(manifest_path)):
        raise ValueError("暫定参考集計の出典または開催日が保存済みランと一致しません")
    excluded = {(row["date"], row["race_id"]) for row in report["exclusions"]}
    if len(excluded) != report["excluded_races"]:
        raise ValueError("暫定参考集計の除外件数が一致しません")
    return report, excluded


def day_races(run, day, stage, item, artifact, report, excluded, method):
    stamp = day.isoformat()
    if artifact["input_sha256"] != digest(item):
        raise ValueError(f"保存済み開催日と目録が一致しません: {stamp}")
    feature = bundle_reader(run / "features" / stamp, artifact["features_manifest_sha256"])
    scores = bundle_reader(run / "scores" / stamp, artifact["scores_manifest_sha256"])
    records = read_json(feature("evidence.json"))
    rows = read_json(scores("races.json"))
    candidates = provisional_candidates(records, rows)
    if candidates and report is None:
        raise ValueError("暫定参考候補があります。保存済み provisional_comparison.json を指定してください")
    if not {rid for date, rid in excluded if date == stamp} <= candidates.keys():
        raise ValueError(f"暫定参考の除外一覧が候補レースと一致しません: {stamp}")
    provisional = {rid for rid in candidates if (stamp, rid) not in excluded}
    saved = {(row["race_id"], row["method"]): row for row in rows}
    frames = by_race(read_frame(feature(f"{method}.json.gz")))
    rankings = by_race(read_frame(scores(f"{method}.json.gz")))
    without_cache = by_race(read_frame(feature("legacy_no_cache.json.gz"))) if method == "M00" else frames
    if method == "M04":
        reference_frames = by_race(read_frame(feature("M00.json.gz")))
        reference_rankings = by_race(read_frame(scores("M00.json.gz")))
    for rid, record in sorted(records.items(), key=lambda pair: (pair[1]["start_at"] or "", pair[0])):
        cohort = COHORT if rid in provisional else result_cohort(record)
        if cohort not in COHORTS:
            continue
        row = saved.get((rid, method))
        ranked = ranked_race(frames.get(rid), rankings.get(rid))
        if (row is None or ranked is None or row["date"] != stamp or row["stage"] != stage
                or row["cohort"] != (None if cohort == COHORT else cohort)):
            raise ValueError(f"保存済み {method} のレース・コホートが一致しません: {rid}")
        result = record["result"]
        if cohort == COHORT:
            raw = {"race_id": rid, "finish_top3": result["top"], "payouts": result["payouts"]}
            result, reason, _ = checked_result(raw, set(ranked["馬番"]), result)
            if reason:
                raise ValueError(f"保存済み暫定参考レースの結果を照合できません: {rid}: {reason}")
        other_methods_buy = common_purchase(
            saved[rid, other]["purchase_decision"] for other in METHODS if other != method
        )
        reference = None
        if method == "M04":
            ref_frame = reference_frames.get(rid)
            ref_ranked = ranked_race(ref_frame, reference_rankings.get(rid))
            if ref_ranked is None or set(ref_ranked["馬番"]) != set(ranked["馬番"]):
                raise ValueError(f"保存済み M00 と M04 の出走馬が一致しません: {rid}")
            reference = ref_frame, ref_ranked, saved[rid, "M00"]["purchase_decision"]
        uncached = without_cache.get(rid)
        if uncached is None or set(uncached["馬番"]) != set(ranked["馬番"]):
            raise ValueError(f"保存済みキャッシュ診断の出走馬が一致しません: {rid}")
        yield Race(cohort, frames[rid], record, result, row, ranked, other_methods_buy, uncached, reference)


def evaluate(batches, weights, assessment, *, method="M00", baseline=False):
    rows = {cohort: [] for cohort in COHORTS}
    for races, features in batches:
        rankings = by_race(score(features, weights))
        for race in races:
            saved = race.saved
            rid = saved["race_id"]
            ranked = rankings[rid].sort_values("rank")
            decision = decisions_for(rid, race.evidence, {method: ranked}, assessment)[method]
            purchase_changed = decision != saved["purchase_decision"]
            ranks_changed = ranked["馬番"].tolist() != race.ranking["馬番"].tolist()
            if baseline and (purchase_changed or ranks_changed or not np.allclose(
                ranked["score_raw"], race.ranking["score_raw"], rtol=0, atol=1e-9,
            )):
                raise ValueError(f"ベースライン不一致: {rid}: スコア・順位または購入判定")
            metrics = race_metrics(ranked, race.result, UNIT_YEN, BOX_SIZE)
            if metrics["ticket_payout"] is None:
                metrics["ticket_investment"] = None
            diagnostics = {}
            if baseline:
                ref_frame, ref_ranking, ref_decision = race.diagnostic_reference or (
                    race.features, race.ranking, saved["purchase_decision"],
                )
                diagnostics = changes(race.features, ref_frame, ranked, ref_ranking, decision, ref_decision)
            rows[race.cohort].append({
                "race_id": rid, "date": saved["date"], "stage": saved["stage"],
                **metrics, **diagnostics, "purchase_decision": decision,
                "horses": len(ranked), "rank_order_changed": ranks_changed,
                "purchase_changed": purchase_changed,
                # 保存済みの全方式共通購入集合では対象方式の判定だけを差し替える。
                "common_purchase": race.other_methods_buy and decision == JUDGE_BUY,
            })
    return rows


def coverage_by_feature(races, columns):
    """欠損率には欠損セルと確認できた補完セルを含める。有限の出所不明値は別に数える。"""
    totals = Counter()
    finite_counts = {cohort: Counter() for cohort in COHORTS}
    measured = {cohort: Counter() for cohort in COHORTS}
    imputed = {cohort: Counter() for cohort in COHORTS}
    for race in races:
        cohort = race.cohort
        totals[cohort] += len(race.features)
        values = race.features.set_index("馬番").reindex(columns=columns).apply(pd.to_numeric, errors="coerce")
        uncached = race.without_cache.set_index("馬番").reindex_like(values).apply(pd.to_numeric, errors="coerce")
        finite = np.isfinite(values)
        finite_counts[cohort].update(finite.sum().astype(int).to_dict())
        # 同一方式のキャッシュなしフレームで欠損していた値は horses 補完と判別できる。
        imputed[cohort].update((finite & uncached.isna()).sum().astype(int).to_dict())
        # avg_finish は履歴着順の平均で、履歴なしの場合は欠損する。
        if "avg_finish" in columns:
            measured[cohort]["avg_finish"] += int((finite["avg_finish"] & np.isfinite(uncached["avg_finish"])).sum())
    stats = {cohort: {} for cohort in COHORTS}
    for cohort in COHORTS:
        total = totals[cohort]
        for name in columns:
            actual = measured[cohort][name]
            fallback = imputed[cohort][name]
            finite = finite_counts[cohort][name]
            unknown = finite - actual - fallback
            valid = actual + unknown
            stats[cohort][name] = {
                "valid_values": valid,
                "missing_rate": 1 - valid / total if total else None,
                "unevaluable": valid < MIN_VALID_VALUES,
                "measured_valid_values": actual,
                "imputed_values": fallback,
                "unknown_source_values": unknown,
                "missing_values": total - finite,
            }
    return stats


def saved_comparison(rows, cohort, method="M00", stage="all"):
    matches = [row for row in rows if row["method"] == method and row["stage"] == stage and row["cohort"] == cohort]
    if len(matches) != 1:
        raise ValueError(f"保存済み {method} 集計が一意に見つかりません: {cohort}/{stage}")
    return matches[0]


def verify_summary(actual, expected, cohort):
    mismatches = [key for key, value in actual.items() if key not in expected or expected[key] != value]
    if mismatches:
        raise ValueError(f"ベースライン不一致: {cohort}: {', '.join(mismatches)}")


def fixed_purchase_metrics(rows, baseline_purchases):
    eligible = [row for row in rows if (row["date"], row["race_id"]) in baseline_purchases]
    return {f"baseline_filtered_{key}": value for key, value in money(eligible).items()}


def changed_races(rows, baseline, method, variant, cohort):
    for row in rows:
        base = baseline[row["date"], row["race_id"]]
        changed = [key for key in (
            "win_hit", "place_hit", "winner_in_top5", "top5_complete",
            "win_payout", "place_payout", "ticket_payout",
            "purchase_decision",
        ) if row[key] != base[key]]
        if changed:
            detail = {key: row[key] for key in ("date", "race_id", "stage")}
            for key in ("win_payout", "place_payout", "ticket_payout"):
                detail[f"delta_{key}_yen"] = (
                    row[key] - base[key] if row[key] is not None and base[key] is not None else None
                )
            yield {**detail, "method": method, "variant": variant, "cohort": cohort, "changes": changed}


def run_exclusion(run, inventory_path, output, *, provisional_path=None, weight_path=None, method="M00"):
    if method not in TARGET_METHODS:
        raise ValueError(f"対象方式は M00 または M04 を指定してください: {method}")
    manifest_path = run / "manifest.json"
    manifest = read_json(manifest_path)

    def saved_output(name):
        return read_json(checked(run / name, manifest["output_sha256"][name]))

    descriptor = saved_output("run.json")
    for key in ("code_sha", "inventory_sha256", "weights", "purchase_policy"):
        if descriptor[key] != manifest[key]:
            raise ValueError(f"run.json と完了マニフェストが一致しません: {key}")
    checked(inventory_path, manifest["inventory_sha256"])
    days = inventory(inventory_path)
    artifacts = {entry["date"]: entry for entry in manifest["artifacts"]}
    stages = {entry["date"]: entry["stage"] for entry in saved_output("coverage.json")["days"]}
    if set(artifacts) != set(stages) or stages != {day.isoformat(): stage for day, (stage, _) in days.items()}:
        raise ValueError("目録、カバレッジ、完了マニフェストの開催日・期間区分が一致しません")
    if provisional_path is not None and not provisional_path.is_file():
        raise FileNotFoundError(provisional_path)
    report, excluded = saved_provisional(
        provisional_path or run / "provisional_comparison.json", manifest_path, manifest, days,
    )
    if {stamp for stamp, _ in excluded} - stages.keys():
        raise ValueError("暫定参考の除外一覧に対象外の開催日があります")
    weights = fixed_weights(descriptor["weights"], weight_path)
    assessment = load_assessment()
    if (pipeline.SCORING_MODEL_VERSION != "legacy"
            or assessment.policy_version(assessment.load_policy()) != descriptor["purchase_policy"]):
        raise ValueError("保存済みランとスコア方式または購入ポリシーが一致しません")
    races = [
        race for day, (stage, item) in days.items()
        for race in day_races(run, day, stage, item, artifacts[day.isoformat()], report, excluded, method)
    ]
    if report is not None and sum(race.cohort == COHORT for race in races) != report["included_races"]:
        raise ValueError("暫定参考の対象レース数が保存済み集計と一致しません")

    batches = [
        (batch, pd.concat([race.features for race in batch], ignore_index=True))
        for offset in range(0, len(races), SCORE_BATCH_RACES)
        for batch in [races[offset:offset + SCORE_BATCH_RACES]]
    ]
    reference = saved_output("comparison.json")
    empty = {**cohort_performance([]), **change_totals([])}
    expected = {
        (cohort, stage): (
            saved_comparison(reference, cohort, method, stage) if cohort == "reference"
            else saved_comparison(report["comparison"], cohort, method, stage) if report is not None
            else empty
        )
        for cohort in COHORTS for stage in STAGES
    }
    columns = weighted_features(weights)
    stats = {
        stage: coverage_by_feature(
            (race for race in races if stage == "all" or race.saved["stage"] == stage), columns,
        )
        for stage in STAGES
    }
    groups = feature_groups(columns)
    results = {stage: [] for stage in STAGES}
    details = []
    baseline_metrics = {}
    baseline_rows = {}
    baseline_purchases = {}
    for name, kind, affected, variant_weights in weight_variants(weights, groups):
        is_baseline = kind == "baseline"
        replay = evaluate(batches, variant_weights, assessment, method=method, baseline=is_baseline)
        for cohort, rows in replay.items():
            if is_baseline:
                baseline_rows[cohort] = {(row["date"], row["race_id"]): row for row in rows}
                baseline_purchases[cohort] = {
                    (row["date"], row["race_id"]) for row in rows
                    if row["purchase_decision"] == JUDGE_BUY and row["ticket_investment"] is not None
                }
            else:
                details.extend(changed_races(rows, baseline_rows[cohort], method, name, cohort))
            for stage in STAGES:
                subset = [row for row in rows if stage == "all" or row["stage"] == stage]
                key = cohort, stage
                metrics = cohort_performance(subset)
                if is_baseline:
                    verify_summary({**metrics, **change_totals(subset)}, expected[key], f"{cohort}/{stage}")
                metrics.update(fixed_purchase_metrics(subset, baseline_purchases[cohort]))
                if is_baseline:
                    baseline_metrics[key] = metrics
                deltas = {}
                for metric, value in metrics.items():
                    base = baseline_metrics[key][metric]
                    if value is None or isinstance(value, (int, float)):
                        deltas[f"delta_{metric}"] = value - base if value is not None and base is not None else None
                feature_stats = {feature: stats[stage][cohort][feature] for feature in affected}
                unavailable = [feature for feature, values in feature_stats.items() if values["unevaluable"]]
                results[stage].append({
                    "method": method, "stage": stage, "variant": name, "kind": kind, "cohort": cohort,
                    "affected_features": affected,
                    "unevaluable": not subset or bool(affected) and len(unavailable) == len(affected),
                    "unevaluable_features": unavailable, "feature_stats": feature_stats,
                    "rank_order_changed_races": sum(row["rank_order_changed"] for row in subset),
                    "purchase_decision_changed_races": sum(row["purchase_changed"] for row in subset),
                    **metrics, **deltas,
                })
    period_results = [row for stage in PERIODS for row in results[stage]]
    payload = {
        "source_code_sha": descriptor["code_sha"], "source_manifest_sha256": sha256_file(manifest_path),
        "effective_weight_sha256": descriptor["weights"]["effective_weight_sha256"],
        "baseline_verified": True, "min_valid_values": MIN_VALID_VALUES,
        "method": method, "feature_groups": groups, "feature_stats": stats["all"],
        "period_feature_stats": {stage: stats[stage] for stage in PERIODS},
        "comparison": results["all"], "period_comparison": period_results,
    }
    output.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(output / ".feature-exclusion-lock.sqlite", timeout=0)) as lock:
        lock.execute("BEGIN IMMEDIATE")
        with TemporaryDirectory(dir=output, prefix=".feature-exclusion-") as temporary:
            csv_path = Path(temporary) / "feature_exclusion.csv"
            json_path = Path(temporary) / "feature_exclusion.json"
            details_path = Path(temporary) / "feature_exclusion_changed_races.json"
            period_path = Path(temporary) / "feature_exclusion_periods.csv"
            save_csv(csv_path, results["all"])
            save_csv(period_path, period_results)
            save_json(details_path, details)
            save_json(json_path, payload)
            for path in (csv_path, period_path, details_path, json_path):
                os.replace(path, output / path.name)
    return payload


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", required=True, type=Path, help="完了済み期間比較ランの出力先")
    parser.add_argument("--inventory", required=True, type=Path, help="当該ランの開催日目録")
    parser.add_argument("--output", type=Path, help="除外検証の出力先（既定値は --run）")
    parser.add_argument("--provisional", type=Path, help="保存済み provisional_comparison.json")
    parser.add_argument("--weights", type=Path, help="run.json と同じ SHA の固定重みファイル")
    parser.add_argument("--method", choices=TARGET_METHODS, default="M00", help="除外検証の対象方式")
    args = parser.parse_args()
    run_exclusion(args.run, args.inventory, args.output or args.run,
                  provisional_path=args.provisional, weight_path=args.weights, method=args.method)
    print(f"{args.method} ベースライン一致: provisional_reference, reference")


if __name__ == "__main__":
    main()
