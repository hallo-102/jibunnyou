"""保存済み M00 特徴量による固定重みの個別・グループ除外検証。"""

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
from tools.ab_comparison_metrics import JUDGE_BUY, common_purchase, race_metrics
from tools.aggregate_provisional import (
    COHORT, bundle_reader, by_race, checked, checked_result, provisional_candidates, ranked_race,
)
from tools.compare_ab_models import read_json, save_csv, save_json
from tools.compare_period_models import (
    BOX_SIZE, FEAT_COLS, PROJECT_ROOT, UNIT_YEN, change_totals, changes, cohort_performance, decisions_for,
    load_assessment, pipeline, read_frame, result_cohort, score,
)
from tools.period_comparison_features import METHODS
from tools.period_comparison_inputs import digest, inventory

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
    has_dl: bool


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


def day_races(run, day, stage, item, artifact, report, excluded):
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
    frames = by_race(read_frame(feature("M00.json.gz")))
    rankings = by_race(read_frame(scores("M00.json.gz")))
    for rid, record in sorted(records.items(), key=lambda pair: (pair[1]["start_at"] or "", pair[0])):
        cohort = COHORT if rid in provisional else result_cohort(record)
        if cohort not in COHORTS:
            continue
        row = saved.get((rid, "M00"))
        ranked = ranked_race(frames.get(rid), rankings.get(rid))
        if (row is None or ranked is None or row["date"] != stamp or row["stage"] != stage
                or row["cohort"] != (None if cohort == COHORT else cohort)):
            raise ValueError(f"保存済み M00 のレース・コホートが一致しません: {rid}")
        result = record["result"]
        if cohort == COHORT:
            raw = {"race_id": rid, "finish_top3": result["top"], "payouts": result["payouts"]}
            result, reason, _ = checked_result(raw, set(ranked["馬番"]), result)
            if reason:
                raise ValueError(f"保存済み暫定参考レースの結果を照合できません: {rid}: {reason}")
        other_methods_buy = common_purchase(
            saved[rid, method]["purchase_decision"] for method in METHODS if method != "M00"
        )
        yield Race(cohort, frames[rid], record, result, row, ranked, other_methods_buy,
                   bool(item["races"].get(rid, {}).get("input", {}).get("dl")))


def evaluate(batches, weights, assessment, *, baseline=False):
    rows = {cohort: [] for cohort in COHORTS}
    for races, features in batches:
        rankings = by_race(score(features, weights))
        for race in races:
            saved = race.saved
            rid = saved["race_id"]
            ranked = rankings[rid].sort_values("rank")
            decision = decisions_for(rid, race.evidence, {"M00": ranked}, assessment)["M00"]
            purchase_changed = decision != saved["purchase_decision"]
            ranks_changed = ranked["馬番"].tolist() != race.ranking["馬番"].tolist()
            if baseline and (purchase_changed or ranks_changed or not np.allclose(
                ranked["score_raw"], race.ranking["score_raw"], rtol=0, atol=1e-9,
            )):
                raise ValueError(f"ベースライン不一致: {rid}: スコア・順位または購入判定")
            metrics = race_metrics(ranked, race.result, UNIT_YEN, BOX_SIZE)
            if metrics["ticket_payout"] is None:
                metrics["ticket_investment"] = None
            diagnostics = changes(race.features, race.features, ranked, race.ranking,
                                  decision, saved["purchase_decision"]) if baseline else {}
            rows[race.cohort].append({
                "race_id": rid, **metrics, **diagnostics, "purchase_decision": decision,
                "horses": len(ranked), "rank_order_changed": ranks_changed,
                "purchase_changed": purchase_changed,
                # 保存済みの全方式共通購入集合では M00 の判定だけを差し替える。
                "common_purchase": race.other_methods_buy and decision == JUDGE_BUY,
            })
    return rows


def coverage_by_feature(races, columns):
    counts = {cohort: Counter() for cohort in COHORTS}
    totals = Counter()
    for race in races:
        totals[race.cohort] += len(race.features)
        values = race.features.reindex(columns=columns).apply(pd.to_numeric, errors="coerce")
        valid = np.isfinite(values)
        if not race.has_dl:
            valid.loc[:, [name for name in columns if name.startswith("dl_")]] = False
        counts[race.cohort].update(valid.sum().astype(int).to_dict())
    return {
        cohort: {
            name: {
                "valid_values": counts[cohort][name],
                "missing_rate": 1 - counts[cohort][name] / totals[cohort] if totals[cohort] else None,
                "unevaluable": counts[cohort][name] < MIN_VALID_VALUES,
            }
            for name in columns
        }
        for cohort in COHORTS
    }


def saved_comparison(rows, cohort):
    matches = [row for row in rows if row["method"] == "M00" and row["stage"] == "all" and row["cohort"] == cohort]
    if len(matches) != 1:
        raise ValueError(f"保存済み M00 集計が一意に見つかりません: {cohort}")
    return matches[0]


def verify_summary(actual, expected, cohort):
    mismatches = [key for key, value in actual.items() if key not in expected or expected[key] != value]
    if mismatches:
        raise ValueError(f"ベースライン不一致: {cohort}: {', '.join(mismatches)}")


def run_exclusion(run, inventory_path, output, *, provisional_path=None, weight_path=None):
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
        for race in day_races(run, day, stage, item, artifacts[day.isoformat()], report, excluded)
    ]
    if report is not None and sum(race.cohort == COHORT for race in races) != report["included_races"]:
        raise ValueError("暫定参考の対象レース数が保存済み集計と一致しません")

    batches = [
        (batch, pd.concat([race.features for race in batch], ignore_index=True))
        for offset in range(0, len(races), SCORE_BATCH_RACES)
        for batch in [races[offset:offset + SCORE_BATCH_RACES]]
    ]
    reference = saved_comparison(saved_output("comparison.json"), "reference")
    provisional = saved_comparison(report["comparison"], COHORT) if report is not None else {
        **cohort_performance([]), **change_totals([]),
    }
    expected = {COHORT: provisional, "reference": reference}
    columns = weighted_features(weights)
    stats = coverage_by_feature(races, columns)
    groups = feature_groups(columns)
    results = []
    baseline = {}
    for name, kind, affected, variant_weights in weight_variants(weights, groups):
        replay = evaluate(batches, variant_weights, assessment, baseline=kind == "baseline")
        for cohort, rows in replay.items():
            metrics = cohort_performance(rows)
            if kind == "baseline":
                verify_summary({**metrics, **change_totals(rows)}, expected[cohort], cohort)
                baseline[cohort] = metrics
            deltas = {}
            for key, value in metrics.items():
                base = baseline[cohort][key]
                if value is None or isinstance(value, (int, float)):
                    deltas[f"delta_{key}"] = value - base if value is not None and base is not None else None
            unavailable = [feature for feature in affected if stats[cohort][feature]["unevaluable"]]
            results.append({
                "variant": name, "kind": kind, "cohort": cohort, "affected_features": affected,
                "unevaluable": not rows or bool(affected) and len(unavailable) == len(affected),
                "unevaluable_features": unavailable,
                "feature_stats": {feature: stats[cohort][feature] for feature in affected},
                "rank_order_changed_races": sum(row["rank_order_changed"] for row in rows),
                "purchase_decision_changed_races": sum(row["purchase_changed"] for row in rows),
                **metrics, **deltas,
            })
    payload = {
        "source_code_sha": descriptor["code_sha"], "source_manifest_sha256": sha256_file(manifest_path),
        "effective_weight_sha256": descriptor["weights"]["effective_weight_sha256"],
        "baseline_verified": True, "min_valid_values": MIN_VALID_VALUES,
        "feature_groups": groups, "feature_stats": stats, "comparison": results,
    }
    output.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(output / ".feature-exclusion-lock.sqlite", timeout=0)) as lock:
        lock.execute("BEGIN IMMEDIATE")
        with TemporaryDirectory(dir=output, prefix=".feature-exclusion-") as temporary:
            csv_path = Path(temporary) / "feature_exclusion.csv"
            json_path = Path(temporary) / "feature_exclusion.json"
            save_csv(csv_path, results)
            save_json(json_path, payload)
            os.replace(csv_path, output / csv_path.name)
            os.replace(json_path, output / json_path.name)
    return payload


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", required=True, type=Path, help="完了済み期間比較ランの出力先")
    parser.add_argument("--inventory", required=True, type=Path, help="当該ランの開催日目録")
    parser.add_argument("--output", type=Path, help="除外検証の出力先（既定値は --run）")
    parser.add_argument("--provisional", type=Path, help="保存済み provisional_comparison.json")
    parser.add_argument("--weights", type=Path, help="run.json と同じ SHA の固定重みファイル")
    args = parser.parse_args()
    run_exclusion(args.run, args.inventory, args.output or args.run,
                  provisional_path=args.provisional, weight_path=args.weights)
    print("M00 ベースライン一致: provisional_reference, reference")


if __name__ == "__main__":
    main()
