"""保存済み期間比較ランから暫定参考評価（provisional_reference）を集計する。"""

import argparse
from collections import Counter
from datetime import date
from functools import lru_cache
from hashlib import sha256
from io import BytesIO
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import BadZipFile

import pandas as pd

from model_registry import sha256_file
from tools.ab_comparison_inputs import BET_TYPES, result_values
from tools.ab_comparison_metrics import common_purchase, race_metrics
from tools.compare_ab_models import read_json, save_csv
from tools.compare_period_models import (
    BOX_SIZE, UNIT_YEN, atomic_json, change_totals, cohort_performance, read_frame, result_cohort,
)
from tools.period_comparison_features import METHODS
from tools.period_comparison_inputs import PERIODS, digest, excel_results, inventory
from tools.prepare_ab_comparison import result_rows

COHORT = "provisional_reference"


def checked(path, expected):
    if sha256_file(path) != expected:
        raise ValueError(f"保存済み成果物のSHAが一致しません: {path}")
    return path


def bundle_reader(folder, manifest_sha):
    files = read_json(checked(folder / "manifest.json", manifest_sha))["files_sha256"]

    def artifact(name):
        return checked(folder / name, files[name])

    return artifact


@lru_cache(maxsize=1)
def workbook_content(path, expected):
    content = path.read_bytes()
    if sha256(content).hexdigest() != expected:
        raise ValueError(f"結果ワークブックのSHAが一致しません: {path}")
    with pd.ExcelFile(BytesIO(content), engine="openpyxl") as book:
        return content, set(book.sheet_names)


def results_for_day(root, item, day, candidates):
    if "results_workbook" not in item:
        return {}, ("missing_results_workbook", None)
    path = (root / item["results_workbook"]).resolve()
    try:
        content, names = workbook_content(path, item["results_workbook_sha256"])
        sheets = names & {day.isoformat(), day.strftime("%Y%m%d"), day.strftime("%Y/%m/%d")}
        if not sheets:
            return {}, ("missing_results_date_sheet", None)
        if len(sheets) != 1:
            return {}, ("ambiguous_results_date_sheet", None)
        tables = excel_results(content, path, sheet_names=sorted(sheets))
    except FileNotFoundError:
        return {}, ("missing_results_workbook", None)
    except (ValueError, BadZipFile) as exc:
        return {}, ("invalid_results_workbook", str(exc))
    rows = result_rows(*tables, ({"race_id": rid} for rid in candidates))
    return {row["race_id"]: row for row in rows}, None


def by_race(frame):
    return dict(tuple(frame.groupby("rid_str", sort=False))) if not frame.empty else {}


def ranked_race(features, scores):
    if features is None or scores is None:
        return None
    horses = scores["馬番"]
    if (horses.empty or not horses.is_unique or not features["馬番"].is_unique
            or not horses.map(lambda n: int(n) == n and n > 0 if pd.notna(n) else False).all()
            or set(horses) != set(features["馬番"])
            or set(scores["rank"]) != set(range(1, len(scores) + 1))):
        return None
    fields = ["馬番", "人気", "distance_m", "place_name", "race_class"]
    return scores.merge(features[fields], on="馬番", validate="one_to_one").sort_values("rank")


def checked_result(result, roster, original):
    if not result.get("finish_top3"):
        return None, "missing_or_invalid_finish_top3", None
    if len(roster) < BOX_SIZE:
        return None, "insufficient_horses_for_box", None
    if missing := BET_TYPES.keys() - result["payouts"].keys():
        return None, "missing_or_invalid_payout", ",".join(sorted(missing))
    try:
        top, payouts = result_values(result, roster)
    except ValueError as exc:
        return None, "finish_or_payout_mismatch", str(exc)
    if top is None or top != original["top"] or payouts != original["payouts"]:
        return None, "workbook_result_differs_from_saved_evidence", None
    return {"top": top, "payouts": payouts}, None, None


def provisional_candidates(records, saved_rows):
    confirmed = {row["race_id"] for row in saved_rows if row["cohort"] in ("formal", "reference")}
    return {
        rid: record for rid, record in records.items()
        if record["input_grade"] in ("A", "B") and record["result"]["evidence"]["grade"] == "unverified"
        and result_cohort(record) is None and rid not in confirmed
    }


def collect_day(run, day, item, stage, artifact, root):
    stamp = day.isoformat()
    if artifact["input_sha256"] != digest(item):
        raise ValueError(f"保存済み開催日と目録が一致しません: {stamp}")
    feature = bundle_reader(run / "features" / stamp, artifact["features_manifest_sha256"])
    score = bundle_reader(run / "scores" / stamp, artifact["scores_manifest_sha256"])
    records = read_json(feature("evidence.json"))
    saved_rows = read_json(score("races.json"))
    candidates = provisional_candidates(records, saved_rows)
    if not candidates:
        return [], []

    raw, workbook_issue = results_for_day(root, item, day, candidates)
    if workbook_issue:
        reason, detail = workbook_issue
        return [], [{"date": stamp, "stage": stage, "race_id": rid, "reason": reason, "detail": detail}
                    for rid in candidates]

    tables = {method: (by_race(read_frame(feature(f"{method}.json.gz"))),
                       by_race(read_frame(score(f"{method}.json.gz")))) for method in METHODS}
    saved = {(row["race_id"], row["method"]): row for row in saved_rows}
    rows, excluded = [], []
    for rid, record in candidates.items():
        detail = None
        ranked = {method: ranked_race(features.get(rid), scores.get(rid))
                  for method, (features, scores) in tables.items()}
        if any(frame is None or (rid, method) not in saved for method, frame in ranked.items()):
            reason = "missing_or_inconsistent_saved_runners"
        else:
            roster = set(ranked["M00"]["馬番"])
            if any(set(frame["馬番"]) != roster for frame in ranked.values()):
                reason = "score_roster_mismatch"
            else:
                result, reason, detail = checked_result(raw.get(rid, {}), roster, record["result"])
        if reason:
            excluded.append({"date": stamp, "stage": stage, "race_id": rid, "reason": reason, "detail": detail})
            continue

        # score_day が既存購入判定関数で求めた判定をそのまま再利用する。
        # 実行後の購入ポリシー変更により判定が変わることを避ける。
        shared = common_purchase(saved[rid, method]["purchase_decision"] for method in METHODS)
        for method, frame in ranked.items():
            rows.append({
                **saved[rid, method], "cohort": COHORT, "horses": len(frame), "common_purchase": shared,
                **race_metrics(frame, result, UNIT_YEN, BOX_SIZE),
            })
    return rows, excluded


def aggregate(run, inventory_path, output, *, only_date=None):
    """完了マニフェストに紐づく保存済み入出力を使って、追加の集計だけを作る。"""
    manifest = read_json(run / "manifest.json")
    checked(inventory_path, manifest["inventory_sha256"])
    days = inventory(inventory_path)
    coverage = read_json(checked(run / "coverage.json", manifest["output_sha256"]["coverage.json"]))
    artifacts = {item["date"]: item for item in manifest["artifacts"]}
    recorded_stages = {item["date"]: item["stage"] for item in coverage["days"]}
    if set(artifacts) != set(recorded_stages) or set(artifacts) != {day.isoformat() for day in days}:
        raise ValueError("目録、カバレッジ、完了マニフェストの開催日が一致しません")
    if only_date is not None and only_date not in days:
        raise ValueError(f"開催日が保存済みランにありません: {only_date}")

    rows, exclusions = [], []
    workbook_content.cache_clear()
    try:
        for day, (stage, item) in days.items():
            if only_date is not None and day != only_date:
                continue
            stamp = day.isoformat()
            if stage != recorded_stages[stamp]:
                raise ValueError(f"保存済み期間区分と目録が一致しません: {stamp}")
            included, excluded = collect_day(run, day, item, stage, artifacts[stamp], inventory_path.parent)
            rows.extend(included)
            exclusions.extend(excluded)
    finally:
        workbook_content.cache_clear()

    rows.sort(key=lambda row: (row["date"], row["start_at"] or "", row["race_id"]))
    comparison = []
    for method in METHODS:
        for stage in ("all", *PERIODS):
            subset = [r for r in rows if r["method"] == method and (stage == "all" or r["stage"] == stage)]
            excluded_count = sum(stage == "all" or stage == row["stage"] for row in exclusions)
            comparison.append({
                "method": method, "diagnostic_only": False, "stage": stage, "cohort": COHORT,
                "excluded_races": excluded_count, **cohort_performance(subset), **change_totals(subset),
            })

    report = {
        "cohort": COHORT, "label": "暫定参考評価", "source_code_sha": manifest["code_sha"],
        "source_manifest_sha256": sha256_file(run / "manifest.json"),
        "date_filter": only_date.isoformat() if only_date else None,
        "included_races": len(rows) // len(METHODS), "excluded_races": len(exclusions),
        "exclusion_counts": dict(Counter(row["reason"] for row in exclusions)),
        "exclusions": exclusions, "comparison": comparison,
    }
    output.mkdir(parents=True, exist_ok=True)
    csv = output / "provisional_comparison.csv"
    with TemporaryDirectory(dir=output, prefix=".write-") as temp:
        candidate = Path(temp) / csv.name
        save_csv(candidate, comparison)
        os.replace(candidate, csv)
    atomic_json(output / "provisional_comparison.json", report)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", required=True, type=Path, help="完了済み期間比較ランの出力先")
    parser.add_argument("--inventory", required=True, type=Path, help="当該ランに使用した開催日目録")
    parser.add_argument("--output", type=Path, help="追加集計の出力先（既定値は --run）")
    parser.add_argument("--date", type=date.fromisoformat, help="指定開催日に絞って集計")
    args = parser.parse_args()
    report = aggregate(args.run, args.inventory, args.output or args.run, only_date=args.date)
    print(f"{COHORT}: {report['included_races']} 件、除外 {report['excluded_races']} 件")


if __name__ == "__main__":
    main()
