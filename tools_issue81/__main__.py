"""Save and evaluate virtual validation bundles on a local filesystem."""
import argparse
import json
import re
from collections import defaultdict
from datetime import datetime, timezone
from io import BytesIO
from xml.etree import ElementTree
from zipfile import BadZipFile, ZipFile
from pathlib import Path

from .validation import (
    FEATURE_COMMIT, MODELS, STRATEGIES, combo, csv_bytes, decision, digest, json_bytes, payout, preserve,
    read_csv, settle, summarize, verify_pre_times,
)


def checked_id(value):
    if not re.fullmatch(r"[A-Za-z0-9_-]+", value):
        raise ValueError(f"invalid ID: {value}")
    return value


def bundle(root, lane, evidence):
    day = evidence["day"]
    datetime.strptime(day, "%Y%m%d")
    return root / day / checked_id(evidence["race_id"]) / lane / checked_id(evidence["id"])


def check_sha(value, label):
    if not re.fullmatch(r"[0-9a-f]{64}", value):
        raise ValueError(f"invalid SHA256: {label}")


def save_pre(root, source):
    meta = json.loads((source / "meta.json").read_text())
    folder = bundle(root, "pre_race", meta)
    prediction_rows = read_csv(source / "predictions.csv")
    features = read_csv(source / "features.csv")
    raw = (source / "original.xlsx").read_bytes()
    if digest(raw) != meta["original_excel_sha256"]:
        raise ValueError("original Excel SHA256 mismatch")
    with ZipFile(BytesIO(raw)) as archive:
        sheet_names = {node.get("name") for node in
                       ElementTree.fromstring(archive.read("xl/workbook.xml")).iter()
                       if node.tag.endswith("}sheet")}
    if "確定結果_原本" in sheet_names:
        raise ValueError("result workbook cannot be frozen as a prediction original")

    models = meta["models"]
    if set(models) != set(STRATEGIES.values()):
        raise ValueError("both V00 and V01 are required")
    for model in models.values():
        for label in ("actual_weight_file_sha256", "actual_effective_weight_sha256",
                      "configured_weight_sha256", "runtime_config_sha256"):
            check_sha(model[label], label)
        if not model["runtime_source_sha256"]:
            raise ValueError("runtime source hashes are required")
        for label, value in model["runtime_source_sha256"].items():
            check_sha(value, label)
        for label in ("feature_code_commit", "scoring_code_commit"):
            if not re.fullmatch(r"[0-9a-f]{40}", model[label]):
                raise ValueError(f"invalid Git commit: {label}")

    inputs = defaultdict(list)
    keys = set()
    fixed_at = meta["fixed_at"]
    start = meta["scheduled_start_at"]
    now = datetime.now(timezone.utc)
    if not folder.exists() and not (datetime.fromisoformat(fixed_at) <= now < datetime.fromisoformat(start)):
        raise ValueError("new pre-race bundle must be fixed by current time and saved before start")
    for row in prediction_rows:
        horse = int(row["horse_no"])
        key = row["model_id"], horse
        if key in keys or horse < 1 or not row["predicted_rank"]:
            raise ValueError(f"invalid/duplicate prediction: {key}")
        keys.add(key)
        verify_pre_times(meta["generated_at"], row["odds_observed_at"] or meta["generated_at"],
                         meta["decision_at"], fixed_at, start)
        inputs[row["model_id"]].append(dict(horse_no=horse,
            selection_rank=int(row["selection_rank"]),
            pre_popularity=int(row["pre_popularity"]) if row["pre_popularity"] else None))
    feature_names = meta["feature_columns"]
    if not features or len(feature_names) != 101 or len(set(feature_names)) != 101 or not set(feature_names) <= features[0].keys():
        raise ValueError("101 distinct feature columns are required")
    feature_keys = [(row["model_id"], int(row["horse_no"])) for row in features]
    if set(feature_keys) != keys or len(feature_keys) != len(keys) or set(inputs) != set(models):
        raise ValueError("feature and prediction keys must match")
    for column in ("missing_features", "imputation_status", "total_raw", "score_raw", "extra_penalty",
                   "favorite_risk", "rest_dist_risk", "dl_score", "dl_bonus", "best_weight_total",
                   "five_block_rank", "data_confidence"):
        if column not in features[0]:
            raise ValueError(f"missing evidence column: {column}")
    horse_sets = [{h["horse_no"] for h in population} for population in inputs.values()]
    if any(horses != horse_sets[0] for horses in horse_sets):
        raise ValueError("both models must use the same horse population")
    grades = meta["grades"]
    excluded = {"新馬", "未勝利", "障害"}
    eligible = meta["eligible"] and not any(x in meta["race_class"] for x in excluded)
    records = []
    for strategy, model_id in STRATEGIES.items():
        model = models[model_id]
        observed = all(r["odds_observed_at"] for r in prediction_rows if r["model_id"] == model_id)
        record = decision(strategy, inputs[model_id], grades[model_id], eligible, observed)
        name, weight_hash, effective_hash = MODELS[model_id]
        if (model["feature_code_commit"] != FEATURE_COMMIT
                or model["configured_weight_sha256"] != weight_hash
                or model["actual_weight_file_sha256"] != weight_hash
                or model["actual_effective_weight_sha256"] != effective_hash
                or model["configured_model_name"] != name or model["actual_model_name"] != name):
            record.update(decision="HOLD", reason="actual_model_mismatch",
                          ticket_combinations="", gross_stake_yen=0)
        records.append(dict(day=meta["day"], race_id=meta["race_id"], snapshot_id=meta["id"],
                            decision_at=meta["decision_at"], **record))
    return preserve(folder, {"original.xlsx": raw, "predictions.csv": csv_bytes(prediction_rows),
                             "features.csv": csv_bytes(features), "decisions.csv": csv_bytes(records),
                             "meta.json": json_bytes(meta)})


def save_post(root, source):
    meta = json.loads((source / "meta.json").read_text())
    folder = bundle(root, "post_race", meta)
    if meta["race_state"] not in {"completed", "cancelled", "not_held", "unacquired", "held"}:
        raise ValueError("unknown race state")
    if not meta["source"]:
        raise ValueError("result source is required")
    if meta.get("full_refund_confirmed") and not meta.get("official_refund_evidence"):
        raise ValueError("official full refund evidence is required")
    acquired_at = datetime.fromisoformat(meta["acquired_at"])
    if acquired_at.utcoffset() is None:
        raise ValueError("explicit timezone required")
    return preserve(folder, {"results.csv": (source / "results.csv").read_bytes(),
                             "payouts.csv": (source / "payouts.csv").read_bytes(),
                             "meta.json": json_bytes(meta)})


def verify_bundle(folder):
    manifest = json.loads((folder / "manifest.json").read_text())
    for name, expected in manifest.items():
        if Path(name).name != name or digest((folder / name).read_bytes()) != expected:
            raise ValueError(f"bundle hash mismatch: {folder / name}")
    return json.loads((folder / "meta.json").read_text())


def unique_map(items):
    result = {}
    for key, value in items:
        if key in result:
            raise ValueError(f"duplicate settlement key: {key}")
        result[key] = value
    return result


def evaluate(root, index):
    settlements, groups, statuses = [], defaultdict(list), []
    seen = set()
    for item in index:
        race = item["day"], item["race_id"]
        if race in seen:
            raise ValueError(f"duplicate selected race: {race}")
        seen.add(race)
        pre = bundle(root, "pre_race", dict(item, id=item["snapshot_id"]))
        if not pre.is_dir():
            statuses.append(dict(day=race[0], race_id=race[1], decision="HOLD",
                                 reason="snapshot_missing_or_save_failed", result_state="unacquired"))
            continue
        meta = verify_bundle(pre)
        post_id = item.get("revision_id")
        race_state = "unacquired"
        full_refund = False
        refund = None
        marks, awards = {}, {}
        if post_id:
            post = bundle(root, "post_race", dict(item, id=post_id))
            evidence = verify_bundle(post)
            if datetime.fromisoformat(evidence["acquired_at"]) <= datetime.fromisoformat(meta["scheduled_start_at"]):
                raise ValueError(f"result acquisition precedes start: {race}")
            race_state = evidence["race_state"]
            if evidence.get("actual_start_at") and (
                datetime.fromisoformat(meta["fixed_at"]) >= datetime.fromisoformat(evidence["actual_start_at"])
            ):
                statuses.append(dict(day=race[0], race_id=race[1], result_state=race_state,
                                     decision="HOLD", reason="snapshot_not_before_actual_start"))
                continue
            full_refund = evidence.get("full_refund_confirmed", False)
            marks = unique_map((int(r["horse_no"]), r["finish"]) for r in read_csv(post / "results.csv"))
            payouts = read_csv(post / "payouts.csv")
            if any(r["kind"] not in {"trio", "official_refund"} for r in payouts):
                raise ValueError(f"invalid payout kind: {race}")
            awards = unique_map((combo(r["combo"]), payout(r["amount"])) for r in payouts if r["kind"] == "trio")
            official = unique_map((combo(r["combo"]), payout(r["amount"]))
                                  for r in payouts if r["kind"] == "official_refund")
            if official or evidence.get("official_refunds_complete"):
                if not evidence.get("official_refund_evidence") or any(v != 100 for v in official.values()):
                    raise ValueError(f"invalid official refund evidence: {race}")
                refund = official
        for decision_row in read_csv(pre / "decisions.csv"):
            strategy = decision_row["strategy_id"]
            base = dict(day=race[0], race_id=race[1], strategy=strategy,
                        start=meta["scheduled_start_at"])
            statuses.append(dict(base, decision=decision_row["decision"],
                                 reason=decision_row["reason"], result_state=race_state))
            if decision_row["decision"] != "BUY":
                continue
            tickets = [combo(item) for item in decision_row["ticket_combinations"].split(";")]
            result = settle(tickets, marks, awards, race_state=race_state,
                            full_refund_confirmed=full_refund, official_refunds=refund)
            row = dict(base, **result)
            settlements.append(row)
            groups[strategy].append(row)
    return {"settlements": settlements, "collection_status": statuses,
            "cumulative": {strategy: summarize(groups[strategy]) for strategy in STRATEGIES},
            "daily": {day: {strategy: summarize([r for r in groups[strategy] if r["day"] == day])
                            for strategy in STRATEGIES} for day in sorted({day for day, _ in seen})}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("save-pre", "save-post", "report"))
    parser.add_argument("root", type=Path)
    parser.add_argument("input", type=Path)
    args = parser.parse_args()
    try:
        if args.action == "report":
            output = evaluate(args.root, json.loads(args.input.read_text()))
        else:
            save = save_pre if args.action == "save-pre" else save_post
            output = save(args.root, args.input)
    except (OSError, ValueError, KeyError, TypeError, BadZipFile, ElementTree.ParseError) as error:
        if args.action != "report":
            print(json.dumps({"save_status": "save_failed", "reason": str(error)}, ensure_ascii=False))
        else:
            parser.error(str(error))
        return 1
    print(json.dumps(output, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
