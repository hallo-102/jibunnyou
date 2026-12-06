"""Save and evaluate virtual validation bundles on a local filesystem."""
import argparse
import json
import math
import re
from collections import defaultdict
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from io import BytesIO
from xml.etree import ElementTree
from zipfile import BadZipFile, ZipFile
from pathlib import Path

from .official_refunds import official_tickets, refund_evidence
from .policy import FEATURE_COLUMNS, RUNTIME_SOURCES, SCORING_COMMIT, STAGES, VERSIONS
from .validation import (
    FEATURE_COMMIT, MODELS, NON_RUNNER, STRATEGIES, combo, csv_bytes, decision, digest, json_bytes, payout, preserve,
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


def check_lane(meta, trial, formal=False):
    expected = "formal" if formal else "isolated_integration" if trial else "evaluation"
    if meta.get("lane", "evaluation") != expected:
        raise ValueError("snapshot belongs to a different evaluation lane")


def save_pre(root, source, *, trial=False, formal=False):
    meta = json.loads((source / "meta.json").read_text())
    check_lane(meta, trial, formal)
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

    if meta["versions"] != VERSIONS:
        raise ValueError("unapproved decision or rank version")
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
        if key in keys or horse < 1 or int(row["predicted_rank"]) < 1:
            raise ValueError(f"invalid/duplicate prediction: {key}")
        keys.add(key)
        verify_pre_times(meta["generated_at"], row["odds_observed_at"] or meta["generated_at"],
                         meta["decision_at"], fixed_at, start)
        inputs[row["model_id"]].append(dict(horse_no=horse, pre_win_odds=row["pre_win_odds"],
            selection_rank=int(row["selection_rank"]),
            pre_popularity=int(row["pre_popularity"]) if row["pre_popularity"] else None))
    feature_names = meta["feature_columns"]
    if (not features or len(feature_names) != len(FEATURE_COLUMNS)
            or set(feature_names) != set(FEATURE_COLUMNS) or not set(FEATURE_COLUMNS) <= features[0].keys()):
        raise ValueError("official 101 feature names required")
    feature_keys = [(row["model_id"], int(row["horse_no"])) for row in features]
    if set(feature_keys) != keys or len(feature_keys) != len(keys) or set(inputs) != set(models):
        raise ValueError("feature and prediction keys must match")
    validate_features(features)
    meta["common_input_sha256"] = common_input_sha256(meta, prediction_rows, features)
    grades = meta["grades"]
    validate_ranks(prediction_rows, features, grades)
    schedule = folder.parent.parent / "evaluation" / "schedule"
    if not folder.exists() or schedule.is_dir():
        preserve(schedule, {"meta.json": json_bytes({"scheduled_start_at": start})},
                 deadline=None if schedule.is_dir() else start)
    excluded = {"新馬", "未勝利", "障害"}
    eligible = meta["eligible"] and not any(x in meta["race_class"] for x in excluded)
    records = []
    for strategy, model_id in STRATEGIES.items():
        model = models[model_id]
        observed = all(r["odds_observed_at"] for r in prediction_rows if r["model_id"] == model_id)
        record = decision(strategy, inputs[model_id], grades[model_id], eligible, observed)
        name, weight_hash, effective_hash = MODELS[model_id]
        if (model["scoring_code_commit"] != SCORING_COMMIT
                or any(model["runtime_source_sha256"].get(path) != expected
                       for path, expected in RUNTIME_SOURCES.items())
                or model["feature_code_commit"] != FEATURE_COMMIT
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
                             "meta.json": json_bytes(meta)}, deadline=None if folder.exists() else start)


def normalized_number(value):
    """Canonical decimal value without rounding or dependence on display precision."""
    try:
        number = Decimal(value)
    except InvalidOperation as error:
        raise ValueError(f"invalid common input number: {value!r}") from error
    if not number.is_finite():
        raise ValueError("nonfinite common input")
    if not number:
        return "0"
    sign, digits, exponent = number.as_tuple()
    digits = "".join(map(str, digits))
    stripped = digits.rstrip("0")
    return f"{'-' if sign else ''}{stripped}e{exponent + len(digits) - len(stripped)}"


def common_input_sha256(meta, predictions, features):
    scoring = {(row["model_id"], int(row["horse_no"])): row for row in features}
    by_model = defaultdict(dict)
    for row in predictions:
        model, horse = row["model_id"], int(row["horse_no"])
        before = scoring[model, horse]
        imputation = json.loads(before["imputation_status"])
        if any(state != "imputed" for state in imputation.values()) or any(
            before[name] == "" for name in FEATURE_COLUMNS
        ):
            raise ValueError(f"incomplete scoring input: {model}/{horse}")
        observed = datetime.fromisoformat(row["odds_observed_at"])
        if observed.utcoffset() is None:
            raise ValueError("common input observation requires timezone")
        odds = Decimal(normalized_number(row["pre_win_odds"]))
        if odds < 1 or not 1 <= int(row["pre_popularity"]) <= len(predictions) // 2:
            raise ValueError(f"invalid common popularity or odds: {model}/{horse}")
        by_model[model][horse] = {
            "features": {name: normalized_number(before[name]) for name in FEATURE_COLUMNS},
            "missing_features": sorted(json.loads(before["missing_features"])),
            "imputation_status": imputation,
            "dl_score": normalized_number(before["dl_score"]),
            "dl_bonus": normalized_number(before["dl_bonus"]),
            "target_rating_percentile": normalized_number(row["target_rating_percentile"]),
            "target_recent3_time_idx": normalized_number(row["target_recent3_time_idx"]),
            "pre_popularity": int(row["pre_popularity"]),
            "pre_win_odds": str(odds),
            "odds_observed_at": observed.astimezone(timezone.utc).isoformat(),
        }
        if meta.get("lane") == "formal":
            by_model[model][horse].update(
                raw_dl_rank=normalized_number(before["raw_dl_rank"]),
                raw_dl_prob=normalized_number(before["raw_dl_prob"]),
            )
    if by_model["V00"] != by_model["V01"]:
        differing = sorted(horse for horse in by_model["V00"].keys() | by_model["V01"].keys()
                           if by_model["V00"].get(horse) != by_model["V01"].get(horse))
        raise ValueError(f"V00 and V01 common scoring inputs differ: horses {differing}")
    return digest(json_bytes(dict(version=1, day=meta["day"], race_id=meta["race_id"],
                                  horses=by_model["V00"])))


def validate_features(features):
    names = set(FEATURE_COLUMNS)
    for row in features:
        labels = json.loads(row["missing_features"])
        imputed = json.loads(row["imputation_status"])
        if not isinstance(labels, list) or not isinstance(imputed, dict):
            raise ValueError("invalid feature evidence structure")
        missing = set(labels)
        if len(labels) != len(missing):
            raise ValueError("duplicate missing feature name")
        if not missing <= names or set(imputed) != missing or any(
            state not in {"imputed", "unfilled", "unknown"} for state in imputed.values()
        ):
            raise ValueError("invalid feature missing/imputation evidence")
        for name in FEATURE_COLUMNS:
            value = row[name]
            if value == "" and (name not in missing or imputed[name] == "imputed"):
                raise ValueError(f"missing value without evidence: {name}")
            if value != "" and (not math.isfinite(float(value)) or imputed.get(name) == "unfilled"):
                raise ValueError(f"invalid feature value: {name}")
        for stage in STAGES:
            if not math.isfinite(float(row[stage])):
                raise ValueError(f"invalid intermediate score: {stage}")


def validate_ranks(predictions, features, grades):
    evidence = {(row["model_id"], int(row["horse_no"])): row for row in features}
    by_model = defaultdict(list)
    for row in predictions:
        by_model[row["model_id"]].append(row)
    for model, rows in by_model.items():
        def stages(row):
            return evidence[model, int(row["horse_no"])]

        def ranking_key(row):
            values = stages(row)
            return (-float(values["score_raw"]), -float(values["risk_score"]),
                    float(values["extra_penalty"]), -float(values["data_confidence"]), int(row["horse_no"]))

        ranked = sorted(rows, key=ranking_key)
        if [int(row["selection_rank"]) for row in ranked] != list(range(1, len(rows) + 1)):
            raise ValueError("selection rank differs from approved scoring order")
        dense_scores = sorted({float(row["score"]) for row in rows}, reverse=True)
        for i, row in enumerate(ranked, 1):
            score = float(row["score"])
            raw = float(stages(row)["score_raw"])
            if not math.isfinite(score) or not math.isclose(score, round(raw * 100) / 100, abs_tol=1e-9):
                raise ValueError("display score differs from intermediate score")
            expected = i if row["display_rank_method"] == "unique" else dense_scores.index(score) + 1
            if row["display_rank_method"] not in {"unique", "dense"} or int(row["predicted_rank"]) != expected:
                raise ValueError("display rank differs from pinned method")
        if len({row["display_rank_method"] for row in rows}) != 1:
            raise ValueError("display rank mode must be consistent within the model")
        top = ranked[0]
        values = stages(top)
        # TARGET metrics before fallback to the scoring input, as in Issue #75.
        def metric(column, fallback):
            source = top[column] or values[fallback]
            value = float(source) if source else None
            if value is not None and not math.isfinite(value):
                raise ValueError("nonfinite S-rank evidence")
            return value

        rating = metric("target_rating_percentile", "master_rating_field_percentile")
        recent = metric("target_recent3_time_idx", "recent3_time_idx")
        if rating is not None and 0 <= rating <= 1:
            rating *= 100
        is_s = (float(top["score"]) >= 64 and rating is not None and rating >= 75
                and recent is not None and recent >= 80 and float(values["extra_penalty"]) <= 1.25)
        if (grades[model] == "S") != is_s:
            raise ValueError("S-rank differs from approved criteria")


def freeze_pre(root, item, *, trial=False, formal=False):
    """Commit the only evaluation snapshot for a race before scheduled start."""
    pre = bundle(root, "pre_race", dict(item, id=item["snapshot_id"]))
    meta = verify_bundle(pre)
    check_lane(meta, trial, formal)
    latch = pre.parent.parent / "evaluation" / "selected"
    if latch.is_dir():
        fixed = verify_bundle(latch)
        if fixed["snapshot_id"] != item["snapshot_id"]:
            raise ValueError("evaluation snapshot already fixed")
        if not fixed.get("common_input_sha256") or fixed["common_input_sha256"] != meta.get("common_input_sha256"):
            raise ValueError("evaluation snapshot lacks sealed common input evidence")
        return fixed
    common_sha = common_input_sha256(meta, read_csv(pre / "predictions.csv"), read_csv(pre / "features.csv"))
    if meta.get("common_input_sha256") != common_sha:
        raise ValueError("cannot fix a snapshot without verified common input SHA256")
    now = datetime.now(timezone.utc)
    start = verify_bundle(latch.parent / "schedule")["scheduled_start_at"]
    if start != meta["scheduled_start_at"] or (pre.parent.parent / "post_race").exists():
        raise ValueError("evaluation selection requires the fixed schedule and no imported results")
    if now >= datetime.fromisoformat(start):
        raise ValueError("evaluation snapshot must be selected before start")
    if any(row["reason"] == "actual_model_mismatch" for row in read_csv(pre / "decisions.csv")):
        raise ValueError("cannot fix a snapshot with mismatched model evidence")
    fixed = dict(day=item["day"], race_id=item["race_id"], snapshot_id=item["snapshot_id"],
                 selected_at=now.isoformat(), common_input_sha256=common_sha, snapshot_manifest_sha256=digest((pre / "manifest.json").read_bytes()))
    preserve(latch, {"meta.json": json_bytes(fixed)}, deadline=start)
    return fixed


def save_post(root, source, *, trial=False, formal=False):
    meta = json.loads((source / "meta.json").read_text())
    check_lane(meta, trial, formal)
    folder = bundle(root, "post_race", meta)
    if meta["race_state"] not in {"completed", "cancelled", "not_held", "unacquired", "held"}:
        raise ValueError("unknown race state")
    if not meta["source"]:
        raise ValueError("result source is required")
    if meta.get("official_refund") is None:
        meta.pop("full_refund_confirmed", None)
    meta["official_refund"] = refund_evidence(meta)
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


def evaluate(root, index, *, trial=False, formal=False):
    supplied = {(item["day"], item["race_id"]) for item in index}
    known = {(p.parts[-4], p.parts[-3]) for p in root.glob("*/*/evaluation/*")
             if p.name in {"schedule", "selected"}}
    index = [*index, *(dict(day=day, race_id=rid) for day, rid in sorted(known - supplied))]
    coverage = {}
    settlements, groups, statuses = [], defaultdict(list), []
    seen = set()
    for item in index:
        race = item["day"], item["race_id"]
        if race in seen:
            raise ValueError(f"duplicate selected race: {race}")
        seen.add(race)
        if "snapshot_id" in item:
            raise ValueError("report index cannot select prediction versions")
        race_root = bundle(root, "pre_race", dict(item, id="_")).parent.parent
        latch = race_root / "evaluation" / "selected"
        if not latch.is_dir():
            reason = "pre_save_failed" if item.get("pre_save_failed") else "evaluation_snapshot_not_fixed"
            coverage[race] = reason
            statuses.append(dict(day=race[0], race_id=race[1], decision="HOLD",
                                 reason=reason, result_state="unacquired"))
            continue
        try:
            fixed = verify_bundle(latch)
            pre = bundle(root, "pre_race", dict(item, id=fixed["snapshot_id"]))
            meta = verify_bundle(pre)
            check_lane(meta, trial, formal)
        except FileNotFoundError:
            coverage[race] = "snapshot_missing_or_save_failed"
            statuses.append(dict(day=race[0], race_id=race[1], decision="HOLD",
                                 reason="snapshot_missing_or_save_failed", result_state="unacquired"))
            continue
        if not fixed.get("common_input_sha256") or fixed["common_input_sha256"] != meta.get("common_input_sha256"):
            coverage[race] = "common_input_evidence_missing"
            statuses.append(dict(day=race[0], race_id=race[1], decision="HOLD",
                                 reason=coverage[race], result_state="unacquired"))
            continue
        coverage[race] = "fixed"
        if (digest((pre / "manifest.json").read_bytes()) != fixed["snapshot_manifest_sha256"]
                or datetime.fromisoformat(fixed["selected_at"]) >= datetime.fromisoformat(meta["scheduled_start_at"])):
            raise ValueError(f"invalid evaluation snapshot seal: {race}")
        pre_horses = {int(r["horse_no"]) for r in read_csv(pre / "predictions.csv")}
        post_id = item.get("revision_id")
        race_state = "unacquired"
        full_refund = False
        refund_record = refund_evidence({})
        marks, awards, reported_refunds = {}, {}, {}
        late = False
        if post_id:
            post = bundle(root, "post_race", dict(item, id=post_id))
            try:
                evidence = verify_bundle(post)
                check_lane(evidence, trial, formal)
            except FileNotFoundError:
                coverage[race] = "result_material_missing"
                post_id = None
        if not post_id:
            coverage[race] = "result_material_missing"
        if post_id:
            if datetime.fromisoformat(evidence["acquired_at"]) <= datetime.fromisoformat(meta["scheduled_start_at"]):
                raise ValueError(f"result acquisition precedes start: {race}")
            race_state = evidence["race_state"]
            if race_state in {"held", "unacquired"}:
                coverage[race] = "result_material_missing"
            late = bool(evidence.get("actual_start_at")) and (
                datetime.fromisoformat(fixed["selected_at"]) >= datetime.fromisoformat(evidence["actual_start_at"])
            )
            full_refund = evidence.get("full_refund_confirmed") is True
            marks = unique_map((int(r["horse_no"]), r["finish"]) for r in read_csv(post / "results.csv"))
            payouts = read_csv(post / "payouts.csv")
            if any(r["kind"] not in {"trio", "official_refund"} for r in payouts):
                raise ValueError(f"invalid payout kind: {race}")
            awards = unique_map((combo(r["combo"]), payout(r["amount"])) for r in payouts if r["kind"] == "trio")
            reported_refunds = unique_map((combo(r["combo"]), payout(r["amount"]))
                                          for r in payouts if r["kind"] == "official_refund")
            refund_record = refund_evidence(evidence)
        refund, hold = official_tickets(refund_record, race_state, marks, pre_horses, reported_refunds, awards,
                                        full_refund)
        if hold:
            coverage[race] = "result_material_missing"
        for decision_row in read_csv(pre / "decisions.csv"):
            strategy = decision_row["strategy_id"]
            base = dict(day=race[0], race_id=race[1], strategy=strategy,
                        start=meta["scheduled_start_at"])
            statuses.append(dict(base, decision=decision_row["decision"],
                                 reason=decision_row["reason"], result_state=race_state,
                                 official_refund_status=refund_record["status"]))
            if decision_row["decision"] != "BUY":
                continue
            tickets = [combo(item) for item in decision_row["ticket_combinations"].split(";")]
            result = (dict(state="unsettled", reason=hold, gross=len(tickets) * 100) if hold else
                      settle(tickets, marks, awards, race_state=race_state,
                             full_refund_confirmed=full_refund, official_refunds=refund))
            if race_state == "completed" and marks.keys() != pre_horses:
                result = dict(state="unsettled", reason="result_horse_set_mismatch",
                              gross=len(tickets) * 100, missing_horses=sorted(pre_horses - marks.keys()),
                              unexpected_horses=sorted(marks.keys() - pre_horses))
            if late:
                result = dict(state="unsettled", reason="snapshot_not_before_actual_start", gross=len(tickets) * 100)
            if result["state"] != "settled":
                coverage[race] = "result_material_missing"
            non_runners = {h for h, m in marks.items() if m in NON_RUNNER}
            derived = (sum(bool(non_runners.intersection(ticket)) for ticket in tickets) * 100
                       if race_state == "completed" and marks.keys() == pre_horses else None)
            row = dict(base, official_refund_status=refund_record["status"],
                       derived_refund_yen=derived, **result)
            settlements.append(row)
            groups[strategy].append(row)
    def report_scope(day=None):
        race_status = {key: state for key, state in coverage.items() if day is None or key[0] == day}
        gaps = [dict(day=key[0], race_id=key[1], reason=state)
                for key, state in sorted(race_status.items()) if state != "fixed"]
        pre_gaps = sum(gap["reason"] != "result_material_missing" for gap in gaps)
        results = {strategy: summarize([r for r in groups[strategy] if day is None or r["day"] == day])
                   for strategy in STRATEGIES}
        unsettled_races = {(r["day"], r["race_id"]) for r in settlements
                           if r["state"] != "settled" and (day is None or r["day"] == day)}
        for result in results.values():
            result["provisional"] |= bool(gaps)
        for result in results.values():
            result["profit_vs_t00"] = result["profit"] - results["T00"]["profit"]
            result["profit_vs_t00_provisional"] = result["provisional"] or results["T00"]["provisional"]
        return results, dict(expected_races=len(race_status), fixed_races=len(race_status) - pre_gaps,
                             unsettled_purchase_races=len(unsettled_races), gaps=gaps,
                             provisional=bool(gaps or unsettled_races))

    cumulative, overall_coverage = report_scope()
    daily = {day: report_scope(day) for day in sorted({day for day, _ in seen})}
    return {"settlements": settlements, "collection_status": statuses,
            "formal_confirmed": False,
            **({"lane": "isolated_integration"} if trial else {}),
            "cumulative": cumulative, "coverage": overall_coverage,
            "provisional": overall_coverage["provisional"],
            "daily": {day: scope[0] for day, scope in daily.items()},
            "daily_coverage": {day: scope[1] for day, scope in daily.items()}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("save-pre", "freeze-pre", "save-post", "report"))
    parser.add_argument("root", type=Path)
    parser.add_argument("input", type=Path)
    args = parser.parse_args()
    try:
        if args.action == "report":
            output = evaluate(args.root, json.loads(args.input.read_text()))
        elif args.action == "freeze-pre":
            output = freeze_pre(args.root, json.loads(args.input.read_text()))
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
