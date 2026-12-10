"""Isolated, read-only consumer of the pinned Issue #81 evidence format."""
import argparse
from datetime import datetime, timezone
from itertools import combinations
import json
from pathlib import Path
from urllib.parse import urlparse

from tools_issue81 import __main__ as official
from tools_issue81.accepted_gate.gate import expectations
from tools_issue81.accepted_gate.prototype import VENUES, reconcile
from tools_issue81.official_refunds import UNKNOWN, official_tickets, refund_evidence
from tools_issue81.policy import RUNTIME_SOURCES, SCORING_COMMIT
from tools_issue81.validation import FEATURE_COMMIT, MODELS, combo, digest, json_bytes, payout, preserve, read_csv, settle, summarize

MODEL = "V00"
TRACK = "B06-FWD"
UNIT = 100
EVIDENCE_ERRORS = (OSError, ValueError, KeyError, TypeError, AttributeError)


def timestamp(value):
    result = datetime.fromisoformat(value)
    if result.utcoffset() is None:
        raise ValueError("explicit timezone required")
    return result


def now():
    return datetime.now(timezone.utc)


def hashed(path, expected):
    raw = path.read_bytes()
    if digest(raw) != expected:
        raise ValueError(f"SHA256 mismatch: {path.name}")
    return raw


def manifest_hash(path):
    return digest((path / "manifest.json").read_bytes())


def bundle(path, required=("meta.json",)):
    names = json.loads((path / "manifest.json").read_bytes())
    if not set(required) <= names.keys():
        raise ValueError("required evidence missing from manifest")
    return official.verify_bundle(path)


def same_race(row, key):
    if (row["day"], row["race_id"]) != key:
        raise ValueError("evidence identifies a different race")


def box(horses):
    return list(combinations(sorted(horses), 3))


def verify_rank(rows, horses):
    ranks = official.unique_map((int(row["predicted_rank"]), int(row["horse_no"])) for row in rows)
    if set(ranks) != set(range(1, len(horses) + 1)) or sorted(ranks.values()) != sorted(horses):
        raise ValueError("stored AI rank is incomplete or inconsistent")
    if len(horses) < 4:
        raise ValueError("fewer than four stored ranks")
    return [ranks[position] for position in range(1, len(horses) + 1)]


class Track:
    def __init__(self, formal, ledger, receipt_path):
        self.formal, self.ledger = formal.resolve(), ledger.resolve()
        if (self.formal.name != "formal" or self.ledger.name != "b06-fwd"
                or self.ledger.is_relative_to(self.formal) or self.formal.is_relative_to(self.ledger)):
            raise ValueError("formal and b06-fwd must be distinct, disjoint roots")
        receipt = json.loads(receipt_path.read_bytes())
        approval_root = self.formal / "authorization"
        approval = bundle(approval_root)
        lock = bundle(self.formal / "scope_lock")
        if (approval != lock or approval.get("lane") != "formal" or not approval.get("approval_reference")
                or receipt["formal_authorization_sha256"] != manifest_hash(approval_root)
                or receipt["track"] != TRACK or not receipt["start_approval_reference"]):
            raise ValueError("verified formal and separate B06-FWD start approvals required")
        self.approved_at = timestamp(receipt["approved_at"])
        if self.approved_at > now():
            raise ValueError("approval timestamp is in the future")
        material = self.formal / "evidence"
        plan, table, scope = (json.loads(hashed(material / approval[f"{name}_sha256"],
                                               approval[f"{name}_sha256"]))
                              for name in ("plan", "table", "official"))
        _, keys, cancelled = expectations(table, plan, material, tuple(approval["period"]), scope)
        rows = official.unique_map(((r["day"], r["race_id"]), r) for r in plan["body"]["rows"])
        schedule = reconcile(plan, list(rows.values()), material)
        if not schedule["official_confirmable"]:
            raise ValueError("confirmed official schedule required")
        excluded = {key for day in schedule["daily"].values() for key in day["excluded"]}
        if rows.keys() - keys or keys - cancelled.keys() - rows.keys():
            raise ValueError("approved plan and official race keys differ")
        self.rows = {key: rows[key] for key in keys - cancelled.keys() - excluded}
        for key, row in self.rows.items():
            if (timestamp(row["scheduled_start_at"]).strftime("%Y%m%d") != key[0]
                    or not row.get("horse_numbers")
                    or any(type(h) is not int or h < 1 for h in row["horse_numbers"])
                    or len(set(row["horse_numbers"])) != len(row["horse_numbers"])):
                raise ValueError(f"official scheduled time or horse set invalid: {key}")
        if not self.rows or any(key[0] < "20261212" for key in self.rows):
            raise ValueError("approved forward scope required")
        self.receipt = dict(receipt, plan_sha256=approval["plan_sha256"],
                            races=[dict(day=key[0], race_id=key[1], start=row["scheduled_start_at"])
                                   for key, row in sorted(self.rows.items())])
        self.scope_id = digest(json_bytes(self.receipt))
        # Read-only initialization. A new scope is sealed only at a successful pre-start write.
        self.scope = self.ledger / "scopes" / self.scope_id
        if self.scope.exists() and bundle(self.scope) != self.receipt:
            raise ValueError("scope receipt differs from preserved version")

    def seal_scope(self):
        for other in (self.ledger / "scopes").glob("*"):
            if other != self.scope and any((r["day"], r["race_id"]) in self.rows for r in bundle(other)["races"]):
                raise ValueError("another immutable B06-FWD scope already covers these races")
        if not self.scope.exists():
            deadline = min(timestamp(row["scheduled_start_at"]) for row in self.rows.values())
            preserve(self.scope, {"meta.json": json_bytes(self.receipt)}, deadline=deadline.isoformat())

    def race_path(self, key):
        day, race = key
        datetime.strptime(day, "%Y%m%d")
        return self.ledger / "races" / day / official.checked_id(race)

    def collect(self, key):
        planned = self.rows[key]
        start = timestamp(planned["scheduled_start_at"])
        target = self.race_path(key) / "prediction"
        if target.exists():
            existing = bundle(target)
            if existing["scope_id"] != self.scope_id:
                raise ValueError("race already frozen under another scope")
            return existing
        if not self.scope.exists():
            raise ValueError("scope must be sealed before first scheduled race")
        if not self.approved_at <= now() < start:
            raise ValueError("first B06-FWD freeze must occur before scheduled start")
        race = self.formal / "records" / key[0] / key[1]
        latch = race / "evaluation" / "selected"
        fixed = bundle(latch)
        same_race(fixed, key)
        source = race / "pre_race" / official.checked_id(fixed["snapshot_id"])
        meta = bundle(source, ("meta.json", "original.xlsx", "features.csv", "predictions.csv", "decisions.csv"))
        same_race(meta, key)
        official.check_lane(meta, False, True)
        if (manifest_hash(source) != fixed["snapshot_manifest_sha256"]
                or fixed["common_input_sha256"] != meta["common_input_sha256"]
                or meta["id"] != fixed["snapshot_id"] or timestamp(meta["scheduled_start_at"]) != start
                or not timestamp(meta["fixed_at"]) <= timestamp(fixed["selected_at"]) <= now() < start):
            raise ValueError("snapshot does not match the pre-start selection")
        horses = planned["horse_numbers"]
        predictions = read_csv(source / "predictions.csv")
        ai = [row for row in predictions if row["model_id"] == MODEL]
        ranking = verify_rank(ai, horses)
        if official.common_input_sha256(meta, predictions, read_csv(source / "features.csv")) != fixed["common_input_sha256"]:
            raise ValueError("common input SHA256 differs from selection")
        market = meta["market_evidence"]
        same_race(market, key)
        capture = self.formal / "captures" / key[0] / key[1]
        acquisition = bundle_capture(capture, market)
        same_race(acquisition, key)
        if digest(json_bytes(market)) != meta["market_evidence_sha256"]:
            raise ValueError("market evidence SHA256 differs from snapshot")
        observed = {int(row["horse_no"]): row["odds_observed_at"] for row in ai}
        for value in observed.values():
            official.verify_pre_times(meta["generated_at"], value, meta["decision_at"], meta["fixed_at"],
                                      meta["scheduled_start_at"])
            if timestamp(value) != timestamp(acquisition["completed_at"]):
                raise ValueError("per-horse observation time differs from acquisition")
        model = meta["models"][MODEL]
        name, weights, effective = MODELS[MODEL]
        if (model["actual_model_name"] != name or model["actual_weight_file_sha256"] != weights
                or model["actual_effective_weight_sha256"] != effective
                or model["scoring_code_commit"] != SCORING_COMMIT or model["feature_code_commit"] != FEATURE_COMMIT
                or any(model["runtime_source_sha256"].get(k) != v for k, v in RUNTIME_SOURCES.items())):
            raise ValueError("saved rank model lineage differs from approved V00")
        official.check_sha(model["runtime_config_sha256"], "model configuration")
        original_sha = meta["original_excel_sha256"]
        hashed(source / "original.xlsx", original_sha)
        t00 = official.unique_map((r["strategy_id"], r) for r in read_csv(source / "decisions.csv"))["T00"]
        same_race(t00, key)
        if t00["model_id"] != MODEL or t00["snapshot_id"] != fixed["snapshot_id"]:
            raise ValueError("T00 differs from selected snapshot")
        row = dict(track=TRACK, day=key[0], race_id=key[1], venue=VENUES[key[1][4:6]],
                   race_name=(planned.get("race_name") or planned.get("name")
                              or self.receipt.get("official_race_names", {}).get(key[1])),
                   start=planned["scheduled_start_at"], horses=sorted(horses), ai_rank=ranking,
                   top4=ranking[:4], tickets=box(ranking[:4]), unit_yen=UNIT, planned_yen=400,
                   b00_tickets=box(ranking[:5]) if len(ranking) >= 5 else None, t00=t00,
                   snapshot_sha256=manifest_hash(source), selection_sha256=manifest_hash(latch),
                   original_sha256=original_sha, market_original_sha256=market["response_sha256"],
                   acquisition_sha256=market["acquisition_log_sha256"], odds_observed_at=observed,
                   input_sha256=fixed["common_input_sha256"], model=model, scope_id=self.scope_id,
                   p5_code_sha256=digest(Path(__file__).read_bytes()),
                   formal_fixed_at=fixed["selected_at"], decision_at=now().isoformat(), state="FIXED")
        if not row["race_name"]:
            raise ValueError("official race name is missing from approved plan")
        preserve(target, {"meta.json": json_bytes(row)}, deadline=start.isoformat())
        return bundle(target)

    def revise(self, key, source_revision, supersedes):
        path = self.race_path(key)
        prediction = bundle(path / "prediction")
        if prediction["scope_id"] != self.scope_id or key not in self.rows:
            raise ValueError("prediction belongs to another approved scope")
        revision = official.checked_id(source_revision)
        prior = latest(path)
        if prior and prior["revision"] == revision and prior["supersedes"] == supersedes:
            return prior
        if supersedes != (prior["revision"] if prior else None):
            raise ValueError("correction must identify current revision")
        result = read_result(self.formal, key, revision, prediction)
        if prior and (timestamp(result["acquired_at"]) <= timestamp(prior["acquired_at"])
                      or prior["result_sha256"] == result["result_sha256"]):
            raise ValueError("correction requires a newer official result")
        row = dict(result, track=TRACK, revision=revision, supersedes=supersedes,
                   prediction_sha256=manifest_hash(path / "prediction"))
        # The predecessor slot is unique, including concurrent correction attempts.
        slot = "first" if supersedes is None else f"after-{supersedes}"
        preserve(path / "results" / slot, {"meta.json": json_bytes(row)})
        return row


def bundle_capture(path, market):
    entries = (("response.bin", "response_sha256"), ("market.json", "source_sha256"),
               ("acquisition.json", "acquisition_log_sha256"), ("dl.json", "dl_sha256"))
    raw = {name: hashed(path / name, market[field]) for name, field in entries}
    log = json.loads(raw["acquisition.json"])
    if (log["lane"] != "observed" or log["response_sha256"] != market["response_sha256"]
            or log["market_sha256"] != market["source_sha256"]):
        raise ValueError("odds acquisition is not bound to preserved raw response")
    return log


def read_result(formal, key, revision, prediction):
    identity = dict(day=key[0], race_id=key[1], id=revision)
    post = official.bundle(formal / "records", "post_race", identity)
    meta = bundle(post, ("meta.json", "results.csv", "payouts.csv"))
    same_race(meta, key)
    official.check_lane(meta, False, True)
    source = formal / "result_sources" / key[0] / key[1] / revision
    source_manifest = json.loads((source / "manifest.json").read_bytes())
    raw = hashed(source / "result.json", source_manifest["result.json"])
    result = json.loads(raw)
    same_race(result, key)
    refund = refund_evidence(meta)
    url = urlparse(meta["source"])
    acquired = timestamp(meta["acquired_at"])
    if (result["id"] != revision or meta["id"] != revision
            or any(result.get(k) != meta.get(k) for k in
                   ("source", "acquired_at", "race_state", "actual_start_at", "full_refund_confirmed"))
            or url.scheme != "https" or url.hostname not in {"www.jra.go.jp", "jra.jp", "sp.jra.jp", "app.jra.jp"}
            or url.path != "/JRADB/accessS.html"
            or not timestamp(prediction["start"]) < acquired <= now()
            or (meta.get("actual_start_at") and timestamp(meta["actual_start_at"]) > acquired)
            or result["official_refund_status"] != refund["status"]
            or result.get("official_refund_horses", []) != refund["horse_numbers"]
            or (refund["status"] != UNKNOWN and refund["source_sha256"] != digest(raw))):
        raise ValueError("official result provenance differs from stored result")
    for name in ("results", "payouts"):
        if (post / f"{name}.csv").read_bytes() != official.csv_bytes(result[name + ".csv"], result[name + ".csv_columns"]):
            raise ValueError("official extract and archived CSV differ")
    marks = official.unique_map((int(r["horse_no"]), r["finish"]) for r in read_csv(post / "results.csv"))
    payouts = read_csv(post / "payouts.csv")
    if any(r["kind"] not in {"trio", "official_refund"} for r in payouts):
        raise ValueError("unrecognized payout kind")
    awards = official.unique_map((combo(r["combo"]), payout(r["amount"])) for r in payouts if r["kind"] == "trio")
    reported = official.unique_map((combo(r["combo"]), payout(r["amount"]))
                                   for r in payouts if r["kind"] == "official_refund")
    return dict(acquired_at=meta["acquired_at"], result_sha256=digest(raw),
                result_bundle_sha256=manifest_hash(post), result_source_sha256=manifest_hash(source),
                actual_start_at=meta.get("actual_start_at"), race_state=meta["race_state"],
                official_refund=refund, official_payouts=[dict(ticket=t, yen=v) for t, v in sorted(awards.items())],
                **settle_race(prediction, meta, marks, awards, reported, refund))


def settle_race(pre, meta, marks, awards, reported, refund):
    state = meta["race_state"]
    full = meta.get("full_refund_confirmed") is True
    horses = set(pre["horses"])
    refund_map, reason = official_tickets(refund, state, marks, horses, reported, awards, full)
    actual = meta.get("actual_start_at")
    if actual and timestamp(pre["decision_at"]) >= timestamp(actual):
        reason = "snapshot_not_before_actual_start"
    elif state == "completed" and marks.keys() != horses:
        reason = "result_horse_set_mismatch"
    elif state == "completed" and not actual:
        reason = reason or "actual_start_unverified"
    t00 = pre["t00"]
    t00_tickets = None
    if t00["decision"] == "SKIP":
        t00_tickets = []
    if t00["decision"] == "BUY":
        t00_tickets = [combo(ticket) for ticket in t00["ticket_combinations"].split(";")]
        if int(t00["ticket_unit_yen"]) != UNIT or len(t00_tickets) * UNIT != int(t00["gross_stake_yen"]):
            raise ValueError("invalid formal T00 budget")
    rows = {}
    for strategy, tickets in (("B06", pre["tickets"]), ("B00", pre["b00_tickets"]), ("T00", t00_tickets)):
        if tickets is None:
            continue
        tickets = [tuple(ticket) for ticket in tickets]
        base = dict(day=pre["day"], race_id=pre["race_id"], start=timestamp(pre["start"]).astimezone(timezone.utc).isoformat())
        rows[strategy] = dict(base, **(
            dict(state="unsettled", reason=reason, gross=len(tickets) * UNIT) if reason else
            settle(tickets, marks, awards, race_state=state, full_refund_confirmed=full,
                   official_refunds=refund_map)
        ))
    b06 = rows["B06"]
    settled = b06["state"] == "settled"
    return dict(state="SETTLED" if settled else "HOLD", reason=b06.get("reason"),
                profit=b06.get("profit"), strategies=rows)


def latest(path):
    slot = path / "results" / "first"
    seen = set()
    result = None
    while slot.exists():
        previous = result["revision"] if result else None
        result = bundle(slot)
        if (result["supersedes"] != previous or result["revision"] in seen
                or result["prediction_sha256"] != manifest_hash(path / "prediction")):
            raise ValueError("invalid revision chain")
        seen.add(result["revision"])
        slot = path / "results" / f'after-{official.checked_id(result["revision"])}'
    return result


def metrics(rows):
    stats = summarize(rows)
    hits = sum(row["hit"] > 0 for row in rows if row["state"] == "settled")
    cash = [row for row in rows if row["state"] == "settled"]
    stats.update(hit_races=hits, hit_rate=hits / len(cash) if cash else None,
                 profit_per_race=stats["profit"] / len(cash) if cash else None,
                 top_payout_share=max((r["hit"] for r in cash), default=0) / stats["hit"] if stats["hit"] else None)
    return stats


def compare(races, reference):
    pairs = [(row["strategies"]["B06"], row["strategies"][reference]) for row in races
             if "strategies" in row and reference in row["strategies"]
             and all(row["strategies"][name]["state"] == "settled" for name in ("B06", reference))]
    b06 = metrics([a for a, _ in pairs])
    other = metrics([b for _, b in pairs])
    return dict(matched_races=len(pairs), B06=b06, reference=other,
                profit_delta=b06["profit"] - other["profit"] if pairs else None,
                roi_delta=b06["net_roi"] - other["net_roi"] if all(
                    side["net_roi"] is not None for side in (b06, other)) else None,
                gross_investment_reduction=other["gross"] - b06["gross"] if pairs else None,
                net_investment_reduction=other["net_stake"] - b06["net_stake"] if pairs else None)


def totals(races):
    rows = [row["strategies"]["B06"] if "strategies" in row else
            dict(day=row["day"], race_id=row["race_id"], start=timestamp(row["start"]).astimezone(timezone.utc).isoformat(), state="unsettled",
                 gross=row.get("fixed_gross", 0)) for row in races]
    result = metrics(rows)
    return dict(target_races=len(races), settled_races=result["settled"], hold_races=result["unsettled"],
                B06=result, B00_comparison=compare(races, "B00"), T00_comparison=compare(races, "T00"))


def report(ledger, month):
    if ledger.resolve().name != "b06-fwd":
        raise ValueError("separate B06-FWD ledger required")
    datetime.strptime(month, "%Y-%m")
    rows = {}
    for scope in sorted((ledger / "scopes").glob("*")):
        receipt = bundle(scope)
        if digest(json_bytes(receipt)) != scope.name or receipt["track"] != TRACK:
            raise ValueError("invalid stored scope receipt")
        for entry in receipt["races"]:
            key = entry["day"], entry["race_id"]
            if key in rows:
                raise ValueError("overlapping P5 scope receipts")
            rows[key] = dict(entry, scope_id=scope.name)
    timeline = []
    cumulative = 0
    for key, row in sorted(rows.items(), key=lambda item: (item[0][0], timestamp(item[1]["start"]), item[0][1])):
        day, race = key
        if f"{day[:4]}-{day[4:6]}" > month:
            continue
        path = ledger / "races" / day / official.checked_id(race)
        hold = path / "holds"
        if not (path / "prediction").exists():
            reason = "no_prestart_freeze"
            if hold.exists():
                reason = bundle(hold)["reason"]
            row.update(state="HOLD", reason=reason)
        else:
            prediction = bundle(path / "prediction")
            same_race(prediction, key)
            if prediction["scope_id"] != row["scope_id"]:
                raise ValueError("prediction is outside its sealed scope")
            row.update(fixed_gross=prediction["planned_yen"], snapshot_sha256=prediction["snapshot_sha256"])
            result = latest(path)
            row.update(result or dict(state="HOLD", reason="official_result_unavailable"))
        if row["state"] == "SETTLED":
            cumulative += row["profit"]
        timeline.append(dict(row, cumulative_profit=cumulative))
    monthly = totals([r for r in timeline if f'{r["day"][:4]}-{r["day"][4:6]}' == month])
    overall = totals(timeline)
    stats = overall["B06"]
    t00 = overall["T00_comparison"]
    conditions = dict(settled_300=stats["settled"] >= 300, profit_positive=stats["profit"] > 0,
                      roi_105=100 * stats["hit"] >= 105 * stats["net_stake"] > 0,
                      t00_outperformance=bool(t00["matched_races"] and t00["profit_delta"] > 0
                                              and t00["roi_delta"] is not None and t00["roi_delta"] > 0),
                      profit_without_highest_payout=bool(stats["exclude_top_1"]["removed"]
                                                         and stats["exclude_top_1"]["profit"] > 0))
    return dict(track=TRACK, month=month, state="REVIEW_REQUIRED" if rows else "HOLD",
                monthly=monthly, cumulative=overall, adoption_checks=conditions,
                next_month_decision="requires_supervisor_review", rows=timeline,
                holds=[row for row in timeline if row["state"] == "HOLD"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("ledger", type=Path)
    sub = parser.add_subparsers(dest="action", required=True)
    for action in ("seal-scope", "collect", "revise"):
        command = sub.add_parser(action)
        command.add_argument("formal", type=Path)
        command.add_argument("receipt", type=Path)
        if action != "seal-scope":
            command.add_argument("day")
            command.add_argument("race_id")
        if action == "revise":
            command.add_argument("revision")
            command.add_argument("--supersedes")
    command = sub.add_parser("monthly")
    command.add_argument("month")
    args = parser.parse_args()
    try:
        if args.action == "monthly":
            result = report(args.ledger, args.month)
            raw = json_bytes(result)
            preserve(args.ledger / "reports" / args.month / digest(raw), {"meta.json": raw})
        else:
            track = Track(args.formal, args.ledger, args.receipt)
            if args.action == "seal-scope":
                track.seal_scope()
                result = dict(state="READY", scope=track.scope_id, races=len(track.rows))
            else:
                key = args.day, args.race_id
                if args.action == "collect":
                    result = track.collect(key)
                else:
                    result = track.revise(key, args.revision, args.supersedes)
    except EVIDENCE_ERRORS as error:
        result = dict(state="HOLD", reason=str(error))
        if args.action == "collect" and "track" in locals() and key in track.rows and track.scope.exists():
            path = track.race_path(key)
            if not (path / "prediction").exists() and not (path / "holds").exists():
                preserve(path / "holds", {"meta.json": json_bytes(result)})
        print(json_bytes(result).decode(), end="")
        return 1
    print(json_bytes(result).decode(), end="")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
