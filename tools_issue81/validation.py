"""Local, virtual-only snapshot, decision and settlement primitives."""
import csv
import hashlib
import io
import json
import os
import re
import tempfile
from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from bisect import bisect_left
from itertools import combinations
from pathlib import Path

STRATEGIES = {"T00": "V00", "T01": "V01", "T02": "V01", "T03": "V01",
              "F01": "V01", "F02": "V01", "F03": "V01"}
MILESTONES = (30, 100, 300)
FEATURE_COMMIT = "9051a5fcadc5a454b5edfa04594696fe762c6a8a"
# Historical production model registry entries selected by Issue #80.
MODELS = {
    "V00": ("best_feature_weights_20260730",
            "2fdaf28273c2f2bbcb0052a09227f4be6d32a7e4817121df168613995cc66f32",
            "6606ea4fa469e03ecc7a0000d031a914ca4ab10de04dfa132f0ba7d33ab70a3e"),
    "V01": ("best_feature_weights_20260817",
            "bb086384eb58c5abae6ef7104de94e83005c318b3be3900ef5c4df15fca1020d",
            "8325f5c0748aa49076631b02424f2104a7924d0b39a4148d4703f687a937a789"),
}
NON_RUNNER = {"取消", "除外"}
OTHER_STATUS = {"中止", "失格"}


def read_csv(path):
    with path.open(encoding="utf-8-sig", newline="") as stream:
        return list(csv.DictReader(stream))


def combo(value):
    numbers = tuple(sorted(map(int, value.split("-"))))
    if len(numbers) != 3 or len(set(numbers)) != 3 or numbers[0] < 1:
        raise ValueError(f"invalid trio: {value}")
    return numbers


def payout(value):
    if not re.fullmatch(r"[0-9,]+円?", value):
        raise ValueError(f"invalid payout: {value}")
    return int(value.removesuffix("円").replace(",", ""))


def csv_bytes(rows, fields=None):
    stream = io.StringIO()
    writer = csv.DictWriter(stream, fieldnames=fields if fields is not None else list(rows[0]))
    writer.writeheader()
    writer.writerows(rows)
    return stream.getvalue().encode("utf-8")


def digest(data):
    return hashlib.sha256(data).hexdigest()


def json_bytes(data):
    return (json.dumps(data, ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode()


def preserve(folder, files, deadline=None):
    """Publish a complete immutable bundle on the local filesystem."""
    hashes = {name: digest(data) for name, data in files.items()}
    files = {**files, "manifest.json": json_bytes(hashes)}
    folder.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=folder.parent) as staging:
        staged = Path(staging) / "bundle"
        staged.mkdir()
        for name, data in files.items():
            with (staged / name).open("wb") as stream:
                stream.write(data)
                stream.flush()
                os.fsync(stream.fileno())
        if deadline is not None and datetime.now(timezone.utc) >= datetime.fromisoformat(deadline):
            raise ValueError("publication deadline reached")
        try:
            staged.rename(folder)
        except OSError:
            if not folder.is_dir():
                raise
            if set(p.name for p in folder.iterdir()) != set(files) or any(
                (folder / name).read_bytes() != data for name, data in files.items()
            ):
                raise ValueError(f"conflicting immutable bundle: {folder}")
    return hashes


def consistent_odds(horses):
    try:
        odds = [(h["pre_popularity"], Decimal(str(h.get("pre_win_odds")))) for h in horses]
        if any(not price.is_finite() or price < 1 for _, price in odds):
            return False
    except InvalidOperation:
        return False
    top = [price for rank, price in odds if rank <= 5]
    tail = [price for rank, price in odds if rank > 5]
    return (len(top) == 5 and (not tail or max(top) < min(tail))
            and all(left <= right for rank, left in odds for other, right in odds if rank < other))


def decision(strategy, horses, grade, eligible=True, observed=True):
    ordered = sorted(horses, key=lambda horse: horse["selection_rank"])
    top = [horse["horse_no"] for horse in ordered[:5]]
    popularity = [horse["pre_popularity"] for horse in ordered]
    missing = any(rank is None or not 1 <= rank <= len(horses) for rank in popularity)
    ties = {rank for rank, count in Counter(popularity).items() if count > 1}
    mode = strategy if strategy.startswith("F") else "F01"
    mismatch = None if missing else sum(
        horse["pre_popularity"] <= 5 and horse["selection_rank"] >= 6 for horse in ordered
    )
    if not eligible:
        status, reason = "SKIP", "excluded_race"
    elif len(top) < 5 or len({h["horse_no"] for h in ordered}) != len(ordered) or [
        h["selection_rank"] for h in ordered
    ] != list(range(1, len(ordered) + 1)):
        status, reason = "HOLD", "incomplete_selection"
    elif strategy in {"T02", "T03", "F01", "F02", "F03"} and grade != "S":
        status, reason = "SKIP", "not_s_rank"
    elif strategy != "T02" and (
        not observed or missing or (mode == "F01" and ties)
        or (mode == "F03" and (any(rank <= 5 for rank in ties) or not consistent_odds(ordered)))
    ):
        status, reason = "HOLD", "popularity_unavailable_or_ambiguous"
    elif strategy != "T02" and mismatch > 1:
        status, reason = "SKIP", "mismatch_gt_one"
    else:
        status, reason = "BUY", "qualified"
    tickets = list(combinations(sorted(top), 3)) if status == "BUY" else []
    return dict(strategy_id=strategy, model_id=STRATEGIES[strategy], race_rank=grade,
                mismatch_count=mismatch, popularity_quality="unknown_time" if not observed else
                "missing" if missing else "duplicate" if ties else "valid",
                decision=status, reason=reason, top5_horses="-".join(map(str, top)),
                ticket_combinations=";".join("-".join(map(str, t)) for t in tickets),
                ticket_unit_yen=100, gross_stake_yen=len(tickets) * 100, is_virtual=True)


def winning_trios(finishes):
    """Use competition ranking to include every tie at the third-place boundary."""
    ranked = {horse: int(place) for horse, place in finishes.items() if place.isdecimal()}
    if len(ranked) < 3 or any(place < 1 for place in ranked.values()):
        return None
    ordered = sorted(ranked.values())
    if any(place != bisect_left(ordered, place) + 1 for place in ordered):
        return None
    cutoff = ordered[2]
    required = {horse for horse, place in ranked.items() if place < cutoff}
    boundary = {horse for horse, place in ranked.items() if place == cutoff}
    return {tuple(sorted(required.union(group))) for group in combinations(boundary, 3 - len(required))}


def settle(tickets, finishes, payouts, *, race_state="completed", full_refund_confirmed=False,
           official_refunds=None):
    if len(set(tickets)) != len(tickets):
        raise ValueError("duplicate purchased ticket")
    gross = len(tickets) * 100
    if race_state in {"cancelled", "not_held"} and full_refund_confirmed:
        return dict(state="settled", gross=gross, refund=gross, hit=0, profit=0,
                    refund_source="official")
    if race_state != "completed" or not finishes:
        return dict(state="unsettled", reason="race_result_unavailable", gross=gross)
    if any(not mark.isdecimal() and mark not in NON_RUNNER | OTHER_STATUS for mark in finishes.values()):
        return dict(state="unsettled", reason="unknown_finish_status", gross=gross)
    expected = winning_trios(finishes)
    if not expected or set(payouts) != expected or any(amount <= 0 for amount in payouts.values()):
        return dict(state="unsettled", reason="incomplete_winning_payouts", gross=gross)
    if not {horse for ticket in tickets for horse in ticket} <= finishes.keys():
        return dict(state="unsettled", reason="missing_ticket_horse", gross=gross)
    derived = {ticket for ticket in tickets if any(finishes[h] in NON_RUNNER for h in ticket)}
    if official_refunds is not None and (set(official_refunds) & payouts.keys() or not derived <= official_refunds.keys()):
        return dict(state="unsettled", reason="conflicting_official_refund", gross=gross)
    refunds = derived if official_refunds is None else set(tickets) & set(official_refunds)
    refund = len(refunds) * 100
    hit = sum(payouts.get(ticket, 0) for ticket in tickets if ticket not in refunds)
    return dict(state="settled", gross=gross, refund=refund, hit=hit, profit=hit + refund - gross,
                refund_source="derived_refund" if official_refunds is None else "official")


def summarize(rows):
    gross = refund = hit = balance = peak = drawdown = settled = 0
    losing = longest = unsettled_gross = 0
    ordered = sorted(rows, key=lambda r: (r["day"], r["start"], r["race_id"]))
    for row in ordered:
        if row["state"] != "settled":
            unsettled_gross += row["gross"]
            losing = 0
            continue
        if row["gross"] > row["refund"]:
            losing = losing + 1 if row["profit"] < 0 else 0
            longest = max(longest, losing)
        gross += row["gross"]
        refund += row["refund"]
        hit += row["hit"]
        balance += row["profit"]
        peak = max(peak, balance)
        drawdown = max(drawdown, peak - balance)
        settled += 1
    ranked = sorted((row for row in ordered if row["state"] == "settled" and row["hit"] > 0),
                    key=lambda row: -row["hit"])
    sensitivity = {}
    for end in (1, 3):
        removed = ranked[:end]
        stake = gross - refund - sum(row["gross"] - row["refund"] for row in removed)
        amount = hit - sum(row["hit"] for row in removed)
        sensitivity[f"exclude_top_{end}"] = dict(
            removed=[dict(day=row["day"], race_id=row["race_id"]) for row in removed],
            net_stake=stake, hit=amount, profit=amount - stake, net_roi=amount / stake if stake else None)
    return dict(purchases=len(rows), settled=settled, unsettled=len(rows) - settled,
                provisional=settled != len(rows), max_losing_streak=longest, **sensitivity,
                gross=gross, settled_gross=gross, unsettled_gross=unsettled_gross,
                total_gross=gross + unsettled_gross, refund=refund, hit=hit, profit=balance, max_drawdown=drawdown,
                net_stake=gross - refund,
                net_roi=hit / (gross - refund) if gross > refund else None,
                gross_roi=(hit + refund) / gross if gross else None,
                milestones=[count for count in MILESTONES if settled >= count])


def verify_pre_times(generated, observed, decision_at, fixed_at, start):
    stamps = [datetime.fromisoformat(value) for value in
              (generated, observed, decision_at, fixed_at, start)]
    if any(value.utcoffset() is None for value in stamps):
        raise ValueError("explicit timezone required")
    generated, observed, decision_at, fixed_at, start = stamps
    if not (max(generated, observed) <= decision_at <= fixed_at < start):
        raise ValueError("invalid pre-race timestamps")
