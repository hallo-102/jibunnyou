"""P4 historical analysis from the verified P3 handoff and Issue 81 replay code."""
import argparse
import csv
import hashlib
import importlib.util
import json
import re
from collections import defaultdict
from itertools import combinations
from pathlib import Path
from time import perf_counter
from unicodedata import normalize
from zipfile import ZipFile

from openpyxl import load_workbook

CONFIG = json.loads(Path(__file__).with_name("config.json").read_text())
HANDOFF_HASH = "5954f03b6f46d11773664483109d633d7d1e65d6924484b55befb7b7b5d346bb"
Q_HASHES = {
    "Q_108R_V00.csv": "dd6a8dac6292d58821684c9152d736d2b422b92906c337de36e09fef849cb6d3",
    "Q_108R_STRATEGIES.csv": "0c096a0798140bc39a3b366d8e841caee3490305ccb5e1b10393cc3a1242af26",
    "Q_sources.json": "36321d8e40d6bd86a194221370511899561baf6981ade07734fd7429732032ab",
    "validation.py": "938f490513a398fede13ec85f7b30d03921650c60c0cdec748aa183f3bb54df9",
}


def sha(data):
    return hashlib.sha256(data).hexdigest()


def verify(path, expected):
    if sha(path.read_bytes()) != expected:
        raise ValueError(f"SHA-256 mismatch: {path.name}")


def read_sheet(sheet):
    values = sheet.values
    header = next(values)
    return [dict(zip(header, row)) for row in values if any(x is not None for x in row)]


def write_csv(path, rows, fields=None):
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields or list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def race_class(description):
    text = normalize("NFKC", description)
    for label in ("障害", "新馬", "未勝利", "1勝クラス", "2勝クラス", "3勝クラス", "オープン"):
        if label in text:
            return label
    raise ValueError("race class unrecognized")


def load_day(inputs, day):
    pred = load_workbook(inputs / f"{day}_prediction.xlsx", read_only=True, data_only=True)
    result = load_workbook(inputs / f"{day}_with_result.xlsx", read_only=True, data_only=True)
    try:
        slate = {str(r["レースID"]): r for r in read_sheet(pred["買い目_レース別1行"])}
        target, entries, outcomes = (defaultdict(list) for _ in range(3))
        for row in read_sheet(pred["TARGET"]):
            target[str(row["rid_str"])].append(row)
        for row in read_sheet(pred["今走レース情報"]):
            entries[str(row["rid_str"])].append(row)
        sheet = result["確定結果_原本"] if "確定結果_原本" in result else result.active
        for row in read_sheet(sheet):
            outcomes[str(row["レースID"])].append(row)
    finally:
        pred.close()
        result.close()
    return slate, target, entries, outcomes


def freeze_day(day, slate, entries, outcomes):
    frozen = []
    if not outcomes.keys() <= slate.keys():
        raise ValueError("result race absent from pre-race slate")
    for race, saved in sorted(slate.items()):
        info = next((str(r["レース情報"]) for r in outcomes[race] if r.get("レース情報")), "")
        grade = race_class(info or str(saved["レース名"]))
        start = str(saved["発走時刻"] or "")
        if grade not in CONFIG["excluded_classes"] and not re.fullmatch(r"\d\d:\d\d", start):
            raise ValueError("missing scheduled start")
        if entries[race] and not str(saved["コース"]).startswith("障") and race_class(str(entries[race][0]["クラス"])) != grade:
            raise ValueError("class disagreement")
        course = str(saved["コース"] or "")
        frozen.append(dict(day=day, race_id=race, race_class=grade, place=saved["場所"],
                           surface="芝" if "芝" in course else "ダ" if "ダ" in course else "",
                           headcount=saved["頭数"], scheduled_jst=start,
                           saved_grade=saved["ランク(S/A/B)"], filter_status="UNKNOWN",
                           in_scope=grade not in CONFIG["excluded_classes"]))
    return frozen


def ordered_horses(row, target, entries):
    heads = row["headcount"]
    if not target or not entries:
        return [], "saved_prediction_missing"
    horse_numbers = [r["馬番"] for r in target]
    ranks = [r["予想順位"] for r in target]
    entered = [r["馬番"] for r in entries]
    if len(horse_numbers) != heads or len(entered) != heads or len(set(entered)) != heads or set(entered) != set(horse_numbers):
        return [], "pre_start_roster_mismatch"
    if any(type(r) is not int for r in ranks) or sorted(ranks) != list(range(1, heads + 1)) or heads < 5:
        return [], "saved_ai_rank_not_permutation_or_insufficient"
    names = {r["馬番"]: str(r["馬名"]).strip() for r in entries}
    if any(names[r["馬番"]] != str(r["馬名"]).strip() for r in target):
        return [], "saved_horse_identity_mismatch"
    return sorted(horse_numbers, key=dict(zip(horse_numbers, ranks)).get), ""


def get_outcome(rows, target, policy):
    marks, paid, names = {}, {}, {}
    normalize_status = {"競走除外": "除外", "出走取消": "取消", "競走中止": "中止"}
    for row in rows:
        number, finish = row["馬 番"], row["着 順"]
        if number is not None and finish is not None:
            number = int(number)
            if number in marks:
                return None
            finish = str(finish).strip()
            marks[number] = normalize_status.get(finish, finish)
            names[number] = str(row["馬名"]).strip()
        if normalize("NFKC", str(row["払戻種別"])) == "3連複":
            try:
                ticket = policy.combo(normalize("NFKC", str(row["組番"])))
                amount = policy.payout(normalize("NFKC", str(row["払戻金"])))
            except ValueError:
                return None
            if ticket in paid:
                return None
            paid[ticket] = amount
    if names != {r["馬番"]: str(r["馬名"]).strip() for r in target}:
        return None
    return marks, paid


def score_tickets(tickets, outcome, unit, policy):
    if outcome is None:
        return None
    marks, paid = outcome
    check = policy.settle(tickets, marks, paid)
    if check["state"] != "settled":
        return None
    no_start = {h for h in marks if marks[h] in policy.NON_RUNNER}
    detail = []
    for ticket in tickets:
        refund = 100 * unit * bool(no_start.intersection(ticket))
        payout = 0 if refund else paid.get(ticket, 0) * unit
        detail.append(dict(ticket="-".join(map(str, ticket)), units=unit, gross=100 * unit,
                           derived_refund=refund, award_per_100=paid.get(ticket), payout=payout,
                           profit=payout - (100 * unit - refund)))
    for aggregated, key in (("gross", "gross"), ("derived_refund", "refund"),
                            ("payout", "hit"), ("profit", "profit")):
        if sum(r[aggregated] for r in detail) != check[key] * unit:
            raise ValueError("per-ticket settlement differs from Issue 81")
    return detail


def status(method, row, rank_error):
    if method in {"B02", "B03", "B04", "B05"}:
        return "HOLD", "existing_filter_verdict_or_market_timestamp_unavailable"
    if rank_error:
        return "HOLD", rank_error
    if method == "B01" and row["saved_grade"] not in ("S", "A", "B", "-"):
        return "HOLD", "saved_s_verdict_missing"
    if method == "B01" and row["saved_grade"] != "S":
        return "SKIP", "saved_non_s"
    return "BUY", "saved_selection_available"


def analyze(ledger, data, policy):
    decisions, details = [], []
    for row in ledger:
        if not row["in_scope"]:
            continue
        day, race = row["day"], row["race_id"]
        slate, target, entries, outcomes = data[day]
        ordered, rank_error = ordered_horses(row, target[race], entries[race])
        outcome = get_outcome(outcomes[race], target[race], policy) if ordered else None
        for method, heads in CONFIG["box_sizes"].items():
            decision, reason = status(method, row, rank_error)
            for budget, units in CONFIG["units_per_ticket"].items():
                unit = units[str(heads)]
                tickets = list(combinations(sorted(ordered[:heads]), 3)) if decision == "BUY" else []
                gross = len(tickets) * unit * 100
                settlement = score_tickets(tickets, outcome, unit, policy) if tickets else None
                record = dict(row, method=method, budget=budget, decision=decision, reason=reason,
                              points=len(tickets), gross=gross, unused_cap=1000-gross if tickets else None,
                              saved_top5="-".join(map(str, ordered[:5])),
                              official_settlement="HOLD" if tickets else "N/A",
                              official_hold_reason="official_refund_unverified" if tickets else "",
                              reference_settlement="derived_refund" if settlement else "HOLD" if tickets else "N/A",
                              refund=None, net=None, payout=None, profit=None)
                for item in settlement or []:
                    details.append(dict(day=day, race_id=race, method=method, budget=budget,
                                        official_refund_status="UNKNOWN", **item))
                if settlement:
                    refund = sum(t["derived_refund"] for t in settlement)
                    payout = sum(t["payout"] for t in settlement)
                    record.update(refund=refund, net=gross-refund, payout=payout,
                                  profit=payout-(gross-refund))
                decisions.append(record)
    return decisions, details


def ratio(top, bottom):
    return round(top / bottom, 6) if bottom else None


def summarize(rows):
    buys = [r for r in rows if r["decision"] == "BUY"]
    settled = sorted((r for r in buys if r["profit"] is not None),
                     key=lambda r: (r["day"], r["scheduled_jst"], r["race_id"]))
    hold = sum(r["decision"] == "HOLD" for r in rows)
    eligible = [r for r in settled if r["net"]]
    running = peak = dd = streak = longest = 0
    for r in settled:
        running += r["profit"]
        peak = max(peak, running)
        dd = max(dd, peak - running)
        if r["net"]:
            streak = 0 if r["payout"] else streak + 1
            longest = max(longest, streak)
    prizes = sorted((r for r in settled if r["payout"]),
                    key=lambda r: (-r["payout"], r["day"], r["scheduled_jst"], r["race_id"]))
    payout = sum(r["payout"] for r in settled)
    net = sum(r["net"] for r in settled)
    skips = len(rows) - len(buys) - hold
    return dict(target_r=len(rows), decision_evaluable_r=len(rows)-hold, buy_r=len(buys),
                skip_r=skips, hold_r=hold, buy_rate_pct=ratio(100*len(buys), len(rows)),
                points=sum(r["points"] for r in buys), gross_planned=sum(r["gross"] for r in buys),
                confirmed_settlement_r=0, reference_settlement_r=len(settled),
                official_refund_hold_r=len(buys),
                reference_gross=sum(r["gross"] for r in settled) if settled else None,
                reference_refund=sum(r["refund"] for r in settled) if settled else None,
                reference_net=net if settled else None, reference_payout=payout if settled else None,
                reference_profit=running if settled else None,
                reference_roi_pct=ratio(100*payout, net),
                reference_profit_per_target_r=ratio(running, len(rows)) if settled else None,
                reference_profit_per_settled_buy_r=ratio(running, len(settled)),
                reference_budget_net_return_pct=ratio(100*running, 1000*len(settled)),
                reference_hits=len(prizes) if settled else None,
                reference_hit_rate_pct=ratio(100*len(prizes), len(eligible)),
                reference_dd_scheduled=dd if settled else None,
                reference_max_losing_streak_scheduled=longest if settled else None,
                reference_profit_without_top1=running-sum(r["profit"] for r in prizes[:1]) if settled else None,
                reference_profit_without_top3=running-sum(r["profit"] for r in prizes[:3]) if settled else None,
                reference_top_payout_share_pct=ratio(100*prizes[0]["payout"], payout) if prizes else None)


def summarize_by(rows, axes):
    groups = defaultdict(list)
    for row in rows:
        for axis in axes:
            value = row[axis] if axis != "all" else "all"
            if axis == "saved_grade":
                value = "S" if value == "S" else "non-S" if value in ("A", "B", "-") else "UNKNOWN"
            groups[(axis, str(value), row["method"], row["budget"])].append(row)
    return [dict(axis=a, value=v, method=m, budget=b, **summarize(group))
            for (a, v, m, b), group in sorted(groups.items())]


def exclusion_impact(ledger, data, p2):
    groups = defaultdict(list)
    for row in p2:
        groups[(row["date"].replace("-", ""), row["race_id"], row["method"], int(row["k"]))].append(row)
    output = []
    for row in ledger:
        if not row["in_scope"]:
            continue
        day, race = row["day"], row["race_id"]
        _, target, entries, _ = data[day]
        ordered, error = ordered_horses(row, target[race], entries[race])
        for method in ("P2-00", "P2-02"):
            for k in (1, 2, 3):
                source = groups[(day, race, method, k)]
                top5 = set(ordered[:5])
                chosen = {int(r["horse_number"]) for r in source if r["excluded"] == "True"}
                if chosen - set(ordered) and not error:
                    raise ValueError("P2 exclusions outside saved roster")
                hold = error or not source or any(r["race_hold"] for r in source)
                count = len(list(combinations(top5 - chosen, 3))) if not hold else None
                output.append(dict(day=day, race_id=race, method=method, k=k, hold=bool(hold),
                                   top5_changed=bool(top5 & chosen) if not hold else None,
                                   points_decreased=count < 10 if not hold else None,
                                   tickets_identical=count == 10 if not hold else None,
                                   direct_saving_yen_A=100*(10-count) if not hold else None,
                                   top5_external_only=bool(chosen) and count == 10 if not hold else None))
    return output


def read_archives(inputs, handoff):
    extracted = {}
    aliases = ["p2.zip", "p3-4.zip", "p3-3.zip"]
    for archive, alias in zip(handoff["archives"], aliases, strict=True):
        path = inputs / alias
        verify(path, archive["sha"])
        with ZipFile(path) as z:
            checks = {r["file"]: r for r in handoff["outputs"] if r["save_to"] == archive["file"]}
            if set(z.namelist()) != set(checks):
                raise ValueError(f"archive members differ: {alias}")
            for name, row in checks.items():
                payload = z.read(name)
                if sha(payload) != row["sha256"] or len(payload) != row["bytes"]:
                    raise ValueError(f"archive member mismatch: {name}")
                extracted[name] = payload
    return extracted


def overlap(inputs, ledger, archived):
    q00 = list(csv.DictReader((inputs / "Q_108R_V00.csv").open()))
    strategies = list(csv.DictReader((inputs / "Q_108R_STRATEGIES.csv").open()))
    key = lambda r: (r["day"], r["race_id"])
    keys = {key(r) for r in q00}
    if len(q00) != 108 or len(keys) != 108 or len(strategies) != 756 or {key(r) for r in strategies} != keys:
        raise ValueError("Issue 81 key coverage mismatch")
    discovery = {(r["day"], r["race_id"]) for r in ledger if r["in_scope"]}
    reference = {("20261129", r["race_id"]) for r in csv.DictReader(
        archived["p3_reference_20261129_races.csv"].decode().splitlines())}
    return [dict(scope=scope, identifiable_r=len(rows), q108_overlap_r=len(rows & keys),
                 overlap_keys=sorted(rows & keys)) for scope, rows in
            (("discovery_formal_classes", discovery), ("nov29_p3_saved_coverage", reference))]


def main():
    started = perf_counter()
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("inputs", "public", "private"):
        parser.add_argument(arg, type=Path)
    args = parser.parse_args()
    inputs, public, private = args.inputs, args.public, args.private
    verify(inputs / "handoff.json", HANDOFF_HASH)
    handoff = json.loads((inputs / "handoff.json").read_text())
    for name, digest in Q_HASHES.items():
        verify(inputs / name, digest)
    input_status = []
    for entry in handoff["inputs"]:
        path = inputs / entry["file"]
        if path.exists():
            verify(path, entry["sha256"])
        input_status.append(dict(entry, verified_p4=path.exists()))
    archived = read_archives(inputs, handoff)
    spec = importlib.util.spec_from_file_location("issue81_validation", inputs / "validation.py")
    policy = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(policy)
    data = {day: load_day(inputs, day) for day in CONFIG["discovery_days"]}
    ledger = [r for day, (slate, _, entries, outcomes) in data.items()
              for r in freeze_day(day, slate, entries, outcomes)]
    write_csv(private / "fixed_race_ledger.csv", ledger)
    ledger_hash = sha((private / "fixed_race_ledger.csv").read_bytes())
    decisions, tickets = analyze(ledger, data, policy)
    for budget in ("A", "B"):
        sets = [{r["race_id"] for r in decisions if r["method"] == m and r["budget"] == budget
                 and r["decision"] == "BUY"} for m in ("B03", "B04", "B05")]
        if not sets[0] == sets[1] == sets[2]:
            raise ValueError("point comparison race sets differ")
    p2 = list(csv.DictReader(archived["p2_horse_decisions_rebuilt.csv"].decode().splitlines()))
    impact = exclusion_impact(ledger, data, p2)
    write_csv(private / "race_decisions.csv", decisions)
    write_csv(private / "tickets_reference.csv", tickets)
    write_csv(private / "p2_top5_impact.csv", impact)
    summaries = summarize_by(decisions, ("all", "day", "race_class", "place", "surface", "headcount",
                                         "saved_grade", "filter_status"))
    write_csv(public / "profit_comparison.csv", [r for r in summaries if r["axis"] == "all"])
    write_csv(public / "strata.csv", [r for r in summaries if r["axis"] != "all"])
    write_csv(public / "high_payout_dependence.csv", [{k: v for k, v in r.items() if k in
              ("method", "budget", "reference_profit", "reference_settlement_r") or
              k.startswith(("reference_profit_without", "reference_top_payout"))}
              for r in summaries if r["axis"] == "all"])
    budget_rows = []
    for budget, units in CONFIG["units_per_ticket"].items():
        for method in ("B03", "B04", "B05"):
            heads = CONFIG["box_sizes"][method]
            points = len(list(combinations(range(heads), 3)))
            gross = points * units[str(heads)] * 100
            budget_rows.append(dict(budget=budget, method=method, heads=heads, points=points,
                                    stake_per_ticket=100*units[str(heads)], gross_per_race=gross,
                                    unused_cap_per_race=1000-gross, gross_saving_vs_B03=1000-gross,
                                    settlement_status="HOLD"))
    write_csv(public / "point_cost_comparison.csv", budget_rows)
    impact_summary = []
    for method, k in sorted({(r["method"], r["k"]) for r in impact}):
        group = [r for r in impact if (r["method"], r["k"]) == (method, k)]
        impact_summary.append(dict(method=method, k=k, target_r=len(group),
                                  hold_r=sum(r["hold"] for r in group),
                                  **{field: sum(r[field] or 0 for r in group) for field in
                                     ("top5_changed", "points_decreased", "tickets_identical",
                                      "direct_saving_yen_A", "top5_external_only")}))
    write_csv(public / "exclusion_impact.csv", impact_summary)
    overlap_results = overlap(inputs, ledger, archived)
    write_csv(public / "overlap_108r.csv", [{k: v for k, v in r.items() if k != "overlap_keys"}
                                           for r in overlap_results])
    private_manifest = dict(inputs=input_status, handoff_manifest_sha256=HANDOFF_HASH,
                            archive_and_member_checks="all matched", archives=handoff["archives"],
                            fixed_race_ledger_sha256=ledger_hash, overlap_108r=overlap_results,
                            elapsed_seconds=round(perf_counter()-started, 3),
                            private_files={p.name: sha(p.read_bytes()) for p in private.glob("*.csv")})
    (private / "input_and_handoff.json").write_text(json.dumps(private_manifest, ensure_ascii=False, indent=2)+"\n")


if __name__ == "__main__":
    main()
