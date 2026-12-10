"""Compare fixed BOX subsets using the SHA-verified P4 ticket archive."""
import csv
import itertools
import json
import sys
import time
import zipfile
from collections import defaultdict
from pathlib import Path

import run as previous

PRIOR_SHA = "1700fbe8550ca87fb4e85726365a6f416cb89cd6cdfcbdeff42add65d9b66953"
SUBSETS = {"B06": ("B00", 4), "B07": ("B00", 3),
           "B08": ("B01", 4), "B09": ("B01", 3)}
CASH = ("gross", "derived_refund", "payout", "profit")


def read_csv(archive, name):
    return list(csv.DictReader(archive.read(name).decode().splitlines()))


def integer_fields(row, names):
    return {**row, **{name: int(row[name]) if row[name] else None for name in names}}


def key(row):
    return row["day"], row["race_id"], row["method"], row["budget"]


def derive(row, source_tickets, heads, units, method):
    ordered = list(map(int, row["saved_top5"].split("-"))) if row["decision"] == "BUY" else []
    tickets = {"-".join(map(str, bet)) for bet in itertools.combinations(sorted(ordered[:heads]), 3)}
    selected = [dict(ticket, method=method, units=units,
                     **{name: ticket[name] * units for name in CASH})
                for ticket in source_tickets if ticket["ticket"] in tickets]
    if {ticket["ticket"] for ticket in selected} != tickets or len(selected) != len(tickets):
        raise ValueError(f"Incomplete or duplicate saved BOX for {key(row)}")
    if not selected:
        return dict(row, method=method), selected
    gross, refund, payout, profit = (sum(t[name] for t in selected) for name in CASH)
    return dict(row, method=method, points=len(selected), gross=gross, unused_cap=1000-gross,
                refund=refund, net=gross-refund, payout=payout, profit=profit), selected


def main(archive_path, baseline_path, public, private):
    started = time.perf_counter()
    if previous.sha(archive_path.read_bytes()) != PRIOR_SHA:
        raise ValueError("Previous P4 archive SHA mismatch")
    with zipfile.ZipFile(archive_path) as archive:
        provenance = json.loads(archive.read("input_and_handoff.json"))
        for filename, expected in provenance["private_files"].items():
            if previous.sha(archive.read(filename)) != expected:
                raise ValueError(f"Archive member SHA mismatch: {filename}")
        races = [r for r in read_csv(archive, "fixed_race_ledger.csv") if r["in_scope"] == "True"]
        decisions = [integer_fields(r, ("points", "gross", "unused_cap", "refund",
                                        "net", "payout", "profit"))
                     for r in read_csv(archive, "race_decisions.csv")]
        tickets = [integer_fields(r, (*CASH, "units"))
                   for r in read_csv(archive, "tickets_reference.csv")]
    scoped = {(row["day"], row["race_id"]) for row in races}
    groups = defaultdict(list)
    for row in tickets:
        groups[key(row)].append(row)
    if len(scoped) != 41 or len(decisions) != 492 or len({key(r) for r in decisions}) != 492:
        raise ValueError("Saved race scope or method coverage mismatch")
    for method, expected in (("B00", 39), ("B01", 10)):
        for budget in ("A", "B"):
            cohort = [r for r in decisions if (r["method"], r["budget"]) == (method, budget)]
            if {(r["day"], r["race_id"]) for r in cohort} != scoped or sum(
                    r["decision"] == "BUY" for r in cohort) != expected:
                raise ValueError("Saved purchase cohort mismatch")
    saved_decisions = tuple(decisions)
    for method, (baseline, heads) in SUBSETS.items():
        for row in saved_decisions:
            if row["method"] != baseline:
                continue
            base = [t for t in groups[key(row)] if t["units"] == 1]
            units = previous.CONFIG["units_per_ticket"][row["budget"]][str(heads)]
            result, detail = derive(row, base, heads, units, method)
            decisions.append(result)
            tickets.extend(detail)

    comparisons = previous.summarize_by(decisions, ["all", "day"])
    overall = [row for row in comparisons if row["axis"] == "all"]
    baseline = list(csv.DictReader(baseline_path.read_text().splitlines()))
    for row in overall:
        old = next((r for r in baseline if (r["method"], r["budget"]) ==
                    (row["method"], row["budget"])), None)
        if old and any((str(v) if v is not None else "") != old[k]
                       for k, v in row.items() if k in old):
            raise ValueError(f"Saved aggregate mismatch: {row['method']} {row['budget']}")
    for budget in ("A", "B"):
        previous.write_csv(public / f"comparison_{budget}.csv",
                           [r for r in overall if r["budget"] == budget])
    previous.write_csv(public / "daily.csv", [r for r in comparisons if r["axis"] == "day"])
    by_method = {(r["method"], r["budget"]): r for r in overall}
    pairs = [("B00", "B01", "saved_s_selection")] + [
        (baseline, method, "box_size") for method, (baseline, _) in SUBSETS.items()]
    delta = []
    metrics = ("buy_r", "buy_rate_pct", "points", "reference_net", "reference_payout",
               "reference_profit", "reference_roi_pct", "reference_hits",
               "reference_dd_scheduled", "reference_profit_without_top1",
               "reference_profit_without_top3")
    for before, after, effect in pairs:
        for budget in ("A", "B"):
            a, b = by_method[before, budget], by_method[after, budget]
            delta.append(dict(effect=effect, before=before, after=after, budget=budget,
                              **{k: round(b[k]-a[k], 6) for k in metrics}))
    for method in ("B00", "B01", *SUBSETS):
        a, b = by_method[method, "A"], by_method[method, "B"]
        delta.append(dict(effect="stake_allocation", before=method, after=method, budget="B-A",
                          **{k: round(b[k]-a[k], 6) for k in metrics}))
    previous.write_csv(public / "effect_deltas.csv", delta)
    previous.write_csv(private / "race_decisions.csv", decisions)
    previous.write_csv(private / "tickets_reference.csv", tickets)
    previous.write_csv(private / "holds.csv", [r for r in decisions if r["decision"] == "HOLD"])
    official = [dict(day=r["day"], race_id=r["race_id"], official_refund="UNKNOWN",
                     reference_basis="prior_verified_P4_derived_ticket_settlement",
                     source_status="official_race_level_original_not_recovered",
                     prior_issue81_report="") for r in races]
    official.append(dict(day="20261205", race_id="202606050108", official_refund="UNKNOWN",
                         reference_basis="outside_formal_class_obstacle",
                         source_status="official_direct_route_HTTP_403",
                         prior_issue81_report="horse_4_excluded_and_refunded"))
    previous.write_csv(private / "official_refund_evidence.csv", official)
    elapsed = time.perf_counter() - started
    print(f"Processed {len(decisions)} decisions and {len(tickets)} tickets in {elapsed:.6f} seconds.")


if __name__ == "__main__":
    main(*map(Path, sys.argv[1:]))
