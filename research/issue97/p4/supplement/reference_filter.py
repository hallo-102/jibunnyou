"""Archived-market reference for logic 1, with no assumed observation clock."""
import csv
import sys
import unicodedata
import zipfile
from collections import defaultdict
from decimal import Decimal, InvalidOperation
from pathlib import Path

import run as previous
from supplement import CASH, SUBSETS, derive, integer_fields, key, read_csv

P3_SHA = "13a3da952f9df1f39e566356d92172e6c407773069eb74a1ff8cbea9612ce0eb"
ODDS_SHA = {"20261205": "ea07eb44cf54b12a59db410a41dfbcffda7e99d0014d8e23250a2dcd478f1487"}
FILTER = {"B02": ("B00", 5), "B03": ("B01", 5),
          "B04": ("B01", 4), "B05": ("B01", 3)}


def name(value):
    return "".join(unicodedata.normalize("NFKC", value).split())


def load_market(path, day):
    if previous.sha(path.read_bytes()) != ODDS_SHA[day]:
        raise ValueError("Archived odds SHA mismatch")
    by_race = defaultdict(dict)
    invalid = set()
    with path.open(encoding="utf-8-sig", newline="") as data:
        for row in csv.DictReader(data):
            if row["date"] != day:
                raise ValueError("Archived odds date mismatch")
            if row["bet_type"] != "単勝":
                continue
            race = row["racecourse"], int(row["race"].removesuffix("R"))
            horse = int(row["combination"])
            try:
                odds = Decimal(row["odds"])
                if not odds.is_finite() or odds <= 0:
                    raise InvalidOperation
            except InvalidOperation:
                invalid.add(race)
                continue
            entry = name(row["name"]), odds
            if horse in by_race[race] and by_race[race][horse] != entry:
                invalid.add(race)
            by_race[race][horse] = entry
    return by_race, invalid


def evaluate(row, rosters, markets):
    day, race = row["day"], row["race_id"]
    if row["decision"] == "HOLD":
        return "HOLD", row["reason"], None
    if day not in markets:
        return "HOLD", "archived_market_not_recovered", None
    race_key = row["place"], int(race[-2:])
    market, invalid = markets[day]
    prices = market[race_key]
    roster = rosters[day, race]
    if (race_key in invalid or len(roster) != int(row["headcount"]) or not roster
            or {horse: entry[0] for horse, entry in prices.items()}
            != {horse: entry[0] for horse, entry in roster.items()}):
        return "HOLD", "archived_market_roster_or_price_mismatch", None
    top5 = tuple(map(int, row["saved_top5"].split("-")))
    ranks = {horse: entry[1] for horse, entry in roster.items()}
    if sorted(ranks.values()) != list(range(1, len(roster) + 1)) or tuple(
            sorted(ranks, key=ranks.get)[:5]) != top5:
        return "HOLD", "p3_saved_ai_rank_mismatch", None
    values = [entry[1] for entry in prices.values()]
    outside_top5 = [price for horse, (_, price) in prices.items() if horse not in top5]
    intervals = [(1 + sum(v < p for v in values), sum(v <= p for v in values))
                 for p in outside_top5]
    if any(lo <= 5 < hi for lo, hi in intervals):
        return "HOLD", "market_tie_crosses_rank_5", None
    count = sum(hi <= 5 for _, hi in intervals)
    return ("SKIP" if count >= 2 else "BUY"), "archive_logic_1_only", count


def main(root):
    p3 = root / "p3.zip"
    if previous.sha(p3.read_bytes()) != P3_SHA:
        raise ValueError("P3 archive SHA mismatch")
    rosters = defaultdict(dict)
    with zipfile.ZipFile(p3) as archive:
        for row in read_csv(archive, "p3_exploration_horses.csv"):
            if row["method"] == "fixed1" and row["ai_rank"]:
                race = row["date"].replace("-", ""), row["race_id"]
                horse = int(row["horse_number"])
                if horse in rosters[race]:
                    raise ValueError("Duplicate P3 roster entry")
                rosters[race][horse] = name(row["horse_name"]), int(row["ai_rank"])
    markets = {"20261205": load_market(root / "1205_odds.csv", "20261205")}
    private = root / "private"
    with (private / "race_decisions.csv").open() as source:
        races = {key(r): integer_fields(r, ("points", "gross", "unused_cap", "refund",
                                            "net", "payout", "profit"))
                 for r in csv.DictReader(source)}
    tickets = defaultdict(list)
    with (private / "tickets_reference.csv").open() as source:
        for row in csv.DictReader(source):
            if row["method"] in ("B00", "B01"):
                tickets[key(row)].append(integer_fields(row, (*CASH, "units")))
    verdicts = {(r["day"], r["race_id"]): evaluate(r, rosters, markets)
                for r in races.values() if r["method"] == "B00" and r["budget"] == "A"}
    evidence = [dict(day=day, race_id=race, official_production_decision="unverified",
                     individual_market_observation_time="", historical_reference_verdict=verdict,
                     historical_reference_reason=reason, disagreement_count=count)
                for (day, race), (verdict, reason, count) in verdicts.items()]
    previous.write_csv(private / "filter_evidence.csv", evidence)
    decisions, detail, controls = [], [], []
    for (day, race), (verdict, reason, _) in verdicts.items():
        for budget in ("A", "B"):
            if verdict != "HOLD":
                controls.extend(races[day, race, base, budget] for base in ("B00", "B01", *SUBSETS))
            for method, (base, heads) in FILTER.items():
                row = races[day, race, base, budget]
                decision = row["decision"] if verdict == "BUY" else verdict
                if decision == "BUY":
                    units = previous.CONFIG["units_per_ticket"][budget][str(heads)]
                    result, bets = derive(row, tickets[key(row)], heads, units, method)
                    detail.extend(bets)
                else:
                    result = dict(row, method=method, decision=decision, points=0, gross=0,
                                  unused_cap=None, official_settlement="N/A", official_hold_reason="",
                                  reference_settlement="N/A", refund=None, net=None, payout=None, profit=None)
                if verdict != "BUY":
                    result["reason"] = reason
                decisions.append(result)
    previous.write_csv(private / "filter_reference_races.csv", decisions)
    if detail:
        previous.write_csv(private / "filter_reference_tickets.csv", detail)
    public = root / "public"
    for filename, cohort in (
        ("filter_reference_full_coverage.csv", decisions),
        ("filter_reference_matched_coverage.csv", controls + [
            r for r in decisions if verdicts[r["day"], r["race_id"]][0] != "HOLD"]),
    ):
        previous.write_csv(public / filename, previous.summarize_by(cohort, ["all"]))
    print(f"Historical reference with archived market: "
          f"{sum(v[0] != 'HOLD' for v in verdicts.values())}/{len(verdicts)} races.")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
