"""Run the eight-day historical acceptance against the Step D extracts."""
import argparse
import hashlib
import json
from collections import Counter, defaultdict
from itertools import combinations
from pathlib import Path

from .replay import replay
from .validation import STRATEGIES, combo, decision, digest, payout, read_csv as rows, settle, summarize, winning_trios

DAYS = tuple(f"202611{day}" for day in (14, 15, 21, 22, 23, 28, 29, 30))
PILOT_EXCLUSIONS = {("20261115", "202608050410"), ("20261129", "202605050812"),
                    ("20261129", "202608050812")}


def key(row):
    return row["day"], row["race_id"]


def result_inputs(folder):
    marks, awards = defaultdict(dict), defaultdict(dict)
    finishes, payouts = rows(folder / "finishes.csv"), rows(folder / "payouts.csv")
    for row in finishes:
        horse = int(row["horse_no"])
        if horse in marks[key(row)]:
            raise ValueError(f"duplicate finish: {key(row)}, {horse}")
        marks[key(row)][horse] = row["finish"]
    for row in payouts:
        if row["bet_type"] == "3連複":
            ticket = combo(row["combo"])
            if ticket in awards[key(row)]:
                raise ValueError(f"duplicate payout: {key(row)}, {ticket}")
            awards[key(row)][ticket] = payout(row["payout"])
    return marks, awards


def verify_workbook(path, provenance):
    if hashlib.md5(path.read_bytes()).hexdigest() != provenance["md5"]:
        raise ValueError(f"workbook differs from source manifest: {path.name}")


def verify_dead_heats(folder, manifest, marks, awards):
    import openpyxl

    checks = []
    for (day, race), finishes in marks.items():
        places = Counter(v for v in finishes.values() if v.isdecimal())
        ties = sorted(int(place) for place, count in places.items() if count > 1)
        if not ties or min(ties) > 3:
            continue
        report = dict(day=day, race_id=race, tied_places=ties, status="unsettled")
        checks.append(report)
        path = folder / f"{day}_result.xlsx"
        if not path.is_file():
            awards[day, race] = {}
            continue
        verify_workbook(path, manifest[day]["result"])
        workbook = openpyxl.load_workbook(path, read_only=True, data_only=True)
        try:
            data = workbook["確定結果_原本"].values
            header = next(data)
            fields = [header.index(h) for h in ("レースID", "着 順", "馬 番", "払戻種別", "組番", "払戻金")]
            result, trio = {}, {}
            for row in data:
                rid, finish, horse, bet_type, combination, amount = [row[i] for i in fields]
                if str(rid) != race:
                    continue
                if horse is not None:
                    result[int(horse)] = str(finish)
                if bet_type == "3連複":
                    ticket = combo(str(combination))
                    if ticket in trio:
                        raise ValueError(f"duplicate original payout: {day}/{race}")
                    trio[ticket] = payout(str(amount))
        finally:
            workbook.close()
        if result != finishes or set(trio) != winning_trios(finishes) or any(amount <= 0 for amount in trio.values()):
            awards[day, race] = {}
            continue
        report.update(status="source_verified", reextracted=trio != awards[day, race],
                      payouts=[dict(combo=list(k), amount=v) for k, v in sorted(trio.items())],
                      drive_file_id=manifest[day]["result"]["file_id"])
        awards[day, race] = trio
    return checks


def grade_for(pipeline, scored, inputs):
    top = scored.iloc[0]
    feature = inputs.loc[int(top["馬番"])]
    number = pipeline._to_float_safe
    grade, _, _ = pipeline._judge_bet_rank(
        score1=number(top["score"]), gap12=None, dango_2_5=None,
        rank1_master_rating_field_percentile=pipeline._first_float(feature["マスタrating百分位"], feature["master_rating_field_percentile"]),
        rank1_recent3_time_idx=pipeline._first_float(feature["近3走平均タイム指数"], feature["recent3_time_idx"]),
        rank1_extra_penalty=number(top["extra_penalty"]),
        rank3_popularity=None, rank3_score=None, rank3_extra_penalty=None,
    )
    return grade


def key_diff(actual, expected):
    return {"actual_only": sorted(actual - expected), "expected_only": sorted(expected - actual)}


def run(folder, adapter, published):
    # Verify bytes before parsing. Historical sources are kept outside live storage.
    hashes = {}
    for line in (folder / "SHA256SUMS.txt").read_text().splitlines():
        expected, name = line.split()
        hashes[name] = digest((folder / name).read_bytes())
        if hashes[name] != expected:
            raise ValueError(f"SHA256 mismatch: {name}, actual {hashes[name]}, expected {expected}")
    manifest = json.loads((folder / "manifest.json").read_text())
    for day in DAYS:
        verify_workbook(folder / f"{day}.xlsx", manifest[day]["plain"])
    race_rows = [r for r in rows(folder / "races.csv") if r["day"] in DAYS]
    original_rows = rows(folder / "race_results.csv")
    races = {key(r): r for r in race_rows}
    original = {key(r): r for r in original_rows}
    if len(races) != len(race_rows) or len(original) != len(original_rows):
        raise ValueError("duplicate historical race keys")
    target = {k for k, r in original.items() if r["excluded_class"] == "False"}
    p02_original = {k for k in target if int(original[k]["mismatch"]) <= 1}
    marks, awards = result_inputs(folder)
    if set(races) != set(marks) or set(races) != set(awards):
        raise ValueError("race keys differ across historical sources")
    dead_heats = verify_dead_heats(folder, manifest, marks, awards)
    replay_target, predicted_keys = set(), set()
    p02, v00 = set(), set()
    metrics, diagnostics, race_settlements = defaultdict(list), {}, defaultdict(dict)
    stage_checks, model_evidence = {}, {}
    for day in DAYS:
        pipeline, inputs, bets, outputs, stage_checks[day] = replay(folder / f"{day}.xlsx", day, adapter)
        model_evidence = {name: evidence for name, (_, evidence) in outputs.items()}
        bets["rid_str"] = pipeline._normalize_rid_series(bets["レースID"])
        workbook_predicted = {(day, r.rid_str) for r in bets.itertuples() if r.予想状態 != "NO_PREDICTION"}
        predicted_keys |= workbook_predicted
        bet_lookup = bets.set_index("rid_str")
        for rid, group in inputs.groupby("rid_str"):
            race_key = day, rid
            if race_key in PILOT_EXCLUSIONS:
                continue
            index = group.set_index("馬番")
            excluded = any(str(value) in {"新馬", "未勝利"} for value in group["クラス"])
            excluded |= any(label in str(races[race_key]["race_name"]) for label in ("新馬", "未勝利"))
            if excluded:
                continue
            replay_target.add(race_key)
            start = str(bet_lookup.loc[rid, "発走時刻"])
            for model, (scored, _) in outputs.items():
                race_scores = scored.loc[scored["rid_str"].eq(rid)].sort_values("rank")
                population = [dict(horse_no=int(horse), selection_rank=int(rank),
                                   pre_popularity=pipeline._to_int(index.loc[horse, "人気"]),
                                   pre_win_odds=index.loc[horse, "単勝オッズ"])
                              for horse, rank in zip(race_scores["馬番"], race_scores["rank"])]
                label = grade_for(pipeline, race_scores, index)
                picks = tuple(sorted(h["horse_no"] for h in population[:5]))
                tickets = list(combinations(picks, 3))
                settled = settle(tickets, marks[race_key], awards[race_key])
                row = dict(day=day, start=start, race_id=rid, **settled)
                metrics[model + "_all"].append(row)
                race_settlements[model][race_key] = row
                if decision("T01", population, label)["decision"] == "BUY":
                    metrics[model + "_filter"].append(row)
                    if label == "S":
                        metrics[model + "_s_filter"].append(row)
                if label == "S":
                    metrics[model + "_s"].append(row)
                for strategy, strategy_model in STRATEGIES.items():
                    if model != strategy_model:
                        continue
                    record = decision(strategy, population, label)
                    if record["decision"] == "BUY":
                        metrics[strategy].append(row)
                        if strategy == "T00":
                            v00.add(race_key)
                if model == "V00":
                    saved_mismatch = sum(
                        h["pre_popularity"] is not None and h["pre_popularity"] <= 5
                        and index.loc[h["horse_no"], "rank"] >= 6 for h in population
                    )
                    if all(h["pre_popularity"] is not None for h in population) and saved_mismatch <= 1:
                        p02.add(race_key)
                        metrics["P02"].append(row)
                    diagnostics["/".join(race_key)] = dict(mismatch=saved_mismatch, **settled)

    for model, records in race_settlements.items():
        metrics[model + "_v00_fixed"] = [records[k] for k in sorted(v00)]
    published_rows = rows(published)
    original_v00 = {key(row) for row in published_rows if row["strategy"] == "V00"}
    issue77_p02 = {key(row) for row in published_rows if row["strategy"] == "P02"}
    if len(original_v00) != 38 or len(issue77_p02) != 45 or len(published_rows) != 83:
        raise ValueError("Issue #77 purchase transcription is incomplete or duplicated")
    revenue = {name: {k: v for k, v in summarize(data).items() if k != "milestones"}
               for name, data in metrics.items()}
    expected = {"V00_all": (108, 1800, 78320, 48020), "V01_all": (108, 1800, 78460, 41960),
                "V02_all": (108, 1800, 78320, 48020), "V03_all": (108, 1800, 78460, 41960),
                "T00": (38, 1200, 31470, 16290), "T01": (35, 1200, 35740, 8070),
                "T02": (37, 600, 52170, 9000), "T03": (10, 600, 20030, 3000),
                "P02": (45, 1800, 44020, 11920)}
    comparisons = {}
    for strategy, gold in expected.items():
        actual = tuple(revenue[strategy][field] for field in ("purchases", "refund", "hit", "max_drawdown"))
        comparisons[strategy] = dict(actual=actual, expected=gold, match=actual == gold)
    return {"dataset": "historical_only", "source_manifest_sha256": hashes["manifest.json"],
            "days": stage_checks, "dead_heats": dead_heats, "model_evidence": model_evidence, "counts": dict(result=len(races), predicted=len(predicted_keys),
            no_prediction=len(set(races) - predicted_keys), pilot=len(original), eligible=len(target),
            excluded_class=len(original) - len(target), p02=len(p02), v00=len(v00)),
            "by_day": dict(Counter(day for day, _ in target)),
            "sets": {"predictions": key_diff(predicted_keys, {k for k, r in races.items() if r["status"] == "PREDICTED"}),
                     "pilot": key_diff(predicted_keys - PILOT_EXCLUSIONS, set(original)),
                     "target": key_diff(replay_target, target), "p02_original": key_diff(p02, p02_original),
                     "p02_issue77": key_diff(p02, issue77_p02), "v00_issue77": key_diff(v00, original_v00)},
            "revenue": revenue, "revenue_comparisons": comparisons,
            "unsettled": {name: [r for r in data if r["state"] != "settled"] for name, data in metrics.items()},
            "original_mismatch_diff": sorted(k for k in target
                if diagnostics.get("/".join(k), {}).get("mismatch") != int(original[k]["mismatch"])),
            "historical_target": sorted(target)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("data", type=Path)
    parser.add_argument("adapter", type=Path)
    parser.add_argument("issue77_purchases", type=Path)
    args = parser.parse_args()
    report = run(args.data, args.adapter, args.issue77_purchases)
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return int(any(not item["match"] for item in report["revenue_comparisons"].values()) or
               any(any(diff.values()) for diff in report["sets"].values()) or
               any(any(value for key, value in day.items() if key.endswith("mismatches"))
                   for day in report["days"].values()) or
               any(item["status"] != "source_verified" for item in report["dead_heats"]) or
               any(report["unsettled"].values()) or bool(report["original_mismatch_diff"]))


if __name__ == "__main__":
    raise SystemExit(main())
