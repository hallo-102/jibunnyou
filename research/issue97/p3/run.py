"""Read-only research validation from saved predictions and separate results."""
import csv
import math
import re
from collections import defaultdict
from pathlib import Path

from openpyxl import load_workbook

ROOT = Path(__file__).resolve().parent
RULES = tuple(f"R{i:02}" for i in range(7))
DISCOVERY = ("2026-12-05", "2026-12-06")
REFERENCE = ("2026-11-29",)
NONSTART = {"取消", "除外", "競走除外", "出走取消"}


def read_rows(sheet):
    rows = sheet.values
    header = next(rows)
    return [dict(zip(header, row)) for row in rows if any(x is not None for x in row)]


def numeric(x):
    return isinstance(x, (int, float)) and math.isfinite(x)


def integer(x):
    value = str(x).strip()
    return int(value) if value.isdecimal() else None


def key(row, race, horse):
    return str(row[race]).strip(), integer(row[horse])


def write(phase, name, rows):
    path = ROOT / "deliverables" / phase / (name + ".csv")
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def load_day(date):
    stamp = date.replace("-", "")
    prediction = load_workbook(ROOT / "inputs" / f"{stamp}_prediction.xlsx", read_only=True, data_only=True)
    outcome = load_workbook(ROOT / "inputs" / f"{stamp}_with_result.xlsx", read_only=True, data_only=True)
    result_sheet = outcome["確定結果_原本"] if "確定結果_原本" in outcome else outcome.active
    results, combinations = defaultdict(dict), defaultdict(set)
    for row in read_rows(result_sheet):
        race, number = key(row, "レースID", "馬 番")
        finish = row["着 順"]
        if number is not None and finish is not None:
            assert number not in results[race]
            results[race][number] = (str(row["馬名"]).strip(), finish)
        if str(row.get("払戻種別", "")).translate(str.maketrans("３", "3")) == "3連複":
            combo = frozenset(map(int, re.findall(r"\d+", str(row["組番"]))))
            assert len(combo) == 3
            combinations[race].add(combo)
    ranks = {str(row["レースID"]).strip(): row for row in read_rows(prediction["買い目_レース別1行"])}
    features = {key(row, "rid_str", "馬番"): row for row in read_rows(prediction["今走レース情報"])}
    groups = defaultdict(dict)
    for row in read_rows(prediction["TARGET"]):
        race, number = key(row, "rid_str", "馬番")
        assert number not in groups[race]
        assert str(row["馬名"]).strip() == results[race][number][0]
        groups[race][number] = row
    races = []
    for race, horses in sorted(groups.items()):
        result = results[race]
        assert set(horses) == set(result)
        ai_rank = [row["予想順位"] for row in horses.values()]
        hold = ("missing_rank" if not all(numeric(x) for x in ai_rank) else
                "rank_not_permutation" if sorted(ai_rank) != list(range(1, len(horses) + 1)) else
                "missing_score_or_rate" if any(not numeric(row[x]) for row in horses.values()
                                               for x in ("score", "推定馬券内率")) else "")
        races.append(dict(date=date, race=race, horses=horses, result=result,
                          paid=combinations[race], s_rank=ranks[race]["ランク(S/A/B)"] == "S",
                          scheduled=ranks[race]["頭数"], hold=hold,
                          features={n: features[race, n] for n in horses}))
    prediction.close()
    outcome.close()
    return races, len(results), sum(map(len, results.values()))


def ordering(horses):
    ai = sorted(horses, key=lambda n: (horses[n]["予想順位"], n))
    rate = sorted(horses, key=lambda n: (horses[n]["推定馬券内率"], -horses[n]["予想順位"], n))
    return ai, rate


def placements(race, limit):
    return {n for n, (_, place) in race["result"].items() if (integer(place) or 999) <= limit}


def p2(races):
    horse_rows, hold_rows, race_rows = [], [], []
    for race in races:
        horses = {n: h for n, h in race["horses"].items() if race["result"][n][1] not in NONSTART}
        ai, rate = ordering(horses) if not race["hold"] else ([], [])
        for k in (1, 2, 3):
            ai_bottom, rate_bottom = set(ai[-k:]), set(rate[:k])
            for method, chosen in (("P2-00", ai_bottom), ("P2-02", ai_bottom & rate_bottom)):
                base = dict(date=race["date"], race_id=race["race"], method=method, k=k)
                wrong = chosen & placements(race, 3)
                race_rows.append(dict(base, heads=len(horses), hold=race["hold"], excluded=len(chosen),
                                      false_excluded=len(wrong), top3_survives=None if race["hold"] else not wrong))
                for n, h in horses.items():
                    f = race["features"][n]
                    percentile = f.get("master_rating_field_percentile")
                    confidence = h["データ信頼度"]
                    missing = not numeric(confidence) or not numeric(percentile)
                    quality = numeric(confidence) and confidence < 60
                    ability = numeric(percentile) and percentile >= .50
                    distance = all(numeric(f.get(col)) for col in ("dist_diff", "distance_range_top3_rate", "distance_range_reliability")) and abs(f["dist_diff"]) >= 200 and f["distance_range_top3_rate"] >= .5 and f["distance_range_reliability"] >= .5
                    volatility = all(numeric(f.get(col)) for col in ("master_start_count", "master_rating_volatility", "recent_time_idx_trend")) and f["master_start_count"] >= 3 and f["master_rating_volatility"] >= 20 and f["recent_time_idx_trend"] > 0
                    pace = all(numeric(f.get(col)) for col in ("style_pressure_fit", "running_style_confidence")) and f["style_pressure_fit"] > 0 and f["running_style_confidence"] >= 2/3
                    conflict = (n in ai_bottom) != (n in rate_bottom)
                    row = dict(base, horse_number=n, horse_name=h["馬名"], ai_rank=h["予想順位"],
                               saved_rate=h["推定馬券内率"], ai_bottom=n in ai_bottom, rate_bottom=n in rate_bottom,
                               data_missing=missing, quality_flag=quality, disagreement=conflict, race_hold=race["hold"],
                               ability_flag=ability, distance_flag=distance, volatility_flag=volatility, pace_flag=pace,
                               excluded=n in chosen, finish=race["result"][n][1],
                               decision="race_hold" if race["hold"] else "exclude" if n in chosen else
                               "pending" if method == "P2-02" and conflict else "retain")
                    horse_rows.append(row)
                    if missing or quality or conflict or race["hold"] or sum((ability, distance, volatility, pace)) >= 2:
                        hold_rows.append(row)
    summaries = []
    for method in ("P2-00", "P2-02"):
        for k in (1, 2, 3):
            subset = [r for r in race_rows if r["method"] == method and r["k"] == k and not r["hold"]]
            summaries.append(dict(method=method, k=k, races=len(subset), excluded=sum(r["excluded"] for r in subset),
                                  false_excluded=sum(r["false_excluded"] for r in subset),
                                  top3_survives=sum(r["top3_survives"] for r in subset)))
    actual = [(r["excluded"], r["false_excluded"], r["top3_survives"]) for r in summaries]
    expected = [(59, 3, 56), (118, 9, 50), (177, 14, 46), (30, 3, 56), (87, 8, 51), (140, 12, 48)]
    assert actual == expected, actual
    for name, rows in (("p2_horse_decisions_rebuilt", horse_rows), ("p2_hold_ledger_rebuilt", hold_rows),
                       ("p2_race_decisions_rebuilt", race_rows), ("p2_reconciliation", summaries)):
        write("p2", name, rows)


def excluded_sets(horses, ai, rate, extended):
    score = lambda n: horses[n]["score"]
    sets = {f"fixed{k}": set(ai[-k:]) if len(ai) - k >= 3 else set() for k in (1, 2, 3)}
    for cap, suffix in [(min(3, len(ai)-3), "")] + ([(len(ai)-3, "_uncapped")] if extended else []):
        candidates = ai[len(ai)-max(0, cap):]
        sizes = [k for k in range(1, cap+1) if score(ai[-k-1])-score(ai[-k]) >= 2]
        size = max(sizes, default=0)
        sets["V1"+suffix] = {n for n in candidates if score(ai[2])-score(n) >= 10}
        sets["V2"+suffix] = set(ai[-size:]) if size else set()
        sets["V4"+suffix] = {n for n in candidates if horses[n]["推定馬券内率"] <= 10}
    sets["V3"] = sets["fixed3"] & set(rate[:3])
    return sets


def race_metrics(race, method, chosen, ai):
    horses = race["horses"]
    remaining = set(horses) - chosen
    assert len(remaining) >= 3
    actual3, actual5 = placements(race, 3), placements(race, 5)
    ai5 = set(ai[:5])
    paid = race["paid"]
    spread = horses[ai[0]]["score"] - horses[ai[-1]]["score"] if ai else None
    n = len(chosen)
    flags = (True, race["s_rank"], n >= 2, n/len(horses) >= .15, len(remaining) <= 10,
             spread is not None and spread >= 10, race["s_rank"] and n >= 2)
    row = dict(date=race["date"], race_id=race["race"], method=method, hold=race["hold"],
               saved_s=int(race["s_rank"]), registered=len(horses), scheduled=race["scheduled"],
               actual_starters=sum(p not in NONSTART for _, p in race["result"].values()),
               excluded=n, exhaustion_at_least_4=int(n >= 4), exclusion_rate=n/len(horses), remaining=len(remaining),
               actual_top5_total=len(actual5), actual_top5_retained=len(actual5 & remaining),
               actual_top3_total=len(actual3), ai_top5_in3_captured=len(ai5 & actual3),
               ai_box_eligible=int(len(ai5) == 5 and bool(paid)),
               ai_box_hit=int(len(ai5) == 5 and any(c <= ai5 for c in paid)),
               paid_combos=len(paid), remaining_combos_captured=sum(c <= remaining for c in paid),
               remaining_any_hit=int(any(c <= remaining for c in paid)),
               actual_top3_all_retained=int(bool(actual3) and actual3 <= remaining))
    return dict(row, **{r: int(not race["hold"] and flag) for r, flag in zip(RULES, flags)})


def summarize(method, rule, group, rows, all_count, hold_count):
    ratio = lambda a, b: a/b if b else None
    total = lambda col: sum(r[col] for r in rows)
    return dict(method=method, rule=rule, group=group, evaluated_races=len(rows),
                race_rate=ratio(len(rows), all_count), hold_rate=ratio(hold_count, all_count),
                excluded=total("excluded"), exclusion_rate=ratio(total("excluded"), total("registered")),
                mean_remaining=ratio(total("remaining"), len(rows)), races_excluded_at_least_4=total("exhaustion_at_least_4"),
                actual_top5_retained=total("actual_top5_retained"), actual_top5_total=total("actual_top5_total"),
                ai_top5_in3_captured=total("ai_top5_in3_captured"), actual_top3_total=total("actual_top3_total"),
                ai_box_hits=total("ai_box_hit"), ai_box_eligible=total("ai_box_eligible"),
                remaining_combos_captured=total("remaining_combos_captured"), paid_combos=total("paid_combos"),
                remaining_any_hit=total("remaining_any_hit"),
                remaining_valid_races=sum(r["paid_combos"] > 0 for r in rows),
                actual_top3_all_retained=total("actual_top3_all_retained"),
                actual_top5_retention_rate=ratio(total("actual_top5_retained"),total("actual_top5_total")),
                ai_top5_in3_capture_rate=ratio(total("ai_top5_in3_captured"),total("actual_top3_total")),
                ai_five_box_hit_rate=ratio(total("ai_box_hit"),total("ai_box_eligible")),
                remaining_trio_combo_capture_rate=ratio(total("remaining_combos_captured"),total("paid_combos")))


def p3(races, label, extended):
    race_rows, horse_rows, summaries, control_races = [], [], [], []
    for race in races:
        ai, rate = ordering(race["horses"]) if not race["hold"] else ([], [])
        sets = excluded_sets(race["horses"], ai, rate, extended) if ai else {
            method: set() for method in ("fixed1", "fixed2", "fixed3", "V1", "V2", "V3", "V4",
                                         *(("V1_uncapped", "V2_uncapped", "V4_uncapped") if extended else ()))}
        for method, chosen in sets.items():
            race_rows.append(race_metrics(race, method, chosen, ai))
            for n, h in race["horses"].items():
                horse_rows.append(dict(date=race["date"], race_id=race["race"], method=method, horse_number=n,
                                       horse_name=h["馬名"], ai_rank=h["予想順位"], score=h["score"],
                                       saved_rate=h["推定馬券内率"], hold=race["hold"], excluded=n in chosen,
                                       actual_finish=race["result"][n][1]))
    eligible = [r for r in race_rows if not r["hold"]]
    fixed = {(r["date"], r["race_id"]): r for r in eligible if r["method"] == "fixed3"}
    race_key = lambda r: (r["date"], r["race_id"])
    for method in sorted({r["method"] for r in race_rows}):
        current = [r for r in eligible if r["method"] == method]
        for rule in RULES:
            selected = [r for r in current if r[rule]]
            groups = {"selected": selected, "skipped": [r for r in current if not r[rule]],
                      "saved_S_same_method": [r for r in current if r["saved_s"]],
                      "same_races_fixed_AI3": [fixed[race_key(r)] for r in selected]}
            if rule in ("R02", "R03", "R04", "R06"):
                order = sorted(fixed.values(), key=lambda r: ((1 if rule == "R04" else -1)*r["scheduled"], *race_key(r)))
                groups["field_size_matched_fixed_AI3"] = order[:len(selected)]
                control_races.extend(dict(compared_method=method, rule=rule, **r) for r in order[:len(selected)])
            for group, rows in groups.items():
                summaries.append(summarize(method, rule, group, rows, len(races), sum(bool(r["hold"]) for r in races)))
    write("p3", f"p3_{label}_races", race_rows)
    write("p3", f"p3_{label}_horses", horse_rows)
    write("p3", f"p3_{label}_metrics", summaries)
    if control_races:
        write("p3", f"p3_{label}_field_size_control", control_races)


def main():
    discovery = []
    for date in DISCOVERY:
        races, total_races, total_horses = load_day(date)
        print(date, total_races, total_horses, len(races), sum(len(r["horses"]) for r in races))
        discovery.extend(races)
    assert (len(discovery), sum(len(r["horses"]) for r in discovery),
            sum(bool(r["hold"]) for r in discovery)) == (62, 833, 3)
    p2(discovery)
    p3(discovery, "exploration", extended=True)
    for date in REFERENCE:
        stamp = date.replace("-", "")
        if not all((ROOT / "inputs" / f"{stamp}_{suffix}.xlsx").exists() for suffix in ("prediction", "with_result")):
            print(date, "reference unavailable")
            continue
        races, total_races, total_horses = load_day(date)
        assert (total_races, total_horses, len(races), sum(len(r["horses"]) for r in races),
                sum(bool(r["hold"]) for r in races)) == (24, 327, 18, 253, 0)
        p3(races, "reference_20261129", extended=False)


if __name__ == "__main__":
    main()
