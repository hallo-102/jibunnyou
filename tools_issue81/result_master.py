"""Read an existing result master workbook and create local CSV revisions."""
import argparse
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from io import BytesIO

from .__main__ import bundle, unique_map
from .validation import NON_RUNNER, OTHER_STATUS, combo, csv_bytes, digest, json_bytes, payout, preserve, winning_trios

RESULT_FIELDS = ("horse_no", "finish", "horse_name", "final_popularity", "final_win_odds")
PAYOUT_FIELDS = ("kind", "combo", "amount")


def extract(workbook, day):
    from openpyxl import load_workbook

    book = load_workbook(workbook, read_only=True, data_only=True)
    try:
        data = iter(book[day].values)
        header = next(data)
        indexes = [header.index(name) for name in (
            "レースID", "着 順", "馬 番", "馬名", "人 気", "単勝 オッズ", "払戻種別", "組番", "払戻金",
        )]
        results, awards = defaultdict(list), defaultdict(list)
        for cells in data:
            race, finish, horse, name, popularity, odds, kind, numbers, amount = [cells[i] for i in indexes]
            if race is None:
                continue
            race = str(race)
            if horse is not None:
                results[race].append(dict(horse_no=int(horse), finish=str(finish) if finish is not None else "",
                                          horse_name=name, final_popularity=popularity, final_win_odds=odds))
            if kind == "3連複":
                awards[race].append(dict(kind="trio", combo=str(numbers), amount=payout(str(amount))))
        return results, awards
    finally:
        book.close()


def convert(workbook, day, root, revision, acquired_at, source):
    datetime.strptime(day, "%Y%m%d")
    if not source or datetime.fromisoformat(acquired_at).utcoffset() is None:
        raise ValueError("source and timezone-aware acquisition timestamp required")
    raw = workbook.read_bytes()
    source_hash = digest(raw)
    results, awards = extract(BytesIO(raw), day)
    if not (results.keys() | awards.keys()):
        raise ValueError("empty result day")
    diagnostics = {}
    for race in sorted(results.keys() | awards.keys()):
        marks = unique_map((row["horse_no"], row["finish"]) for row in results[race])
        pays = unique_map((combo(row["combo"]), row["amount"]) for row in awards[race])
        complete = (bool(pays) and pays.keys() == winning_trios(marks) and all(v > 0 for v in pays.values())
                    and all(mark.isdecimal() or mark in NON_RUNNER | OTHER_STATUS for mark in marks.values()))
        diagnostics[race] = dict(horses=len(marks), trio_rows=len(pays), payout_coverage=complete)
        meta = dict(day=day, race_id=race, id=revision, source=source, acquired_at=acquired_at,
                    source_workbook_sha256=source_hash, source_sheet=day,
                    race_state="completed" if complete else "held")
        preserve(bundle(root, "post_race", meta),
                 {"results.csv": csv_bytes(results[race], RESULT_FIELDS),
                  "payouts.csv": csv_bytes(awards[race], PAYOUT_FIELDS), "meta.json": json_bytes(meta)})
    return diagnostics


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("workbook", type=Path)
    parser.add_argument("day")
    parser.add_argument("store", type=Path)
    parser.add_argument("revision")
    parser.add_argument("--acquired-at", required=True)
    parser.add_argument("--source", required=True)
    args = parser.parse_args()
    print(json_bytes(convert(args.workbook, args.day, args.store, args.revision,
                             args.acquired_at, args.source)).decode(), end="")


if __name__ == "__main__":
    main()
