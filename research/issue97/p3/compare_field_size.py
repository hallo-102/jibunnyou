"""Aggregate the existing P3 race CSV without revisiting predictions or outcomes."""
import csv
from pathlib import Path

from run import RULES, write, summarize

ROOT = Path(__file__).resolve().parent


def read(label):
    path = ROOT / "deliverables" / "p3" / f"p3_{label}_races.csv"
    with path.open() as file:
        return [{k: int(v) if v.isdecimal() else v for k, v in row.items()}
                for row in csv.DictReader(file)]


for label in ("exploration", "reference_20261129"):
    races = read(label)
    result = []
    for method in sorted({r["method"] for r in races}):
        current = [r for r in races if r["method"] == method]
        eligible = [r for r in current if not r["hold"]]
        for rule in RULES:
            if rule not in ("R02", "R03", "R04", "R06"):
                continue
            count = sum(r[rule] for r in eligible)
            direction = 1 if rule == "R04" else -1
            scheduled = sorted(eligible, key=lambda r: (direction*r["scheduled"], r["date"], r["race_id"]))
            result.append(dict(dataset=label, **summarize(method, rule, "same_method_field_size_matched",
                                                          scheduled[:count], len(current),
                                                          len(current)-len(eligible))))
    write("p3", f"p3_{label}_size_only_same_method", result)

races = [r for r in read("exploration") if r["method"] == "V4" and not r["hold"]]
rows = []
for low, high in ((0, 8), (9, 12), (13, 15), (16, 99)):
    group = [r for r in races if low <= r["scheduled"] <= high]
    rows.append(dict(min_heads=low, max_heads=high, races=len(group),
                     excluded=sum(r["excluded"] for r in group),
                     mean_excluded=sum(r["excluded"] for r in group)/len(group) if group else None))
write("p3", "p3_v4_field_size_rebuilt", rows)
