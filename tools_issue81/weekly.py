"""Combine separately locked weekly reports with the existing financial summaries."""
from datetime import date, timedelta

from .__main__ import unique_map
from .validation import STRATEGIES, digest, json_bytes, summarize


def report_weeks(weeks):
    """Use distinct FormalStore instances and one explicit index per week."""
    seen_days = set()
    seen_races = set()
    locked = []
    reports = []
    for scope, index in weeks:
        start, end = map(date.fromisoformat, scope.period)
        days = {(start + timedelta(days=i)).strftime("%Y%m%d") for i in range((end - start).days + 1)}
        if (not days or start.isocalendar()[:2] != end.isocalendar()[:2] or days & seen_days
                or {race for _, race in scope.keys} & seen_races):
            raise ValueError("weekly scopes must use disjoint days and race IDs")
        seen_days.update(days)
        seen_races.update(race for _, race in scope.keys)
        report = scope.report(index)
        reports.append(report)
        locked.append(dict(period=scope.period, approval_sha256=digest(json_bytes(scope.approval)),
                           expected=len(scope.keys), formal_confirmed=report["formal_confirmed"]))
    return dict(weekly_scopes=locked, **combine_reports(reports))


def combine_reports(reports):
    settlements = unique_map(
        ((r["day"], r["race_id"], r["strategy"]), r) for report in reports for r in report["settlements"]
    )
    daily = unique_map((day, r) for report in reports for day, r in report["daily"].items())
    provisional = (not reports or any(not report["formal_confirmed"] for report in reports)
                   or any(row["state"] != "settled" for row in settlements.values()))
    cumulative = {s: summarize([r for (_, _, strategy), r in settlements.items() if strategy == s])
                  for s in STRATEGIES}
    for item in cumulative.values():
        item["provisional"] |= provisional
        item["profit_vs_t00"] = item["profit"] - cumulative["T00"]["profit"]
        item["profit_vs_t00_provisional"] = item["provisional"] or cumulative["T00"]["provisional"]
    return dict(formal_confirmed=not provisional, provisional=provisional,
                cumulative=cumulative, daily=daily, settlements=list(settlements.values()))
