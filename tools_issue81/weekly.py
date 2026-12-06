"""Combine separately locked weekly reports with the existing financial summaries."""
from datetime import date, timedelta

from .__main__ import check_sha, unique_map, verify_bundle
from .validation import STRATEGIES, digest, json_bytes, preserve, summarize


def monday(value):
    day = date.fromisoformat(value)
    return (day - timedelta(days=day.weekday())).isoformat()


def publish_registry(destination, formal_start, entries, *, previous=None):
    """Create a new immutable registry version without revising registered weeks."""
    former = verify_bundle(previous) if previous is not None else None
    if former and former["formal_start"] != formal_start:
        raise ValueError("registry start cannot be changed")
    registered = unique_map((row["week"], row["approval_sha256"]) for row in
                            (former["weeks"] if former else []))
    for entry in entries:
        week, sha = entry["week"], entry["approval_sha256"]
        if monday(week) != week or week < monday(formal_start):
            raise ValueError("invalid registry week")
        check_sha(sha, "weekly approval")
        if week in registered and registered[week] != sha:
            raise ValueError("existing weekly approval cannot be changed")
        registered[week] = sha
    body = dict(formal_start=formal_start,
                previous_sha256=digest(json_bytes(former)) if former is not None else None,
                weeks=[dict(week=week, approval_sha256=sha) for week, sha in sorted(registered.items())])
    return preserve(destination, {"meta.json": json_bytes(body)})


def report_weeks(weeks, registry_path, *, first, through):
    """Use distinct FormalStore instances and one explicit index per week."""
    registry = verify_bundle(registry_path)
    start_week, end_week = map(date.fromisoformat, (monday(first), monday(through)))
    if date.fromisoformat(first) > date.fromisoformat(through):
        raise ValueError("invalid cumulative period")
    if registry["formal_start"] != first:
        raise ValueError("cumulative start differs from the locked registry")
    wanted = {(start_week + timedelta(weeks=i)).isoformat()
              for i in range((end_week - start_week).days // 7 + 1)}
    registered_rows = unique_map((row["week"], row["approval_sha256"]) for row in registry["weeks"])
    for week, approval in registered_rows.items():
        if monday(week) != week:
            raise ValueError("weekly registry keys must be Mondays")
        check_sha(approval, "weekly approval")
    seen_weeks = set()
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
        week = monday(scope.period[0])
        approval_sha = digest(json_bytes(scope.approval))
        if (week not in wanted or week in seen_weeks or registered_rows.get(week) != approval_sha
                or not first <= scope.period[0] <= scope.period[1] <= through):
            raise ValueError("weekly scope differs from the independent registry or selected period")
        seen_weeks.add(week)
        seen_days.update(days)
        seen_races.update(race for _, race in scope.keys)
        report = scope.report(index)
        reports.append(report)
        locked.append(dict(period=scope.period, approval_sha256=approval_sha,
                           expected=len(scope.keys), formal_confirmed=report["formal_confirmed"]))
    missing = sorted(wanted - seen_weeks)
    output = combine_reports(reports)
    if missing:
        output.update(formal_confirmed=False, provisional=True)
        for item in output["cumulative"].values():
            item.update(provisional=True, profit_vs_t00_provisional=True)
    return dict(weekly_scopes=locked, registry_sha256=digest(json_bytes(registry)), missing_weeks=missing,
                unregistered_weeks=sorted(wanted - registered_rows.keys()), **output)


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
