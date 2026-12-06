"""Independent schedule coverage and read-only runtime gate."""
from collections import Counter
from datetime import date, timedelta

from tools_issue81.validation import STRATEGIES

from .prototype import VENUES, encode, evidence_ok, key, reconcile, sha


def check_scope(period, official, table, plan, directory):
    if not official:
        raise ValueError("official scope unavailable")
    payload = {k: official[k] for k in ("version", "body")}
    if not payload["version"] or sha(encode(payload)) != official["sha256"]:
        raise ValueError("official scope version or SHA invalid")
    scope, detail = payload["body"], table["body"]
    first, last = (date.fromisoformat(part) for part in period)
    if (first > last or tuple(scope[k] for k in ("first", "last")) != tuple(period)
            or tuple(detail[k] for k in ("first", "last")) != tuple(period)):
        raise ValueError("scope differs from externally selected period")
    source = scope["source"]
    other_sources = {detail["source"]["artifact_sha256"]} | {
        src["artifact_sha256"] for src in plan["body"]["days"].values() if src}
    if not evidence_ok(source, directory) or source["artifact_sha256"] in other_sources:
        raise ValueError("separate official scope source unavailable")
    venues = scope["venues"]
    if not venues or len(set(venues)) != len(venues) or set(venues) != set(detail["venues"]):
        raise ValueError("expected venues differ from official scope")
    dates = [(first + timedelta(days=i)).strftime("%Y%m%d") for i in range((last-first).days+1)]
    official_cells = [(r["day"], r["venue"]) for r in scope["cells"]]
    if Counter(official_cells) != Counter((day, venue) for day in dates for venue in venues):
        raise ValueError("official scope cells missing, duplicated or outside period")
    cells = {(r["day"], r["venue"]): r for r in scope["cells"]}
    coordinates = ("meeting", "session")
    for row in cells.values():
        if row["state"] == "scheduled":
            for name in coordinates:
                value = row.get(name)
                if type(value) is not int or not 1 <= value <= 99:
                    raise ValueError(f"invalid official scheduled {name}: {row['day']}/{row['venue']}")
    for row in detail["cells"]:
        official_cell = cells.get((row["day"], row["venue"]), {})
        if row["state"] != official_cell.get("state"):
            raise ValueError("expectation cell state differs from official scope")
        if row["state"] == "scheduled":
            for name in coordinates:
                value = row.get(name)
                if type(value) is not int or value != official_cell[name]:
                    raise ValueError(f"expectation {name} differs from official scope: {row['day']}/{row['venue']}")


def expectations(table, plan, directory, period, official):
    check_scope(period, official, table, plan, directory)
    payload = {k: table[k] for k in ("version", "body")}
    if not payload["version"] or sha(encode(payload)) != table["sha256"]:
        raise ValueError("expectation version or SHA invalid")
    body = payload["body"]
    source = body["source"]
    if (not evidence_ok(source, directory) or source["artifact_sha256"] in
            {s["artifact_sha256"] for s in plan["body"]["days"].values() if s}):
        raise ValueError("independent source unavailable")
    first, last = (date.fromisoformat(body[k]) for k in ("first", "last"))
    dates = [(first + timedelta(days=i)).strftime("%Y%m%d") for i in range((last-first).days+1)]
    venues = body["venues"]
    cells = {(r["day"], r["venue"]): r for r in body["cells"]}
    if (not dates or not venues or not set(venues) <= VENUES.keys() or len(set(venues)) != len(venues)
            or len(cells) != len(body["cells"]) or cells.keys() != {(d,v) for d in dates for v in venues}):
        raise ValueError("independent day/venue cells missing or duplicated")
    ids, cancelled = {}, {}
    for (day, venue), row in cells.items():
        state, races = row["state"], row["ids"]
        if state == "not_held":
            if races or not evidence_ok(row.get("notice"), directory):
                raise ValueError("non-meeting must have evidence and no IDs")
            continue
        meet, session = row["meeting"], row["session"]
        prefix = day[:4] + venue + f"{meet:02}{session:02}"
        if (state not in {"scheduled", "cancelled"} or not races or len(races) != len(set(races))
                or not (1 <= meet <= 99 and 1 <= session <= 99)
                or any(len(r) != 12 or not r.isascii() or not r.isdecimal() or not r.startswith(prefix)
                       or int(r[-2:]) == 0 or r in ids for r in races)):
            raise ValueError("invalid independent meeting/day ID set")
        ids.update({r: day for r in races})
        if state == "cancelled":
            if not evidence_ok(row.get("notice"), directory):
                raise ValueError("meeting cancellation without evidence")
            cancelled.update({(day,r): row["notice"] for r in races})
    return dates, {(day,r) for r,day in ids.items()}, cancelled


def records(keys):
    return [dict(day=d, race_id=r) for d,r in sorted(keys)]


def strategy_records(keys):
    return [dict(day=d, race_id=r, strategy=s)
            for ((d,r),s) in sorted(keys, key=lambda k:(k[0],str(k[1])))]


def compare_keys(wanted, found):
    counts = Counter((key(row), row.get("strategy")) for row in found)
    return dict(missing=strategy_records(wanted - counts.keys()),
                extra=strategy_records(counts.keys() - wanted),
                duplicate=strategy_records(k for k,n in counts.items() if n > 1))


def report_issues(runtime, day=None):
    items = runtime.get("cumulative") if day is None else runtime.get("daily", {}).get(day)
    coverage = runtime.get("coverage") if day is None else runtime.get("daily_coverage", {}).get(day)
    items = items or {}
    missing = sorted(set(STRATEGIES) - items.keys())
    extra = sorted(items.keys() - STRATEGIES.keys())
    pending = sorted(s for s,row in items.items()
                     if row.get("provisional") is not False or row.get("profit_vs_t00_provisional") is not False)
    return dict(missing=missing,extra=extra,pending=pending,
                coverage_pending=(not coverage or coverage.get("provisional") is not False
                                  or bool(coverage.get("gaps") or coverage.get("unsettled_purchase_races"))))


def runtime_checks(runtime, day, required, cancelled):
    statuses = [r for r in runtime.get("collection_status", []) if r["day"] == day]
    settlements = [r for r in runtime.get("settlements", []) if r["day"] == day]
    summary = runtime.get("daily_coverage", {}).get(day) or {}
    # After a race is cancelled, any existing decision or settlement still needs audit.
    touched = {key(r) for r in statuses + settlements} & cancelled.keys()
    wanted = {(race,s) for race in required | touched for s in STRATEGIES}
    pre = compare_keys(wanted,statuses)
    pre["invalid"] = strategy_records({(key(r),r.get("strategy")) for r in statuses
                     if r.get("strategy") not in STRATEGIES or r.get("decision") not in {"BUY","SKIP","NO_BUY","HOLD"}})
    pre_reasons = {"evaluation_snapshot_not_fixed","pre_save_failed","snapshot_missing_or_save_failed",
                   "common_input_evidence_missing","actual_model_mismatch"}
    pre["unfixed"] = records({key(g) for g in summary.get("gaps", []) if g["reason"] != "result_material_missing"} |
                             {key(r) for r in statuses if r.get("reason") in pre_reasons})
    fixed = bool(summary and not any(pre.values()))
    buys = {(key(r),r.get("strategy")) for r in statuses
            if (key(r),r.get("strategy")) in wanted and r.get("decision") == "BUY"}
    settlement = compare_keys(buys,settlements)
    settlement["pending"] = strategy_records({(key(r),r.get("strategy")) for r in settlements
                                               if r.get("state") != "settled"})
    cancelled_keys = set(cancelled) | {key(r) for r in statuses if r.get("result_state") in {"cancelled","not_held"}}
    settlement["refund_missing"] = strategy_records({(key(r),r.get("strategy")) for r in settlements
        if key(r) in cancelled_keys and (key(r),r.get("strategy")) in buys and
        not (r.get("refund_source") == "official" and type(r.get("gross")) is int and r["gross"] > 0
             and r.get("refund") == r["gross"] and r.get("hit") == 0 and r.get("profit") == 0)})
    return fixed, bool(fixed and not any(settlement.values())), pre, settlement



def gate(plan, index, table, directory, runtime=None, *, period, official):
    old = reconcile(plan, index, directory)
    errors = []
    try:
        dates, expected, cancelled = expectations(table, plan, directory, period, official)
    except (KeyError, ValueError, TypeError, AttributeError) as error:
        dates, expected, cancelled = [], set(), {}
        errors.append(str(error))
        try:
            first,last = map(date.fromisoformat,period)
            dates = [(first + timedelta(days=i)).strftime("%Y%m%d") for i in range((last-first).days+1)]
        except (ValueError, TypeError):
            pass
    planned = {key(r) for r in plan["body"]["rows"]}
    supplied = {key(r) for r in index}
    runtime = runtime or {}
    daily = {}
    for day in sorted(set(dates) | old["daily"].keys()):
        prev = old["daily"].get(day, {})
        exp, got, listed = ({k for k in group if k[0] == day} for group in (expected,supplied,planned))
        exclusions = {k:v for k,v in prev.get("excluded", {}).items() if k in exp}
        cancelled_day = {k:{"notice":cancelled[k]} for k in exp & cancelled.keys()}
        cancelled_day.update({k:v for k,v in prev.get("cancelled", {}).items() if k in exp})
        required = exp - exclusions.keys() - cancelled_day.keys()
        pm, im, pe, ie = exp - listed - cancelled.keys(), required - got, listed - exp, got - exp
        duplicate = any(k[0] == day for keys in old["duplicates"].values() for k in keys)
        source_ok = (prev.get("source_state") in {"confirmed_cards","confirmed_no_meeting"}
                     or (day in dates and not (exp - cancelled.keys())))
        schedule = not errors and day in dates and source_ok and not (
            pm or im or pe or ie or duplicate or prev.get("unresolved"))
        fixed, settled, pre_issues, settlement_issues = runtime_checks(runtime,day,required,cancelled_day)
        display = report_issues(runtime,day)
        complete = bool(schedule and fixed and settled and not any(display.values()))
        daily[day] = dict(expected=len(exp) if not errors else None, schedule_confirmed=schedule,
                          pre_issues=pre_issues, settlement_issues=settlement_issues, display_issues=display,
                          pre_fixed=fixed, settled=settled, confirmed=complete, provisional=not complete,
                          plan_missing=records(pm), index_missing=records(im), plan_extra=records(pe),
                          index_extra=records(ie),
                          by_venue={v: dict(expected=sum(k[1][4:6] == v for k in exp),
                                            plan_missing=records(k for k in pm if k[1][4:6] == v),
                                            index_missing=records(k for k in im if k[1][4:6] == v),
                                            plan_extra=records(k for k in pe if k[1][4:6] == v),
                                            index_extra=records(k for k in ie if k[1][4:6] == v))
                                    for v in sorted(set(table["body"]["venues"] if not errors else [])
                                                    | {k[1][4:6] for k in exp | got | listed})},
                          excluded=[dict(day=k[0],race_id=k[1],**v) for k,v in sorted(exclusions.items())],
                          cancelled=[dict(day=k[0],race_id=k[1],evidence=v) for k,v in sorted(cancelled_day.items())])
    flags = {name: bool(daily) and not errors and all(d[name] for d in daily.values())
             for name in ("schedule_confirmed","pre_fixed","settled","confirmed")}
    cumulative = report_issues(runtime)
    missing_days = sorted(set(daily) - (runtime.get("daily") or {}).keys())
    extra_days = sorted(((runtime.get("daily") or {}).keys() |
                         (runtime.get("daily_coverage") or {}).keys() |
                         {r["day"] for name in ("collection_status","settlements")
                          for r in runtime.get(name,[])}) - daily.keys())
    overall_pending = runtime.get("provisional") is not False
    all_view = any(cumulative.values()) or missing_days or extra_days or overall_pending
    flags["confirmed"] = bool(flags["confirmed"] and not all_view)
    return dict(overall_pending=overall_pending, cumulative_issues=cumulative, missing_report_days=missing_days, extra_report_days=extra_days,
                expected=len(expected) if not errors else None, expectation_errors=errors, daily=daily,
                duplicates={kind:records(keys) for kind,keys in old["duplicates"].items()},
                **flags, provisional=not flags["confirmed"])


def annotate(report, result):
    def apply(items, scope):
        for item in items.values():
            item["provisional"] = item.get("provisional", False) or scope["provisional"]
            item["profit_vs_t00_provisional"] = item.get("profit_vs_t00_provisional", False) or scope["provisional"]

    for day, scope in result["daily"].items():
        report.setdefault("daily_coverage", {}).setdefault(day, {})["provisional"] = scope["provisional"]
        apply(report.get("daily", {}).get(day, {}), scope)
    report["provisional"] = result["provisional"]
    report.setdefault("coverage", {})["provisional"] = result["provisional"]
    apply(report.get("cumulative", {}), result)
    return report
