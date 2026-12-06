import hashlib
import json
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

VENUES = {"06": "中山", "07": "中京", "09": "阪神"}
EXCLUSIONS = {"新馬", "未勝利", "障害"}
CHANGES = {"horse_scratched", "race_cancelled", "meeting_cancelled", "reordered"}


def encode(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()


def sha(value):
    return hashlib.sha256(value).hexdigest()


def archive(directory, version, body, predecessor=None):
    """Create an immutable version and retain source bytes separately."""
    if predecessor and body.get("previous_sha256") != predecessor["sha256"]:
        raise ValueError("wrong predecessor")
    value = dict(version=version, body=body, sha256=sha(encode(dict(version=version, body=body))))
    with (directory / f"{version}.json").open("xb") as file:
        file.write(encode(value))
    return value


def key(row):
    return row["day"], row["race_id"]


def evidence_ok(source, directory):
    if not source or not all(source.get(k) for k in ("url", "retrieved_at", "source_version", "artifact_sha256")):
        return False
    if not source["url"].startswith("https://www.jra.go.jp/"):
        return False
    if datetime.fromisoformat(source["retrieved_at"]).utcoffset() is None:
        return False
    token = source["artifact_sha256"]
    if len(token) != 64 or any(c not in "0123456789abcdef" for c in token):
        return False
    artifact = directory / token
    return artifact.is_file() and artifact.stat().st_size > 0 and sha(artifact.read_bytes()) == token


def reconcile(plan, index, directory, runtime=None):
    body = plan["body"]
    if sha(encode(dict(version=plan["version"], body=body))) != plan["sha256"]:
        raise ValueError("plan hash mismatch")
    scheduled = Counter(key(row) for row in body["rows"])
    supplied = Counter(key(row) for row in index)
    duplicates = {"official": sorted(k for k, n in scheduled.items() if n > 1),
                  "index": sorted(k for k, n in supplied.items() if n > 1)}
    rows = {key(row): row for row in body["rows"]}
    events = {tuple(event["key"]): event for event in body["events"]}
    days = set(body["days"]) | {k[0] for k in scheduled.keys() | supplied.keys()}
    daily = {}
    for day in sorted(days):
        source = body["days"].get(day)
        keys = {k for k in scheduled if k[0] == day}
        got = {k for k in supplied if k[0] == day}
        source_ok = evidence_ok(source, directory)
        state = source.get("state") if source_ok else "unavailable"
        if not keys and state != "confirmed_no_meeting":
            state = "empty_or_unavailable"
        if keys and state == "confirmed_no_meeting":
            state = "inconsistent_source"

        excluded, cancelled, unresolved = {}, {}, []
        for k in keys:
            row, event = rows[k], events.get(k)
            reasons = row.get("exclude_reasons", [])
            if reasons:
                if source_ok and set(reasons) <= EXCLUSIONS:
                    excluded[k] = {"reason": reasons, "source": source}
                else:
                    unresolved.append(k)
            if event:
                valid = (event["kind"] in CHANGES and body.get("previous_sha256")
                         and evidence_ok(event["evidence"], directory))
                if not valid:
                    unresolved.append(k)
                elif event["kind"] in {"race_cancelled", "meeting_cancelled"}:
                    cancelled[k] = event
        expected_index = keys - excluded.keys() - cancelled.keys()
        missing = expected_index - got
        extra = got - keys
        scopes = {}
        for venue in sorted({VENUES.get(k[1][4:6], "unknown") for k in keys | got}):
            scoped = lambda ks: sorted(k[1] for k in ks if VENUES.get(k[1][4:6], "unknown") == venue)
            scopes[venue] = dict(expected=len(scoped(keys)), missing=scoped(missing), extra=scoped(extra),
                                 excluded=scoped(excluded), cancelled=scoped(cancelled))
        duplicate = any(k[0] == day for items in duplicates.values() for k in items)
        unresolved_day = (state not in {"confirmed_cards", "confirmed_no_meeting"} or duplicate
                          or bool(missing or extra or unresolved))
        if runtime is not None:
            unresolved_day |= runtime["daily_coverage"].get(day, {}).get("provisional", False)
        daily[day] = dict(source_state=state, expected=len(keys), required=len(expected_index),
                          missing=sorted(missing), extra=sorted(extra), excluded=excluded,
                          cancelled=cancelled, unresolved=unresolved, scopes=scopes,
                          provisional=unresolved_day)
    return dict(expected=sum(d["expected"] for d in daily.values()),
                missing=sum(len(d["missing"]) for d in daily.values()),
                extra=sum(len(d["extra"]) for d in daily.values()),
                duplicates=duplicates, daily=daily,
                official_confirmable=bool(daily) and not any(d["provisional"] for d in daily.values()),
                provisional=not daily or any(d["provisional"] for d in daily.values()))


def annotate_runtime(report, coverage):
    """Bind financial provisional flags to the reconciled daily/cumulative scope."""
    for day, strategies in report["daily"].items():
        pending = coverage["daily"].get(day, {}).get("provisional", True)
        for strategy in strategies.values():
            strategy["provisional"] |= pending
            strategy["profit_vs_t00_provisional"] |= pending
    for strategy in report["cumulative"].values():
        strategy["provisional"] |= coverage["provisional"]
        strategy["profit_vs_t00_provisional"] |= coverage["provisional"]
    return report
