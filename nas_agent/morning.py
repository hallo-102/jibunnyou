"""Fixed incident snapshot. Never forward source text, URLs, argv or environment."""
import json
import os
from pathlib import Path
import re
import stat
from datetime import datetime, timedelta, timezone

from .files import atomic_json, beneath

ROOT = Path("/volume1/keiba_nas_agent/morning-20261213")
DAYS = ("20261206", "20261210", "20261211", "20261212", "20261213")
JST = timezone(timedelta(hours=9))
LIMIT = 4 * 1024 * 1024
ERROR = re.compile(r"\b(ModuleNotFoundError|ImportError|PermissionError|FileNotFoundError|"
                   r"TimeoutError|ReadTimeout|ConnectTimeout|HTTPError|ConnectionError|"
                   r"SSLError|KeyError|ValueError|TypeError|ParserError|JSONDecodeError|"
                   r"BadZipFile|RuntimeError|OSError|AttributeError|IndexError|UnicodeDecodeError)\b")


def stamp(value, day):
    if not isinstance(value, str):
        return None
    try:
        dt = datetime.fromisoformat(value.replace(",", "."))
        dt = dt.astimezone(JST) if dt.tzinfo else dt.replace(tzinfo=JST)
    except (OverflowError, ValueError):
        return None
    if dt.strftime("%Y%m%d") == day and (6, 40) <= (dt.hour, dt.minute) < (9, 0):
        return dt.isoformat()


def signals(line):
    out = {}
    if "command=-m exit=1 output=" in line or "工程失敗: -m, exit=1" in line:
        out["module_exit"] = 1
    for key, pattern in (
        ("exception", ERROR),
        ("resume", r"(?:--resume-from[ =]|resume_from=)(odds|pre-race-info|prediction)\b"),
        ("http", r"(?:HTTP/\d\.\d |status_code=|HTTPError: )([1-5][0-9]{2})\b"),
        ("response_bytes", r"(?:response_bytes=|Content-Length: )([0-9]{1,10})\b"),
        ("task", r"\b(scripts\.run_scheduler|scripts\.run_daily_pipeline|keiba-review)\b"),
    ):
        m = re.search(pattern, line)
        if m:
            out[key] = m[1]
    return out


def project(data, day):
    at = stamp(data.get("at", data.get("updated_at", data.get("finished_at"))), day)
    if not at:
        return {"state": "outside_or_undated"}
    out = {"at": at}
    for key in ("status", "morning_recovery"):
        if data.get(key) in ("FAILED", "COMPLETED", "NO_RACE", "SUCCEEDED", "RUNNING"):
            out[key] = data[key]
    for key in ("morning_retries", "odds_bytes", "xlsx_bytes"):
        n = data.get(key)
        if type(n) is int and 0 <= n < 10**12:
            out[key] = n
    for key in ("config_present", "workspace_ro", "workspace_mounted", "code_mounted"):
        if type(data.get(key)) is bool:
            out[key] = data[key]
    for key, pattern in (("code_sha", "[a-f0-9]{40}"), ("image_digest", "sha256:[a-f0-9]{64}")):
        if isinstance(data.get(key), str) and re.fullmatch(pattern, data[key]):
            out[key] = data[key]
    if stamp(data.get("deployed_at"), day):
        out["deployed_at"] = stamp(data["deployed_at"], day)
    for key in ("morning_error", "error", "task", "output"):
        if isinstance(data.get(key), str):
            out.update(signals(data[key]))
    return out


def read(fd, name, day):
    try:
        f = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
    except FileNotFoundError:
        return {"state": "missing"}
    with os.fdopen(f, "rb") as stream:
        info = os.fstat(f)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_size > LIMIT:
            raise ValueError("unsafe input")
        raw = stream.read(LIMIT + 1)
        if len(raw) > LIMIT:
            raise ValueError("oversize")
    if name.endswith(".json"):
        return project(json.loads(raw), day)
    events = []
    first = None
    marker = None
    for line in raw.decode("utf-8").splitlines():
        match = re.match(r"^(\d{4}-\d\d-\d\d[ T]\d\d:\d\d:\d\d(?:[.,]\d+)?(?:Z|[+-]\d\d:\d\d)?)\s+(.*)", line)
        if match and (at := stamp(match[1], day)):
            fields = signals(match[2])
            if fields:
                event = dict(at=at, **fields)
                if "exception" in fields and first is None:
                    first = event
                if "module_exit" in fields and marker is None:
                    marker = len(events)
                events.append(event)
    return {"first_observed_exception": first, "events": events[:40],
            "exit_context": [] if marker is None else events[max(0, marker-3):marker+4],
            "event_count": len(events)}


def collect(config, job, control):
    if config["agent_commit"] != job["commit_sha"] or ROOT.resolve(strict=True) != ROOT:
        raise ValueError("unreviewed installation or path")
    fd = os.open(ROOT, os.O_DIRECTORY | os.O_NOFOLLOW | os.O_RDONLY)
    report = {}
    try:
        for day in DAYS:
            report[day] = {}
            for stem in ("SCHEDULED_ATTEMPT", "morning_recovery", "initial", "review", "runtime"):
                control()
                ext = "log" if stem in ("initial", "review") else "json"
                report[day][stem] = read(fd, f"{stem}_{day}.{ext}", day)
    finally:
        os.close(fd)
    root = Path(config["state_dir"])
    dest = beneath(root, root / "jobs" / job["job_id"])
    dest.mkdir(parents=True, exist_ok=True)
    atomic_json(dest / "morning.json", report, mode=0o600)
    return {} if any("at" in v or v.get("event_count") for d in report.values()
                     for v in d.values()) else {"error_code": "NO_MORNING_EVIDENCE"}
