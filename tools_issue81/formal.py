"""Local, approval-gated entry points for independent evaluation."""
import json
import math
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlparse

from . import __main__ as cli
from .accepted_gate.gate import annotate, expectations, gate
from .accepted_gate.prototype import EXCLUSIONS, reconcile
from .dl_capture import verify_generation
from .independent import run
from .integration import snapshot_files
from .validation import STRATEGIES, csv_bytes, digest, json_bytes, preserve, read_csv

FIRST_ALLOWED_DAY = "20261212"


def read_artifact(path, expected):
    data = path.read_bytes()
    if digest(data) != expected:
        raise ValueError(f"source bytes do not match SHA256: {path.name}")
    return data


def record_market_response(folder, *, day, race_id, source_url, fetch, parse):
    """Wrap an already approved synchronous fetch; preserve bytes before using the quote."""
    response = fetch(source_url)
    complete = datetime.now(timezone.utc).isoformat()
    if not isinstance(response, bytes) or not response:
        raise ValueError("empty market response")
    quotes = json_bytes(dict(day=day, race_id=race_id, rows=parse(response)))
    log = dict(lane="observed", day=day, race_id=race_id, source_url=source_url,
               completed_at=complete, market_sha256=digest(quotes), response_sha256=digest(response))
    return preserve(folder, {"response.bin": response, "market.json": quotes, "acquisition.json": json_bytes(log)})


def read_capture(market_path, log_path, dl_path, response_path, expected, *, day, race_id, horses, start, provider, dl_runtime):
    response = read_artifact(response_path, expected["response_sha256"])
    market_bytes = read_artifact(market_path, expected["market_sha256"])
    log_bytes = read_artifact(log_path, expected["acquisition_log_sha256"])
    dl_bytes = read_artifact(dl_path, expected["dl_sha256"])
    market = json.loads(market_bytes)
    log = json.loads(log_bytes)
    dl = json.loads(dl_bytes)
    key = {"day": day, "race_id": race_id}
    if any(any(o.get(k) != v for k, v in key.items()) for o in (market, log, dl)):
        raise ValueError("market, acquisition log and DL must identify the same race")
    if (log.get("lane") != "observed" or log.get("market_sha256") != expected["market_sha256"]
            or log.get("response_sha256") != expected["response_sha256"]
            or urlparse(log.get("source_url", "")).scheme != "https"
            or urlparse(log.get("source_url", "")).hostname != provider):
        raise ValueError("acquisition log does not bind a real quote response")
    if (dl.get("lane") != "observed" or dl.get("market_sha256") != expected["market_sha256"]
            or dl.get("input_sha256") != expected["input_sha256"]
            or (dl.get("acquisition_log_sha256") is not None
                and dl["acquisition_log_sha256"] != expected["acquisition_log_sha256"])
            or dl.get("runtime_source_sha256") != dl_runtime):
        raise ValueError("recompute DL with the exact observed market and input workbook")
    observed, dl_at = (datetime.fromisoformat(value) for value in (log["completed_at"], dl["completed_at"]))
    now = datetime.now(timezone.utc)
    if (observed.utcoffset() is None or dl_at.utcoffset() is None
            or observed.astimezone(start.tzinfo).strftime("%Y%m%d") != day
            or not observed <= dl_at <= now < start):
        raise ValueError("invalid quote acquisition / DL / system clock / start sequence")
    quotes = cli.unique_map((r["horse_no"], r) for r in market["rows"])
    forecasts = cli.unique_map((r["horse_no"], r) for r in dl["rows"])
    if not horses or quotes.keys() != horses or forecasts.keys() != horses:
        raise ValueError("official entries, quote response and DL horse sets differ")
    rows = []
    for horse in sorted(horses):
        quote, forecast = quotes[horse], forecasts[horse]
        popularity, odds = quote["popularity"], quote["odds"]
        rank, prob = forecast["rank"], forecast["probability"]
        if (type(popularity) is not int or not 1 <= popularity <= len(horses)
                or type(rank) is not int or not 1 <= rank <= len(horses)
                or not math.isfinite(float(odds)) or float(odds) < 1 or not 0 <= float(prob) <= 1):
            raise ValueError("invalid popularity, odds or DL input")
        rows.append(dict(horse_no=horse, popularity=popularity, odds=float(odds),
                         raw_dl_rank=rank, raw_dl_prob=float(prob)))
    if len({r["raw_dl_rank"] for r in rows}) != len(rows):
        raise ValueError("DL ranks must uniquely identify the entire field")
    evidence = dict(key, lane="observed", source_sha256=expected["market_sha256"],
                    source_url=log["source_url"], acquisition_log_sha256=expected["acquisition_log_sha256"],
                    response_sha256=expected["response_sha256"], dl_sha256=expected["dl_sha256"], dl_completed_at=dl["completed_at"],
                    rows=[dict(r, observed_at=log["completed_at"]) for r in rows])
    return evidence, rows, (market_bytes, log_bytes, dl_bytes, response)


def check_next_week_sources(day, training_master, levels, generation, approved):
    """Require the pre-declared historical scope for every approved day."""
    if not approved:
        raise ValueError("day-specific master freshness policy is missing")
    from openpyxl import load_workbook

    if (approved["training_master_sha256"] != generation["training_master_sha256"]
            or approved["training_cutoff"] != generation["training_cutoff"]):
        raise ValueError("training master or cutoff differs from the pre-declared day policy")
    read_artifact(training_master, approved["training_master_sha256"])
    read_artifact(levels, approved["race_levels_sha256"])
    if day in {"20261212", "20261213"}:
        expected = {
            (f"2026120{4 + session}", f"2026{venue}{meeting:02}{session:02}{race:02}")
            for session in (1, 2) for venue, meeting in (("06", 5), ("07", 4), ("09", 5))
            for race in range(1, 13)
        }
    else:
        configured = approved.get("required_results", [])
        expected = {(row["day"], row["race_id"]) for row in configured}
        if not expected or len(expected) != len(configured):
            raise ValueError("independent required result scope is missing or duplicated")
    days = {date for date, _ in expected}
    if max(days) >= day or max(days) >= datetime.fromisoformat(approved["training_cutoff"]).strftime("%Y%m%d"):
        raise ValueError("required result scope reaches the prediction or training cutoff day")
    actual = set()
    master = load_workbook(training_master, read_only=True, data_only=True)
    try:
        for date in sorted(days):
            if date not in master:
                raise ValueError(f"training master lacks confirmed day {date}")
            rows = iter(master[date].values)
            header = next(rows)
            race, horse = (header.index(name) for name in ("レースID", "馬 番"))
            actual.update((date, str(row[race])) for row in rows if row[horse] is not None)
    finally:
        master.close()
    book = load_workbook(levels, read_only=True, data_only=True)
    try:
        rows = iter(book["races"].values)
        header = next(rows)
        race, date = (header.index(name) for name in ("race_id", "date"))
        found = {(str(row[date]), str(row[race])) for row in rows
                 if str(row[date]) in days}
    finally:
        book.close()
    if actual != expected or found != expected:
        raise ValueError("training master and race_levels must contain the complete approved result scope")


class FormalStore:
    """Read an already separately authorized local scope. No activation command."""

    def __init__(self, root):
        self.root = root.resolve()
        if self.root.name != "formal":
            raise ValueError("a separate formal root is required")
        approval = cli.verify_bundle(self.root / "authorization")
        if not approval.get("approval_reference") or approval.get("lane") != "formal":
            raise ValueError("external formal authorization is required")
        self.approval = approval
        cli.check_sha(approval["dl_runtime_sha256"], "reviewed DL runtime")
        if not approval.get("market_provider"):
            raise ValueError("approved market provider required")
        self.store = self.root / "records"
        self.evidence = self.root / "evidence"
        self.period = tuple(approval["period"])
        self.plan, self.table, self.official = (
            json.loads(read_artifact(self.evidence / approval[f"{name}_sha256"], approval[f"{name}_sha256"]))
            for name in ("plan", "table", "official")
        )
        _, self.keys, self.cancelled = expectations(
            self.table, self.plan, self.evidence, self.period, self.official,
        )
        if not self.keys or any(day < FIRST_ALLOWED_DAY for day, _ in self.keys):
            raise ValueError("historical review dates cannot enter the formal area")
        self.rows = cli.unique_map(((r["day"], r["race_id"]), r) for r in self.plan["body"]["rows"])
        scope = reconcile(self.plan, list(self.rows.values()), self.evidence)
        if not scope["official_confirmable"]:
            raise ValueError("incomplete or inconsistent authorized schedule")
        self.excluded = {key for day in scope["daily"].values() for key in day["excluded"]}
        if not self.keys - self.cancelled.keys() <= self.rows.keys() or self.rows.keys() - self.keys:
            raise ValueError("authorized ledger must preserve the official schedule")
        starts = []
        for key, row in self.rows.items():
            if key in self.cancelled:
                continue
            start = datetime.fromisoformat(row["scheduled_start_at"])
            if start.utcoffset() is None or start.strftime("%Y%m%d") != key[0]:
                raise ValueError("authorized scheduled start does not identify the event day")
            starts.append(start)
            allowed = {name for name in EXCLUSIONS if name in row["race_class"]}
            if set(row.get("exclude_reasons", [])) != allowed:
                raise ValueError("exclusions must match the pre-declared class")
        # Once written, even a correctly rehashed replacement approval must match.
        if not starts:
            raise ValueError("authorization has no scheduled race")
        receipt = self.root / "scope_lock"
        preserve(receipt, {"meta.json": json_bytes(approval)},
                 deadline=None if receipt.exists() else min(starts).isoformat())

    def publish_prediction(self, archive_manifest, files, adapter, race_id, day, capture_paths, hashes,
                           *, training_master):
        result = self.publish_predictions(archive_manifest, files, adapter, day,
                                          {race_id: (capture_paths, hashes)}, training_master=training_master)[race_id]
        if result["state"] == "HOLD":
            raise ValueError(result["reason"])
        return result["latch"]

    def publish_predictions(self, archive_manifest, files, adapter, day, captures, *, training_master):
        """Score a same-day batch once; publish each race before its individual boundary."""
        archive = json.loads(archive_manifest.read_bytes())
        if archive.get("day") != day or archive.get("mode") != "prospective":
            raise ValueError("current day prospective input archive required")
        verified, fresh, outcome = {}, {}, {}
        checked_sources = set()
        for race, (paths, hashes) in captures.items():
            key = (day, race)
            if key not in self.keys or key in self.excluded or key in self.cancelled:
                raise ValueError("race is outside the eligible pre-declared schedule")
            planned = self.rows[key]
            start = datetime.fromisoformat(planned["scheduled_start_at"])
            try:
                if datetime.now(timezone.utc) >= start:
                    raise ValueError("scheduled start has passed")
                dl = verify_generation(paths[2], training_master, adapter, self.approval["dl_runtime_sha256"])
                source_key = (dl["training_master_sha256"], dl["training_cutoff"])
                if source_key not in checked_sources:
                    check_next_week_sources(day, training_master, files["levels"], dl,
                                            self.approval.get("input_refresh", {}).get(day, {}))
                    checked_sources.add(source_key)
                evidence, rows, raw = read_capture(
                    *paths, hashes, day=day, race_id=race, horses=set(planned["horse_numbers"]), start=start,
                    provider=self.approval["market_provider"], dl_runtime=self.approval["dl_runtime_sha256"],
                )
                read_artifact(files["input"], hashes["input_sha256"])
            except (OSError, ValueError, KeyError) as error:
                outcome[race] = dict(state="HOLD", reason=str(error))
                continue
            fresh[race] = dict(source_sha256=hashes["market_sha256"], rows=rows)
            verified[race] = (start, planned, evidence, raw)

        if not fresh:
            return outcome
        with TemporaryDirectory(prefix="formal-capture-", dir=self.root) as temp:
            path = Path(temp)
            captured = path / "capture"
            ordered = sorted(verified, key=lambda item: verified[item][0])

            def retries():
                # Yield immediately so publication is not delayed by subsequent retries.
                for race in ordered:
                    if datetime.now(timezone.utc) >= verified[race][0]:
                        outcome[race] = dict(state="HOLD", reason="deadline passed before individual retry")
                        continue
                    isolated = path / f"retry-{race}"
                    try:
                        run(archive_manifest, files, adapter, isolated, fresh={"races": {race: fresh[race]}})
                    except (OSError, ValueError, KeyError, RuntimeError) as error:
                        outcome[race] = dict(state="HOLD", reason=str(error))
                    else:
                        yield race, isolated, datetime.now(timezone.utc)

            try:
                run(archive_manifest, files, adapter, captured, fresh={"races": fresh})
            except (OSError, ValueError, KeyError, RuntimeError):
                scored = retries()
            else:
                generated_at = datetime.now(timezone.utc)
                scored = ((race, captured, generated_at) for race in ordered)
            for race, captured, generated_at in scored:
                start, planned, evidence, raw = verified[race]
                try:
                    stamp = datetime.now(timezone.utc)
                    if not datetime.fromisoformat(evidence["dl_completed_at"]) <= generated_at <= stamp < start:
                        raise ValueError("scoring or publication finished outside the authorized start boundary")
                    seal = dict(day=day, race_id=race, id="independent", eligible=True,
                                race_class=planned["race_class"], scheduled_start_at=start.isoformat(),
                                generated_at=generated_at.isoformat(), decision_at=stamp.isoformat(),
                                fixed_at=stamp.isoformat())
                    snapshot = snapshot_files(captured, files["prediction"], seal, evidence, trial=False)
                    for name, data in snapshot.items():
                        (path / name).write_bytes(data)
                    preserve(self.root / "captures" / day / race, dict(
                        zip(("market.json", "acquisition.json", "dl.json", "response.bin"), raw, strict=True),
                        **{"scoring_meta.json": (captured / "meta.json").read_bytes()},
                    ), deadline=start.isoformat())
                    cli.save_pre(self.store, path, formal=True)
                    pre = cli.bundle(self.store, "pre_race", seal)
                    decisions = read_csv(pre / "decisions.csv")
                    if ({r["strategy_id"] for r in decisions} != set(STRATEGIES) or len(decisions) != len(STRATEGIES)
                            or any(r["reason"] == "actual_model_mismatch" for r in decisions)):
                        raise ValueError("incomplete or unapproved strategy generation")
                    latch = cli.freeze_pre(self.store, dict(day=day, race_id=race, snapshot_id=seal["id"]), formal=True)
                    outcome[race] = dict(state="FIXED", latch=latch)
                except (OSError, ValueError, KeyError) as error:
                    outcome[race] = dict(state="HOLD", reason=str(error))
        return outcome

    def publish_result(self, source, artifact, artifact_sha):
        raw = read_artifact(artifact, artifact_sha)
        meta = json.loads((source / "meta.json").read_bytes())
        key = (meta["day"], meta["race_id"])
        if key not in self.keys or key in self.excluded:
            raise ValueError("result is outside the authorized scope")
        if meta.get("lane") != "formal":
            raise ValueError("explicit formal result provenance required")
        acquired = datetime.fromisoformat(meta["acquired_at"])
        start = datetime.fromisoformat(self.rows[key]["scheduled_start_at"])
        endpoint = urlparse(meta["source"])
        if (endpoint.scheme != "https" or endpoint.hostname not in {"www.jra.go.jp", "jra.jp", "sp.jra.jp", "app.jra.jp"}
                or endpoint.path != "/JRADB/accessS.html"):
            raise ValueError("authorized official result endpoint required")
        if acquired.utcoffset() is None or not start < acquired <= datetime.now(timezone.utc):
            raise ValueError("result acquisition must be after start and before publication")
        rows = json.loads(raw)
        if (rows["day"], rows["race_id"], rows["id"], rows["source"], rows["acquired_at"]) != (
                *key, meta["id"], meta["source"], meta["acquired_at"]):
            raise ValueError("result revision does not match the acquired extract")
        if (meta.get("official_refund") is not None
                and meta["official_refund"].get("source_sha256") != artifact_sha):
            raise ValueError("refund provenance does not match the acquired result extract")
        if any(rows.get(name) != meta.get(name) for name in ("race_state", "actual_start_at", "full_refund_confirmed")):
            raise ValueError("result state differs from the acquired extract")
        matching = ("results.csv", "payouts.csv")
        if any((source / name).read_bytes() != csv_bytes(rows[name], rows[name + "_columns"])
               for name in matching):
            raise ValueError("result rows differ from the acquired result extract")
        if rows.get("official_refund_status") != (meta.get("official_refund") or {}).get("status", "UNKNOWN"):
            raise ValueError("refund state differs from the acquired result extract")
        if rows.get("official_refund_horses", []) != (meta.get("official_refund") or {}).get("horse_numbers", []):
            raise ValueError("refund horse numbers differ from the acquired result extract")
        preserve(self.root / "result_sources" / meta["day"] / meta["race_id"] / cli.checked_id(meta["id"]),
                 {"result.json": raw})
        return cli.save_post(self.store, source, formal=True)

    def report(self, index):
        if any((r["day"], r["race_id"]) not in self.keys for r in index):
            raise ValueError("index contains a race outside the authorized scope")
        runtime = cli.evaluate(self.store, index, formal=True)
        checked = gate(self.plan, index, self.table, self.evidence, runtime,
                       period=self.period, official=self.official)
        hold_races = {(r["day"], r["race_id"]) for r in runtime["collection_status"] if r["decision"] == "HOLD"}
        if hold_races:
            checked.update(confirmed=False, provisional=True)
            for day, _ in hold_races:
                checked["daily"][day].update(confirmed=False, provisional=True)
        runtime.update(schedule_gate=checked, formal_confirmed=checked["confirmed"],
                       formal_holds=[dict(day=day, race_id=race) for day, race in sorted(hold_races)])
        return annotate(runtime, checked)
