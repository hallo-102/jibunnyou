"""Command-line collection, resumption, and CSV export."""
import argparse
import csv
import hashlib
import json
import math
import os
import re
import sys
import time
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from tempfile import NamedTemporaryFile

from filelock import FileLock, Timeout
from playwright.sync_api import Error as BrowserError, sync_playwright

from .browser import AccessDenied, Browser, ConnectionUnavailable, FetchError
from .parser import OutOfScope, ParseError, VENUES, normalize, parse_result


KEYS = ["race_id", "day", "venue", "race_no"]
METADATA = KEYS + ["source_url", "fetched_at", "html_sha256"]
EXPORTS = {
    "finishes": ["horse_no", "finish_rank", "status", "dead_heat",
                 "final_popularity", "final_win_odds"],
    "payouts": ["combination", "payout_yen", "payout_status"],
}


@dataclass(frozen=True)
class Target:
    race_id: str
    day: date
    venue: str
    race_no: int

    @property
    def identity(self):
        return self.day.isoformat(), self.venue, self.race_no

    def metadata(self):
        return {**asdict(self), "day": self.day.isoformat()}


def now():
    return datetime.now(UTC).isoformat()


def load_targets(path):
    targets = {}
    identities = {}
    issues = []
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        if not set(KEYS) <= set(reader.fieldnames or []):
            raise ValueError("入力CSVには race_id, day, venue, race_no が必要です")
        for row in reader:
            try:
                race_id, raw_day, venue, number = [normalize(row[key] or "") for key in KEYS]
                parsed_day = date.fromisoformat(raw_day.replace("/", "-"))
                venue = venue.removesuffix("競馬場")
                race_no = int(number.removesuffix("R"))
                if (not re.fullmatch(r"[0-9]{12}", race_id)
                        or race_id[:8] != parsed_day.strftime("%Y%m%d")
                        or venue not in VENUES or not 1 <= race_no <= 12):
                    raise ValueError("race_id、開催日、競馬場またはレース番号が対象形式と異なります")
                target = Target(race_id, parsed_day, venue, race_no)
                if (race_id in targets and targets[race_id] != target
                        or target.identity in identities and identities[target.identity] != race_id):
                    raise ValueError("レースIDと開催日・競馬場・レース番号の対応が重複しています")
                targets[race_id] = target
                identities[target.identity] = race_id
            except (ValueError, TypeError) as exc:
                issues.append({"line": reader.line_num, "race_id": row["race_id"],
                               "status": "out_of_scope", "reason": str(exc)})
    return list(targets.values()), issues


def atomic_write(path, write):
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(mode="w", encoding="utf-8", newline="", dir=path.parent,
                            delete=False) as stream:
        temp = Path(stream.name)
        try:
            write(stream)
            stream.flush()
            os.fsync(stream.fileno())
            stream.close()
            temp.replace(path)
        finally:
            temp.unlink(missing_ok=True)


def save_json(path, data):
    atomic_write(path, lambda stream: json.dump(data, stream, ensure_ascii=False, indent=2))


def digest(html):
    return hashlib.sha256(html.encode("utf-8")).hexdigest()


def cached(path, target):
    if not path.exists():
        return None
    data = json.loads(path.read_text(encoding="utf-8"))
    if any(data[key] != value for key, value in target.metadata().items()):
        raise OutOfScope("キャッシュの開催情報が入力と一致しません")
    if data["html_sha256"] != digest(data.pop("html")):
        raise ParseError("キャッシュのHTMLハッシュが一致しません")
    return data


def append_event(path, event):
    with path.open("a", encoding="utf-8") as stream:
        stream.write(json.dumps({"at": now(), **event}, ensure_ascii=False) + "\n")


def export(output, records):
    for name, fields in EXPORTS.items():
        def write(stream):
            writer = csv.DictWriter(stream, fieldnames=METADATA + fields)
            writer.writeheader()
            for data in records:
                metadata = {key: data[key] for key in METADATA}
                writer.writerows({**metadata, **row} for row in data[name])
        atomic_write(output / f"{name}.csv", write)


def collect(args, targets, issues):
    output = args.output
    output.mkdir(parents=True, exist_ok=True)
    events = output / "events.jsonl"
    records = []
    failures = len(issues)
    pending = []
    stopped = None
    denials = 0
    for issue in issues:
        append_event(events, issue)
    save_json(output / "state.json", {"status": "running", "started_at": now()})
    try:
        for target in targets:
            path = output / "races" / f"{target.race_id}.json"
            try:
                data = cached(path, target)
            except (OutOfScope, ParseError, KeyError, ValueError, TypeError) as exc:
                status = "out_of_scope" if isinstance(exc, OutOfScope) else "parse_failed"
                append_event(events, {**target.metadata(), "status": status, "reason": str(exc)})
                failures += 1
                continue
            if data is None:
                pending.append((target, path))
            else:
                records.append(data)
        if pending:
            with sync_playwright() as playwright:
                browser = playwright.chromium.launch(executable_path=args.chromium)
                try:
                    source = Browser(browser.new_page(locale="ja-JP"))
                    for index, (target, path) in enumerate(pending):
                        if index:
                            time.sleep(args.delay)
                        status = "collected"
                        reason = None
                        try:
                            url, html = source.fetch(target)
                            denials = 0
                            finishes, payouts = parse_result(html, target.identity)
                            data = {**target.metadata(), "source_url": url, "fetched_at": now(),
                                    "html_sha256": digest(html), "html": html,
                                    "finishes": finishes, "payouts": payouts}
                            save_json(path, data)
                            del data["html"]
                            records.append(data)
                        except AccessDenied as exc:
                            denials += 1
                            status, reason = "fetch_failed", str(exc)
                            if denials >= 2:
                                stopped = reason
                        except ConnectionUnavailable as exc:
                            status, reason = "fetch_failed", str(exc)
                            stopped = reason
                        except (FetchError, OutOfScope, ParseError) as exc:
                            denials = 0
                            status = ("out_of_scope" if isinstance(exc, OutOfScope) else
                                      "parse_failed" if isinstance(exc, ParseError) else "fetch_failed")
                            reason = str(exc)
                        failures += status != "collected"
                        append_event(events, {**target.metadata(), "status": status, "reason": reason})
                        if stopped:
                            break
                finally:
                    browser.close()
    except BrowserError as exc:
        stopped = str(exc)
        append_event(events, {"status": "fetch_failed", "reason": stopped})
    except KeyboardInterrupt:
        stopped = "ユーザーによる中断"
    except OSError as exc:
        stopped = str(exc)
        raise
    finally:
        export(output, sorted(records, key=lambda data: (data["day"], data["venue"], data["race_no"])))
        save_json(output / "state.json", {
            "status": "stopped" if stopped else "completed_with_errors" if failures else "completed",
            "reason": stopped, "target_count": len(targets), "collected_count": len(records),
            "failure_count": failures, "updated_at": now(),
        })
    if stopped:
        print(stopped, file=sys.stderr)
    return 2 if stopped or failures else 0


def main():
    parser = argparse.ArgumentParser(description="JRA公式の確定結果を対象CSVに沿って収集します")
    parser.add_argument("targets", type=Path)
    parser.add_argument("--output", type=Path, required=True, help="確定結果専用の出力フォルダ")
    parser.add_argument("--delay", type=float, default=4, help="レース間隔（最低3秒）")
    parser.add_argument("--chromium", help="既存の Chromium 実行ファイル")
    args = parser.parse_args()
    if not math.isfinite(args.delay) or args.delay < 3:
        parser.error("--delay は有限の数値で3秒以上を指定してください")
    if args.output.resolve() == args.targets.resolve().parent:
        parser.error("--output には入力CSVの親フォルダとは別の専用フォルダを指定してください")
    try:
        targets, issues = load_targets(args.targets)
        args.output.mkdir(parents=True, exist_ok=True)
        with FileLock(args.output / ".collector.lock", timeout=0):
            return collect(args, targets, issues)
    except Timeout:
        parser.exit(2, "出力フォルダは別の収集プロセスが使用中です\n")
    except (OSError, ValueError) as exc:
        parser.exit(2, f"{exc}\n")


if __name__ == "__main__":
    sys.exit(main())
