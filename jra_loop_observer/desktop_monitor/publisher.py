"""NAS上で新しい名前の観測ファイルを発行し、SMBの古い内容の再利用を避ける。"""
from __future__ import annotations

import argparse
from datetime import datetime
import json
import logging
import os
from pathlib import Path
import time

from .state import JST, collect


def publish(root: Path, output: Path) -> Path:
    now = datetime.now(JST)
    # NASのローカルパスから観測する。業務ファイルには書き込まない。
    snapshot = collect(str(root), now.strftime("%Y%m%d"))
    snapshot["snapshot_published_at"] = now.isoformat()
    output.mkdir(parents=True, exist_ok=True)
    name = now.strftime("snapshot_%Y%m%dT%H%M%S_") + str(time.time_ns()) + ".json"
    target = output / name
    temporary = output / (name + ".tmp")
    temporary.write_text(json.dumps(snapshot, ensure_ascii=False), encoding="utf-8")
    temporary.chmod(0o644)
    temporary.replace(target)
    # 同じ名前を上書きしない。ディレクトリ一覧が遅れても読めるよう2分以上保持する。
    files = sorted(output.glob("snapshot_*.json"))
    for expired in files[:-36]:
        expired.unlink(missing_ok=True)
    return target


def require_tmpfs(output: Path) -> None:
    # Check the actual container mount, including a host tmpfs passed through a bind.
    mountpoint = str(output.resolve())
    for char, escaped in (("\\", r"\134"), (" ", r"\040"), ("\t", r"\011"), ("\n", r"\012")):
        mountpoint = mountpoint.replace(char, escaped)
    device = output.stat().st_dev
    device_id = f"{os.major(device)}:{os.minor(device)}"
    for line in Path("/proc/self/mountinfo").read_text().splitlines():
        mount, filesystem = line.split(" - ", 1)
        fields = mount.split()
        if fields[4] == mountpoint and fields[2] == device_id and filesystem.split()[0] == "tmpfs":
            return
    raise RuntimeError(f"Snapshot output requires a tmpfs mount at {output}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, default=Path("/workspace"))
    parser.add_argument("--output", type=Path, default=Path("/observations"))
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--require-tmpfs", action="store_true")
    args = parser.parse_args()
    if args.require_tmpfs:
        require_tmpfs(args.output)
    logging.basicConfig(level=logging.INFO)
    last_error = None
    last_error_logged_at = 0.0
    while True:
        try:
            publish(args.root, args.output)
        except Exception as exc:
            error = (type(exc), str(exc))
            now = time.monotonic()
            # Docker's json-file log is persistent. Report the first failure and
            # keep reporting a sustained identical failure once per minute.
            if args.once or error != last_error or now - last_error_logged_at >= 60:
                logging.exception("monitor_observation_failed")
                last_error_logged_at = now
            last_error = error
            if args.once:
                raise
        else:
            last_error = None
        if args.once:
            return
        time.sleep(5)


if __name__ == "__main__":
    main()
