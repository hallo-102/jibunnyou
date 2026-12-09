#!/usr/bin/env bash
set -Eeuo pipefail
umask 077

# 対象コミットと実機サービス名を固定する。
base=/volume1/keiba_nas_agent
code=$base/code
old=4f2590668e8d38b0fe5872f15c93d96c31cf3c5f
new=0adc0f2f74a8cb9dd960d5e3dfaeedb0ed898f79
branch=codex/nas-phase5-health-review
repo=https://github.com/hallo-102/jibunnyou.git
poller=nas-agent-health-poller.service
worker=nas-agent-health-worker.service
mode=${1:-}

die() { printf '%s\n' "$*" >&2; exit 1; }
g() (
    # バックアップは私有のまま、Gitの新規オブジェクトをサービスから読めるようにする。
    umask 022
    git -c "safe.directory=$code" -c core.hooksPath=/dev/null -C "$code" "$@"
)

[[ $EUID == 0 ]] || die 'Run locally as the existing NAS administrator.'
[[ $mode == preflight || $mode == deploy || $mode == rollback ]] || die 'Usage: nas-phase5-release.sh preflight | deploy <approved SHA> | rollback <backup directory>'
[[ $(realpath "$base") == "$base" && $(realpath "$code") == "$code" ]] || die 'Unexpected installation path.'
[[ -z $(g status --porcelain --untracked-files=all) ]] || die 'Live Git tree is dirty.'

from=$old
to=$new
if [[ $mode == rollback ]]; then
    from=$new
    to=$old
    backup=$(realpath -- "${2:?Specify the backup path}")
    [[ $backup == "$base/backups/phase5-"* && $(dirname "$backup") == "$base/backups" ]] || die 'Unexpected backup directory.'
    [[ $(<"$backup/old-sha") == "$old" && $(<"$backup/new-sha") == "$new" ]] || die 'Backup commit record mismatch.'
    for rel in nas_agent/README.md nas_agent/backend.py nas_agent/report.py tests/test_nas_agent.py; do
        reference=$backup/code-metadata/$rel
        [[ -f $reference && ! -L $reference ]] || die "Missing rollback file metadata: $rel"
    done
fi
[[ $(g rev-parse HEAD) == "$from" ]] || die 'Unexpected installation HEAD.'
if [[ $mode != rollback ]]; then
    systemctl is-active --quiet "$poller"
    systemctl is-active --quiet "$worker"
fi

# 実機設定のパスを使い、サービスのagent_commitと承認済みSHAを停止前に確認する。
layout=$(python3 - "$base" "$from" "$to" "$mode" <<'PY'
import json
from pathlib import Path
import sys

base, source, target, mode = Path(sys.argv[1]), *sys.argv[2:]
def item(path, *, directory=False):
    path = Path(path)
    if not path.is_absolute() or path.resolve(strict=True) != path or not path.is_relative_to(base):
        raise SystemExit("Unexpected live configuration path")
    if (not path.is_dir() if directory else not path.is_file()) or "\n" in str(path):
        raise SystemExit("Unexpected live configuration item")
    return path
configs = [json.loads(item(base / "config" / f"{role}.json").read_text()) for role in ("poller", "worker")]
if any(config["agent_commit"] != source for config in configs):
    raise SystemExit("poller/worker agent_commit does not match HEAD")
policy = item(configs[1]["policy_file"])
if mode != "rollback" and target not in json.loads(policy.read_text())["approved_commits"]:
    raise SystemExit("Register the reviewed new SHA in approved_commits through the existing admin process first")
spools = [item(config["spool_dir"], directory=True) for config in configs]
if spools[0] != spools[1]:
    raise SystemExit("Poller and worker spool paths differ")
for config in configs:
    print(item(config["state_dir"], directory=True))
print(spools[0])
print(policy)
PY
)
mapfile -t paths <<< "$layout"
[[ ${#paths[@]} == 4 ]] || die 'Incomplete live path validation.'
poll_state=${paths[0]}
work_state=${paths[1]}
spool=${paths[2]}
policy=${paths[3]}

if [[ $mode != rollback ]]; then
    # 読み取った参照とコミット親、全ファイルのバイト列を照合する。
    g fetch --no-tags "$repo" "refs/heads/$branch"
    [[ $(g rev-parse FETCH_HEAD) == "$new" && $(g rev-parse "$new^") == "$old" ]] || die 'Review branch commit mismatch.'
    expected_paths=$'nas_agent/README.md\nnas_agent/backend.py\nnas_agent/report.py\ntests/test_phase5_health.py'
    [[ $(g diff-tree --no-commit-id --name-only -r "$new") == "$expected_paths" ]] || die 'Unexpected review change paths.'
    while read -r expected file; do
        actual=$(g show "$new:$file" | sha256sum)
        [[ ${actual%% *} == "$expected" ]] || die "SHA-256 mismatch: $file"
    done <<'SUMS'
07c1d755d1e6a5de427f1272a2a99637075ca276e3971b830018db585122dcb2 nas_agent/backend.py
d37889d83ea44b8c715c35aad2e62cbdd40ca7167a399e9ec76387a3a12961f6 nas_agent/report.py
0e475f83fd434c47019874d666fd1fd720dd7ea94a8ba5d1815c1bc5d2ee8a19 nas_agent/README.md
0608577c7bc20c53bb9aca446e0d2d82b1dfee5439882f3117bfff252631403a tests/test_phase5_health.py
SUMS
fi

idle() {
    # 確定待ちの仕事も稼働中として扱い、台帳は読み取り専用で照会する。
    python3 - "$work_state/worker.sqlite" <<'PY'
import sqlite3
from pathlib import Path
import sys
with sqlite3.connect(Path(sys.argv[1]).as_uri() + "?mode=ro", uri=True, timeout=3) as db:
    active = db.execute("SELECT COUNT(*) FROM jobs WHERE status IN ('RUNNING','PENDING_FINALIZATION')").fetchone()[0]
if active:
    raise SystemExit(f"Active or pending-finalization jobs: {active}")
PY
}
idle
if [[ $mode == preflight ]]; then
    printf 'Preflight OK: %s -> %s\n' "$from" "$to"
    exit 0
fi
if [[ $mode == deploy && ${2:-} != "$new" ]]; then
    die 'Supply the exact commit after Linux regression and administrator approval.'
fi

set_revisions() {
    # 既存設定のagent_commitだけを更新し、所有者とパーミッションを引き継ぐ。
    python3 - "$base/config" "$from" "$to" "$1" <<'PY'
import json
import os
from pathlib import Path
import stat
import sys
import tempfile

directory, previous, candidate, target = Path(sys.argv[1]), *sys.argv[2:]
for role in ("poller", "worker"):
    path = directory / f"{role}.json"
    data = json.loads(path.read_text(encoding="utf-8"))
    if data["agent_commit"] not in (previous, candidate):
        raise SystemExit("An unrelated agent_commit was detected")
    if data["agent_commit"] == target:
        continue
    data["agent_commit"] = target
    info = path.stat()
    fd, temporary = tempfile.mkstemp(prefix=".phase5-", dir=directory)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as output:
            os.fchown(output.fileno(), info.st_uid, info.st_gid)
            os.fchmod(output.fileno(), stat.S_IMODE(info.st_mode))
            json.dump(data, output, ensure_ascii=False, indent=2)
            output.write("\n")
            output.flush()
            os.fsync(output.fileno())
        os.replace(temporary, path)
    finally:
        Path(temporary).unlink(missing_ok=True)
PY
}

start_services() {
    systemctl start "$poller" "$worker" &&
        systemctl is-active --quiet "$poller" &&
        systemctl is-active --quiet "$worker"
}
restore_code_metadata() {
    local rel
    for rel in nas_agent/README.md nas_agent/backend.py nas_agent/report.py; do
        chown --reference="$backup/code-metadata/$rel" "$code/$rel" &&
            chmod --reference="$backup/code-metadata/$rel" "$code/$rel" || return
    done
    if [[ -e $code/tests/test_phase5_health.py ]]; then
        chown --reference="$backup/code-metadata/tests/test_nas_agent.py" "$code/tests/test_phase5_health.py" &&
            chmod --reference="$backup/code-metadata/tests/test_nas_agent.py" "$code/tests/test_phase5_health.py" || return
    fi
}
changed=0
locked=0
recover() {
    local failure=$?
    trap - ERR
    set +e
    if [[ $locked == 1 ]]; then flock -u 9; fi
    if [[ $changed == 1 ]]; then
        if ! systemctl stop "$poller" "$worker" || ! g -c advice.detachedHead=false checkout --detach "$from" ||
            ! restore_code_metadata || ! set_revisions "$from"; then
            printf 'Recovery requires administrator inspection. Backup: %s\n' "${backup:-unavailable}" >&2
            exit "$failure"
        fi
    fi
    if start_services; then
        printf 'Operation failed. Services restarted at original SHA %s.\n' "$from" >&2
    else
        printf 'Service recovery failed. Backup: %s\n' "${backup:-unavailable}" >&2
    fi
    exit "$failure"
}
trap recover ERR
systemctl stop "$poller"

# workerと同じflockを使用し、最終照合から停止までの新規実行を防ぐ。
exec 9<"$work_state/worker.lock"
flock -n -x 9
locked=1
idle
systemctl stop "$worker"
flock -u 9
locked=0

if [[ $mode == deploy ]]; then
    # 両サービス停止中に既存の状態を退避し、実機unitとdrop-inの内容も記録する。
    [[ $(realpath "$base/backups") == "$base/backups" ]]
    backup=$(mktemp -d "$base/backups/phase5-XXXXXXXX")
    printf '%s\n' "$old" >"$backup/old-sha"
    printf '%s\n' "$new" >"$backup/new-sha"
    systemctl cat "$poller" "$worker" >"$backup/installed-units.txt"
    cp -a -- "$base/config" "$backup/config"
    cp -a -- "$policy" "$backup/policy.json"
    cp -a -- "$poll_state" "$backup/poller-state"
    cp -a -- "$work_state" "$backup/worker-state"
    cp -a -- "$spool" "$backup/spool"
    mkdir -p "$backup/code-metadata/nas_agent" "$backup/code-metadata/tests"
    cp -a -- "$code"/nas_agent/{README.md,backend.py,report.py} "$backup/code-metadata/nas_agent/"
    cp -a -- "$code/tests/test_nas_agent.py" "$backup/code-metadata/tests/"
fi

changed=1
g -c advice.detachedHead=false checkout --detach "$to"
restore_code_metadata
set_revisions "$to"
[[ $(g rev-parse HEAD) == "$to" && -z $(g status --porcelain --untracked-files=all) ]]
start_services
trap - ERR
printf 'Services active at %s\nBackup: %s\n' "$to" "$backup"
