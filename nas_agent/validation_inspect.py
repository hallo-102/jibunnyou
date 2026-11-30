"""Read-only snapshot of the administrator-approved period comparison."""
from contextlib import contextmanager
from datetime import datetime, timezone
import errno
import hashlib
import os
from pathlib import Path
import re
import stat
from tempfile import TemporaryDirectory

from .files import atomic_json, beneath, isolated
from .schema import Rejected

KIND = "validation_inspect"
TARGET = "period-comparison-20261129"
RACEDAY = "20260809"
ROOT = Path("/volume1/keiba_nas_agent_validation") / TARGET
PROCESS = b"feature_exclusion"
PROC = Path("/proc")
GROUPS = {"exclusion", "run-107", "acceptance-20260809"}
REPORT = "validation-inspection.json"
ARTIFACT_NAMES = {f"validation-artifact-{i:02d}" for i in range(1, 17)}
TAIL_BYTES = 256 * 1024
ARTIFACT_BYTES = 64 * 1024 * 1024
CREDENTIAL_LINE = re.compile(r"(?i)password|passwd|secret|token|authorization|api[-_ ]?key|private[-_ ]?key|://[^ /]+@")


def relative_path(value):
    return (isinstance(value, str) and len(value) <= 1024 and "\\" not in value
            and all(0 < len(part) <= 255 and part not in {".", ".."} and part.isprintable()
                    for part in value.split("/")))


def validate_policy(policy):
    target = policy.get(KIND)
    if target is None and KIND not in policy["job_types"]:
        return
    if not isinstance(target, dict) or set(target) != {"folders", "logs", "artifacts"}:
        raise Rejected("INVALID_INSPECTION_POLICY")
    folders, logs, artifacts = (target[key] for key in ("folders", "logs", "artifacts"))
    if (not isinstance(folders, dict) or set(folders) != GROUPS
            or not all(isinstance(paths, list) and 1 <= len(paths) <= 8
                       and all(relative_path(path) for path in paths) for paths in folders.values())
            or not isinstance(logs, dict) or not 1 <= len(logs) <= 8
            or not isinstance(artifacts, dict) or not 1 <= len(artifacts) <= len(ARTIFACT_NAMES)
            or not set(artifacts) <= ARTIFACT_NAMES):
        raise Rejected("INVALID_INSPECTION_POLICY")
    allowed_folders = {path for paths in folders.values() for path in paths}
    for path in [*logs, *artifacts.values()]:
        if not relative_path(path) or not any(path.startswith(parent + "/") for parent in allowed_folders):
            raise Rejected("INVALID_INSPECTION_POLICY")
    if not any(path.startswith(parent + "/") for parent in folders["run-107"] for path in artifacts.values()):
        raise Rejected("INVALID_INSPECTION_POLICY")
    for markers in logs.values():
        if (not isinstance(markers, dict) or set(markers) != {"complete", "error"}
                or not all(isinstance(line, str) and 1 <= len(line) <= 512 and line == line.strip()
                           and line.isprintable() for line in markers.values())
                or markers["complete"] == markers["error"]):
            raise Rejected("INVALID_INSPECTION_POLICY")
    names = policy.get("artifact_exchange", {}).get("jobs", {}).get(KIND, [])
    if not {REPORT, *artifacts} <= set(names):
        raise Rejected("INSPECTION_EXCHANGE_REQUIRED")


@contextmanager
def open_entry(parent, relative, *, directory=False):
    """Anchor every lookup to an open directory and reject links at every component."""
    parts = relative.split("/")
    if not relative_path(relative):
        raise Rejected("UNSAFE_INSPECTION_PATH")
    fd = os.dup(parent)
    try:
        for index, part in enumerate(parts):
            flags = os.O_PATH | os.O_NOFOLLOW
            if directory or index < len(parts) - 1:
                flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_DIRECTORY
            child = os.open(part, flags, dir_fd=fd)
            os.close(fd)
            fd = child
        info = os.fstat(fd)
        if directory:
            yield fd, info
        else:
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                raise Rejected("UNSAFE_INSPECTION_PATH")
            # Open the checked inode, even if its original name is replaced.
            readable = os.open(f"/proc/self/fd/{fd}", os.O_RDONLY | os.O_NONBLOCK)
            try:
                yield readable, os.fstat(readable)
            finally:
                os.close(readable)
    finally:
        os.close(fd)


def entry_status(exc):
    if isinstance(exc, Rejected) or exc.errno in {errno.ELOOP, errno.ENOTDIR}:
        return "rejected"
    return "missing" if isinstance(exc, FileNotFoundError) else "unverifiable"


def inventory(root, path, control):
    files = []
    try:
        with open_entry(root, path, directory=True) as (fd, _):
            with os.scandir(fd) as entries:
                for index, entry in enumerate(entries):
                    control()
                    if index >= 4096:
                        return {"status": "unverifiable"}
                    info = entry.stat(follow_symlinks=False)
                    if stat.S_ISREG(info.st_mode) and info.st_nlink == 1:
                        files.append({"name": entry.name, "size": info.st_size,
                                      "modified_at": datetime.fromtimestamp(info.st_mtime, timezone.utc).isoformat()})
    except (OSError, Rejected) as exc:
        return {"status": entry_status(exc)}
    return {"status": "present", "files": sorted(files, key=lambda item: item["name"])}


def process_matches(argv):
    executable = argv[0].rsplit(b"/", 1)[-1]
    if PROCESS in executable:
        return True
    if re.fullmatch(rb"python(?:[0-9.]+)?", executable):
        for index, arg in enumerate(argv[1:], 1):
            if re.fullmatch(rb"-[bBdEhiIOPqRsSuvx]+", arg):
                continue
            if arg == b"-m":
                return len(argv) > index + 1 and PROCESS in argv[index + 1]
            return not arg.startswith(b"-") and PROCESS in arg.rsplit(b"/", 1)[-1]
    return False


def process_state(control):
    uncertain = False
    try:
        with (PROC / "self/mountinfo").open(encoding="ascii") as mounts:
            fields = (line.split() for line in mounts)
            proc_mounts = [row for row in fields if len(row) >= 10 and row[4] == str(PROC)]
        if not proc_mounts or any(row[-3] != "proc" or
                                  any(option.startswith("hidepid=") and option not in {"hidepid=0", "hidepid=off"}
                                      for option in row[-1].split(",")) for row in proc_mounts):
            uncertain = True
        with os.scandir(PROC) as entries:
            for entry in entries:
                if not entry.name.isascii() or not entry.name.isdecimal():
                    continue
                control()
                try:
                    with (Path(entry.path) / "cmdline").open("rb") as handle:
                        data = handle.read(TAIL_BYTES + 1)
                except ProcessLookupError:
                    continue
                except FileNotFoundError:
                    continue
                except OSError:
                    uncertain = True
                    continue
                if len(data) > TAIL_BYTES or (data and not data.endswith(b"\0")):
                    uncertain = True
                elif data and process_matches(data[:-1].split(b"\0")):
                    return "running"
    except (OSError, UnicodeError):
        return "unverifiable"
    return "unverifiable" if uncertain else "stopped"


def log_snapshot(root, path, markers, token):
    from .artifacts import TOKEN_PATTERN

    try:
        with open_entry(root, path) as (fd, info):
            offset = max(0, info.st_size - TAIL_BYTES)
            raw = os.pread(fd, TAIL_BYTES, offset)
            if len(raw) != min(info.st_size, TAIL_BYTES):
                return {"status": "unverifiable"}
            after = os.fstat(fd)
            stable = (info.st_size, info.st_mtime_ns) == (after.st_size, after.st_mtime_ns)
            if offset and os.pread(fd, 1, offset - 1) != b"\n":
                _, _, raw = raw.partition(b"\n")
    except (OSError, Rejected) as exc:
        return {"status": entry_status(exc)}
    chunks = raw.split(b"\n")
    lines = [line.decode("utf-8", errors="replace").rstrip("\r") for line in chunks[-51:-1]]
    last = next((line.strip() for line in reversed(lines) if line.strip()), "")
    outcome = "unknown"
    if stable and raw.endswith(b"\n"):
        outcome = next((key for key, value in markers.items() if last == value), "unknown")
    private_key = any("PRIVATE KEY-----" in line for line in lines)
    safe = ["[REDACTED]" if private_key or CREDENTIAL_LINE.search(line) or TOKEN_PATTERN.search(line)
            or (token and token in line) else line for line in lines]
    return {"status": "present", "outcome": outcome, "tail": safe}


def artifact_snapshot(root, path, output, control, token):
    from .artifacts import TOKEN_PATTERN

    total = 0
    checksum = hashlib.sha256()
    try:
        with open_entry(root, path) as (fd, info), output.open("xb") as staged:
            if info.st_size > ARTIFACT_BYTES:
                raise Rejected("INSPECTION_ARTIFACT_LIMIT")
            for block in iter(lambda: os.read(fd, 1024 * 1024), b""):
                control()
                total += len(block)
                if total > info.st_size:
                    raise Rejected("INSPECTION_ARTIFACT_CHANGED")
                checksum.update(block)
                staged.write(block)
            after = os.fstat(fd)
            if total != info.st_size or (after.st_mtime_ns, after.st_ctime_ns) != (info.st_mtime_ns, info.st_ctime_ns):
                raise Rejected("INSPECTION_ARTIFACT_CHANGED")
            # Allowlisted exports must be reviewed text files. Reject common credentials
            # on complete lines so matches cannot straddle a copy buffer boundary.
            with output.open("rb") as handle:
                while line := handle.readline(TAIL_BYTES + 1):
                    control()
                    content = line.decode("utf-8")
                    if (len(line) > TAIL_BYTES or "\0" in content or TOKEN_PATTERN.search(content)
                            or CREDENTIAL_LINE.search(content) or (token and token in content)):
                        raise Rejected("UNSAFE_INSPECTION_ARTIFACT")
    except (OSError, Rejected, UnicodeError) as exc:
        output.unlink(missing_ok=True)
        return {"status": "rejected" if isinstance(exc, UnicodeError) else entry_status(exc)}
    return {"status": "present", "sha256": checksum.hexdigest()}


def run(config, job, policy, control, token):
    if job["commit_sha"] != config["agent_commit"]:
        raise Rejected("INSPECTION_AGENT_COMMIT_MISMATCH")
    target = policy[KIND]
    validation_root = Path(config["validation_root"])
    workspace = beneath(validation_root, validation_root / job["job_id"])
    isolated(workspace, [ROOT])
    workspace.mkdir(mode=0o700)
    process = process_state(control)
    folders, logs, artifacts = {}, {}, {}
    root_status = "present"
    with TemporaryDirectory(dir=workspace) as temporary:
        staged = Path(temporary)
        base = os.open("/", os.O_RDONLY | os.O_DIRECTORY)
        try:
            with open_entry(base, ROOT.relative_to("/").as_posix(), directory=True) as (root, _):
                folders = {group: {path: inventory(root, path, control) for path in paths}
                           for group, paths in target["folders"].items()}
                logs = {path: log_snapshot(root, path, markers, token) for path, markers in target["logs"].items()}
                artifacts = {name: {"path": path, **artifact_snapshot(root, path, staged / name, control, token)}
                             for name, path in target["artifacts"].items()}
        except (OSError, Rejected) as exc:
            root_status = entry_status(exc)
        finally:
            os.close(base)
        observations = [*logs.values(), *artifacts.values(),
                        *(entry for group in folders.values() for entry in group.values())]
        outcomes = {item.get("outcome") for item in logs.values()}
        outcome = "unknown"
        if process == "stopped":
            if "error" in outcomes:
                outcome = "error"
            elif outcomes == {"complete"} and all(item["status"] == "present" for item in observations):
                outcome = "complete"
        atomic_json(staged / REPORT, {"root_status": root_status, "process": process, "outcome": outcome,
                                      "folders": folders, "logs": logs, "artifacts": artifacts}, mode=0o600)
        control()
        staged.rename(workspace / "output")
    hashes = {name: item["sha256"] for name, item in artifacts.items() if item["status"] == "present"}
    with (workspace / "output" / REPORT).open("rb") as handle:
        hashes[REPORT] = hashlib.file_digest(handle, "sha256").hexdigest()
    return {"summary": {"validation_process": process, "validation_outcome": outcome}, "artifacts_sha256": hashes}
