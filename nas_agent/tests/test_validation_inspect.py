import errno
import hashlib
import json
from datetime import timedelta
from pathlib import Path

import pytest

from nas_agent import validation_inspect as inspection
from nas_agent.config import load_policy
from nas_agent.files import atomic_json
from nas_agent.schema import Rejected, parse_job, request, utcnow
from nas_agent.worker import Worker
from test_full_feature_audit import JobIssue


@pytest.fixture
def job_setup(tmp_path, monkeypatch):
    monkeypatch.setattr("nas_agent.files.validate_admin_file", lambda *args: None)
    root = tmp_path / "originals"
    monkeypatch.setattr(inspection, "ROOT", root)
    proc = tmp_path / "proc"
    (proc / "self").mkdir(parents=True)
    (proc / "self/mountinfo").write_text(f"1 0 0:1 / {proc} rw - proc proc rw\n")
    monkeypatch.setattr(inspection, "PROC", proc)
    for folder in ("exclusion", "run-107", "acceptance-20260809"):
        (root / folder).mkdir(parents=True)
    log = root / "exclusion/run.log"
    log.write_text("".join(f"line {i}\n" for i in range(60)) + "Bearer private-value\nFINISHED\n")
    artifact = root / "run-107/races.csv"
    artifact.write_text("race,score\nA,10\n")
    exchange = tmp_path / "exchange" / "out"
    exchange.mkdir(parents=True)
    commit = "1" * 40
    job = {"schema_version": 1, "job_type": inspection.KIND, "job_id": "inspect-test",
           "input_id": inspection.TARGET, "raceday": inspection.RACEDAY, "scope": "offline",
           "commit_sha": commit, "expires_at": (utcnow() + timedelta(hours=1)).isoformat()}
    issue = JobIssue({"number": 61, "title": "[NAS-JOB] inspect-test", "body": json.dumps(job),
                      "state": "open", "user": {"id": 42, "login": "tester"}})
    policy = {"schema_version": 1, "repository": "hallo-102/jibunnyou",
              "production_root": str(tmp_path / "production"), "inputs": {},
              "requester_ids": [42], "job_types": [inspection.KIND], "approved_commits": [commit],
              "approved_requests": [request(issue.document)[1]],
              "limits": {"timeout_seconds": 60, "cpus": 1, "memory_mb": 256, "pids": 32},
              inspection.KIND: {
                  "folders": {kind: [kind] for kind in inspection.GROUPS},
                  "logs": {"exclusion/run.log": {"complete": "FINISHED", "error": "FAILED"}},
                  "artifacts": {"validation-artifact-01": "run-107/races.csv"},
              },
              "artifact_exchange": {"root": str(exchange.parent), "destination": str(exchange),
                                    "jobs": {inspection.KIND: [inspection.REPORT, "validation-artifact-01"]}}}
    config = {"state_dir": tmp_path / "state", "spool_dir": tmp_path / "spool", "validation_root": tmp_path / "work",
              "policy_file": tmp_path / "policy.json", "agent_commit": commit, "instance_id": "0123456789abcdef"}
    config["state_dir"].mkdir()
    config["validation_root"].mkdir()
    atomic_json(config["policy_file"], policy)
    atomic_json(config["spool_dir"] / "inbox/61.json", {"issue_number": 61})
    return root, proc, log, artifact, exchange, issue, policy, config


def test_individual_approval_report_and_exchange(job_setup):
    _, _, log, artifact, exchange, issue, policy, config = job_setup
    saved_log, saved_artifact = log.read_bytes(), artifact.read_bytes()
    approved = policy["approved_requests"].pop()
    atomic_json(config["policy_file"], policy)
    worker = Worker(config, issue, None)
    worker.cycle()
    assert worker.state.get("inspect-test")["status"] == "WAIT_APPROVAL"
    assert not list(exchange.iterdir())
    policy["approved_requests"].append(approved)
    atomic_json(config["policy_file"], policy)
    worker.cycle()
    worker.cycle()  # A terminal retry is idempotent.
    payload = json.loads((config["spool_dir"] / "outbox/61.json").read_text())
    assert payload["status"] == "SUCCEEDED"
    assert payload["summary"] == {"validation_process": "stopped", "validation_outcome": "complete",
                                  "validation_delivery": "delivered"}
    assert "artifacts_sha256" not in payload
    assert "races.csv" not in str(payload)
    bundle = exchange / "inspect-test--succeeded"
    detail = json.loads((bundle / inspection.REPORT).read_text())
    metadata = detail["folders"]["run-107"]["run-107"]["files"][0]
    assert metadata["name"] == "races.csv"
    assert metadata["size"] == len(saved_artifact)
    assert metadata["modified_at"].endswith("+00:00")
    tail = detail["logs"]["exclusion/run.log"]["tail"]
    assert len(tail) == 50
    assert tail[-2:] == ["[REDACTED]", "FINISHED"]
    for line in (bundle / "SHA256SUMS").read_text().splitlines():
        checksum, name = line.split("  ")
        assert hashlib.sha256((bundle / name).read_bytes()).hexdigest() == checksum
    assert (bundle / "validation-artifact-01").read_bytes() == artifact.read_bytes() == saved_artifact
    assert log.read_bytes() == saved_log


@pytest.mark.parametrize("arg", ["../outside", "/etc/passwd", "run-107/../../outside"])
def test_paths_are_rejected(job_setup, arg):
    _, _, _, _, _, issue, policy, config = job_setup
    job = json.loads(issue.document["body"])
    with pytest.raises(Rejected, match="INVALID_SCHEMA"):
        parse_job(json.dumps(dict(job, path=arg)))
    policy[inspection.KIND]["artifacts"]["validation-artifact-01"] = arg
    atomic_json(config["policy_file"], policy)
    with pytest.raises(Rejected, match="INVALID_INSPECTION_POLICY"):
        load_policy(config["policy_file"])


def test_reject_symlink_and_hardlink(job_setup, tmp_path):
    root, _, log, artifact, exchange, issue, _, config = job_setup
    outside = tmp_path / "outside"
    outside.write_text("outside contents\n")
    artifact.unlink()
    artifact.hardlink_to(outside)
    log.unlink()
    log.symlink_to(outside)
    (root / "acceptance-20260809").rmdir()
    (root / "acceptance-20260809").symlink_to(tmp_path)
    Worker(config, issue, None).cycle()
    bundle = exchange / "inspect-test--succeeded"
    report = json.loads((bundle / inspection.REPORT).read_text())
    assert report["logs"]["exclusion/run.log"] == {"status": "rejected"}
    assert report["folders"]["acceptance-20260809"]["acceptance-20260809"] == {"status": "rejected"}
    assert report["artifacts"]["validation-artifact-01"]["status"] == "rejected"
    assert report["outcome"] == "unknown"
    assert not (bundle / "validation-artifact-01").exists()


@pytest.mark.parametrize("visibility,expected", [
    ("match", "running"), ("other", "stopped"), ("hidepid", "unverifiable"), ("denied", "unverifiable"),
])
def test_process_visibility(job_setup, monkeypatch, visibility, expected):
    _, proc, _, _, _, _, _, _ = job_setup
    (proc / "123").mkdir()
    cmdline = proc / "123/cmdline"
    cmdline.write_bytes(b"/usr/bin/python3\0/safe/feature_exclusion.py\0" if visibility == "match"
                        else b"/usr/bin/grep\0feature_exclusion\0")
    if visibility == "hidepid":
        (proc / "self/mountinfo").write_text(f"1 0 0:1 / {proc} rw - proc proc rw,hidepid=2\n")
    if visibility == "denied":
        real_open = Path.open

        def deny(path, *args, **kwargs):
            if path == cmdline:
                raise PermissionError(errno.EACCES, "denied")
            return real_open(path, *args, **kwargs)

        monkeypatch.setattr(Path, "open", deny)
    assert inspection.process_state(lambda: None) == expected


def test_error_requires_terminal_evidence(job_setup):
    _, _, log, _, exchange, issue, _, config = job_setup
    log.write_text("FAILED\n")
    worker = Worker(config, issue, None)
    worker.cycle()
    report = json.loads((exchange / "inspect-test--succeeded" / inspection.REPORT).read_text())
    assert report["outcome"] == "error"


def test_exchange_retries_after_provisioning(job_setup):
    _, _, _, _, exchange, issue, _, config = job_setup
    exchange.rmdir()
    worker = Worker(config, issue, None)
    worker.cycle()
    outbox = config["spool_dir"] / "outbox/61.json"
    assert json.loads(outbox.read_text())["summary"]["validation_delivery"] == "pending"
    exchange.mkdir()
    worker.cycle()
    assert json.loads(outbox.read_text())["summary"]["validation_delivery"] == "delivered"
    assert (exchange / "inspect-test--succeeded" / "SHA256SUMS").is_file()


def test_policy_change_before_finalization_blocks_delivery(job_setup, monkeypatch):
    _, _, _, _, exchange, issue, policy, config = job_setup
    from nas_agent import worker as worker_module

    inspect = worker_module.run_inspection

    def changed(*args):
        result = inspect(*args)
        policy[inspection.KIND]["logs"]["exclusion/run.log"]["complete"] = "CHANGED"
        atomic_json(config["policy_file"], policy)
        return result

    monkeypatch.setattr(worker_module, "run_inspection", changed)
    worker = Worker(config, issue, None)
    worker.cycle()
    assert worker.state.get("inspect-test")["status"] == "INTERRUPTED"
    assert not list(exchange.iterdir())
