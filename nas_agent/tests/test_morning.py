import json
import pytest
from nas_agent import morning
from nas_agent.worker import Worker
from nas_agent.files import atomic_json
from nas_agent.schema import Rejected, parse_job, authorized
from test_operations import change_request
from test_worker_recheck import setup


def test_incident(setup, tmp_path, monkeypatch):
    config, api, _, _ = setup
    job, policy = change_request(config, api, job_type="morning_evidence",
                                 input_id="jst-dec-v1", raceday="20261213")
    config["agent_commit"] = job["commit_sha"]
    with pytest.raises(Rejected):
        parse_job(json.dumps(job | {"input_id": "other"}))
    assert not authorized(policy, job, "other", 42)
    root = tmp_path / "exchange"
    dest = root / "results"
    dest.mkdir(parents=True)
    policy["artifact_exchange"] = dict(root=str(root), destination=str(dest),
                                       jobs={"morning_evidence": ["morning.json"]})
    atomic_json(config["policy_file"], policy)
    monkeypatch.setattr(morning, "ROOT", tmp_path)
    (tmp_path / "review_20261213.log").write_text(
        "2026-12-13 06:39:59 HTTPError: 401\n2026-12-13 06:40:00 command=-m exit=1 output=\n"
        "2026-12-13 07:00:00 ReadTimeout Bearer SECRET\n2026-12-13 09:00:00 HTTPError: 403\n")
    atomic_json(tmp_path / "SCHEDULED_ATTEMPT_20261213.json",
                dict(at="2026-12-12T21:45:00Z", status="FAILED", token="SECRET"))
    Worker(config, api, None).cycle()
    raw = (dest / "recheck--succeeded/morning.json").read_text()
    assert "SECRET" not in raw and "HTTPError" not in raw
    data = json.loads(raw)["20261213"]
    assert data["SCHEDULED_ATTEMPT"]["status"] == "FAILED"
    assert data["review"]["exit_context"][1]["exception"] == "ReadTimeout"
    assert data["initial"]["state"] == "missing"


def test_limits():
    assert not morning.stamp("2026-12-11 06:45:00", "20261213")
    assert not morning.stamp("2026-12-13 09:00:00", "20261213")
    assert morning.stamp("2026-12-13 08:59:59", "20261213")


def test_refuse_link(tmp_path, monkeypatch):
    monkeypatch.setattr(morning, "ROOT", tmp_path)
    (tmp_path / "SCHEDULED_ATTEMPT_20261206.json").symlink_to(tmp_path / "other")
    with pytest.raises(OSError):
        morning.collect({"agent_commit": "test"}, {"commit_sha": "test"}, lambda: None)
