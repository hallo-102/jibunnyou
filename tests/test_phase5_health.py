from io import StringIO
import json
from types import SimpleNamespace

from nas_agent import backend, report


def test_health_resources_are_reported_without_paths(monkeypatch, tmp_path):
    monkeypatch.setattr(backend.os, "cpu_count", lambda: 8)
    monkeypatch.setattr(backend.os, "getloadavg", lambda: (1.25, 0.5, 0.25), raising=False)

    def memory(path, *, encoding):
        # 対象が固定のカーネル情報であることも確認する。
        assert str(path).replace("\\", "/") == "/proc/meminfo"
        assert encoding == "ascii"
        return StringIO("MemTotal: 4096000 kB\nMemAvailable: 2048000 kB\nSwapTotal: 123 kB\n")

    def disk(path):
        assert path == tmp_path
        return SimpleNamespace(total=4 * 2**40, free=3 * 2**40)

    monkeypatch.setattr(backend.Path, "open", memory)
    monkeypatch.setattr(backend.shutil, "disk_usage", disk)
    calls = []
    job = {"job_id": "health-fixture", "job_type": "healthcheck", "commit_sha": "a" * 40}
    result = backend.Backend({"state_dir": tmp_path}).run(job, {}, lambda: calls.append("control"))
    result["summary"]["absolute_path"] = str(tmp_path)
    row = {"job": json.dumps(job), "result": json.dumps(result), "issue_number": 1,
           "status": "SUCCEEDED", "request_hash": "b" * 64, "started_at": None,
           "finished_at": None, "heartbeat_at": None, "error_code": None}

    payload = report.record({"instance_id": "fixture"}, row)
    observed = payload["summary"]
    assert calls == ["control"]
    assert observed == {
        "architecture": result["summary"]["architecture"], "python_version": result["summary"]["python_version"],
        "cpu_logical_count": 8, "cpu_load_1m_milli": 1250, "memory_total_bytes": 4096000 * 1024,
        "memory_available_bytes": 2048000 * 1024, "disk_total_bytes": 4 * 2**40, "disk_free_bytes": 3 * 2**40,
    }
    assert payload["artifacts_sha256"] == {}
    row["status"] = "PENDING_FINALIZATION"
    assert report.record({"instance_id": "fixture"}, row)["summary"] == {}


def test_unavailable_resources_keep_identity_and_unsafe_fields_are_filtered(monkeypatch, tmp_path):
    def unavailable(*args, **kwargs):
        # 読み取れない指標は省略し、healthcheck自体は従来どおり完了させる。
        raise PermissionError

    monkeypatch.setattr(backend.os, "cpu_count", lambda: None)
    monkeypatch.setattr(backend.os, "getloadavg", unavailable, raising=False)
    monkeypatch.setattr(backend.Path, "open", unavailable)
    monkeypatch.setattr(backend.shutil, "disk_usage", unavailable)
    summary = backend.health_summary(tmp_path)
    assert set(summary) == {"architecture", "python_version"}
    attempted = {"summary": {"cpu_logical_count": True, "memory_total_bytes": -1,
                             "disk_total_bytes": 2**63, "disk_free_bytes": 10}}
    assert report.public_result(attempted, health=True)["summary"] == {"disk_free_bytes": 10}
    assert report.public_result(attempted)["summary"] == {}
