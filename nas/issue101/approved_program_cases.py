"""Run against the patched NAS tree in isolation."""
import hashlib
import json
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock

import pytest

from scripts import jra_raceday as gate


def test_double_denial(monkeypatch):
    monkeypatch.delenv("KEIBA_APPROVED_PROGRAM_SHA256", raising=False)
    monkeypatch.setattr(gate.requests, "get", Mock(return_value=Mock(status_code=403, text="")))
    with pytest.raises(RuntimeError, match="daily=403 index=403"):
        gate.check_jra_raceday("20261213")


@pytest.mark.parametrize("case", ["ok", "expired", "changed", "unchecked", "wrong_day", "cancelled"])
def test_approved_program(tmp_path, monkeypatch, case):
    now = datetime(2026, 12, 13, 6, 45, tzinfo=timezone(timedelta(hours=9)))

    class Frozen(datetime):
        @classmethod
        def now(cls, tz):
            return now.astimezone(tz)

    monkeypatch.setattr(gate, "datetime", Frozen)
    monkeypatch.setattr(gate, "Path", lambda _: tmp_path.resolve())
    monkeypatch.setattr(gate.requests, "get", Mock(side_effect=AssertionError))
    monkeypatch.delenv("KEIBA_RACEDAY_CHECK_URL", raising=False)
    record = dict(
        date="20261213", revision="fixture-1", status=200,
        url="https://www.jra.go.jp/keiba/calendar2026/2026/12/1213.html",
        checked="2026-12-13T06:40:00+09:00",
        expires=(now if case == "expired" else now + timedelta(minutes=20)).isoformat(),
        changes_checked=case != "unchecked", all_venues_confirmed=True,
        cancelled=case == "cancelled",
        html="2026年12月12日 競馬番組" if case == "wrong_day" else "2026年12月13日 競馬番組",
    )
    raw = json.dumps(record).encode()
    pin = hashlib.sha256(raw).hexdigest()
    monkeypatch.setenv("KEIBA_APPROVED_PROGRAM_SHA256", pin)
    (tmp_path / "20261213.json").write_bytes(raw + (b" " if case == "changed" else b""))
    if case == "ok":
        result = gate.check_jra_raceday("20261213")
        assert result.is_raceday and result.source == "approved:" + pin
    else:
        with pytest.raises(RuntimeError):
            gate.check_jra_raceday("20261213")
