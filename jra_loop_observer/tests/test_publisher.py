from datetime import datetime, timedelta
import importlib.util
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from jra_loop_observer.desktop_monitor import publisher, state


BASELINE_FILE = os.environ.get("OBSERVER_BASELINE_PUBLISHER")
if BASELINE_FILE:
    spec = importlib.util.spec_from_file_location(
        "jra_loop_observer.desktop_monitor.baseline", BASELINE_FILE
    )
    baseline = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(baseline)


class PublisherTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.output = self.root / "data/output/continuous_improvement/live"
        self.status = self.output.parent / "status.json"
        self.status.parent.mkdir(parents=True)
        self.start = datetime(2026, 12, 9, 10, tzinfo=state.JST)
        self.now = self.start

    def read_snapshot(self):
        class Share:
            def __str__(share):
                return r"\\nas\docker\keiba_yosou_2026_nas"

            def __truediv__(share, path):
                return self.root / path

        with (
            patch.object(state, "Path", return_value=Share()),
            patch.object(state, "datetime", wraps=datetime) as reader_clock,
        ):
            reader_clock.now.return_value = self.now
            return state.collect(str(Share()), "20261209")

    def run_cycles(self, module, cycles, before_cycle, *, volatile):
        counts = dict(snapshot_writes=0, persistent_snapshot_writes=0, log_records=0)
        write_text = Path.write_text

        def count_snapshot(path, *args, **kwargs):
            result = write_text(path, *args, **kwargs)
            if path.parent == self.output and path.name.endswith(".json.tmp"):
                counts["snapshot_writes"] += 1
                # The unit test models the mount boundary. It uses a temporary
                # fixture directory for both runs and does not measure HDD I/O.
                counts["persistent_snapshot_writes"] += int(not volatile)
            return result

        def advance(seconds):
            nonlocal cycle
            self.assertEqual(seconds, 5)
            cycle += 1
            self.now += timedelta(seconds=seconds)
            if cycle == cycles:
                raise StopIteration
            before_cycle(cycle)

        cycle = 0
        args = ["publisher", "--root", str(self.root), "--output", str(self.output)]
        if volatile:
            args.append("--require-tmpfs")
        with (
            patch.object(sys, "argv", args),
            patch.object(publisher, "require_tmpfs") as guard,
            patch.object(Path, "write_text", count_snapshot),
            patch.object(module, "datetime") as publisher_clock,
            patch.object(module.time, "monotonic", side_effect=lambda: self.now.timestamp()),
            patch.object(module.time, "sleep", side_effect=advance),
            patch.object(module.logging, "exception") as error_log,
        ):
            publisher_clock.now.side_effect = lambda tz: self.now
            before_cycle(cycle)
            with self.assertRaises(StopIteration):
                module.main()
            if volatile:
                guard.assert_called_once_with(self.output)
            counts["log_records"] = error_log.call_count
            return counts

    def compare(self, cycles, before_cycle, expected_before, expected_after):
        # The preserved main loop attempts a disk publication every cycle and
        # logs every exception. An optional real baseline runs the same trace.
        if BASELINE_FILE:
            before = self.run_cycles(baseline, cycles, before_cycle, volatile=False)
            self.assertEqual(before, expected_before)
            for snapshot in self.output.glob("snapshot_*"):
                snapshot.unlink()
            self.now = self.start
        after = self.run_cycles(publisher, cycles, before_cycle, volatile=True)
        self.assertEqual(after, expected_after)
        old_writes = expected_before["persistent_snapshot_writes"] + expected_before["log_records"]
        new_writes = after["persistent_snapshot_writes"] + after["log_records"]
        self.assertLessEqual(new_writes * 10, old_writes)

    def test_no_state_change_and_minute_heartbeat(self):
        for changing in (False, True):
            with self.subTest(changing=changing):
                self.now = self.start
                for snapshot in self.output.glob("snapshot_*"):
                    snapshot.unlink()

                def before_cycle(cycle):
                    if cycle == 0 or (changing and cycle % 12 == 0):
                        self.status.write_text('{"checked_at": "%s"}' % self.now.isoformat())
                    if changing and cycle == 25:
                        self.status.write_text('{"checked_at": "%s", "days": {"20261209": {"frozen": true}}}'
                                               % (self.now - timedelta(seconds=5)).isoformat())
                    if changing and cycle == 26:
                        self.assertTrue(self.read_snapshot()["loop"]["days"]["20261209"]["frozen"])

                self.compare(
                    120, before_cycle,
                    dict(snapshot_writes=120, persistent_snapshot_writes=120, log_records=0),
                    dict(snapshot_writes=120, persistent_snapshot_writes=0, log_records=0),
                )
                self.assertEqual(len(list(self.output.glob("snapshot_*.json"))), 36)
                self.assertEqual(self.read_snapshot()["loop"]["checked_at"],
                                 (self.start + timedelta(seconds=540 if changing else 0)).isoformat())

    def test_sustained_error_stale_snapshot_and_restart(self):
        def before_cycle(cycle):
            if cycle == 0:
                self.status.write_text('{"healthy": true}')
            elif cycle == 1:
                self.status.write_text("{")
            elif cycle == 18:
                self.assertTrue(self.read_snapshot()["loop"]["healthy"])
            elif cycle == 19:
                with self.assertRaisesRegex(OSError, "90秒"):
                    self.read_snapshot()

        def restart_cycle(cycle):
            self.status.write_text('{"healthy": false}')

        def run(module, volatile):
            failure = self.run_cycles(module, 121, before_cycle, volatile=volatile)
            self.assertEqual(len(list(self.output.glob("snapshot_*.json"))), 1)
            recovered = self.run_cycles(module, 1, restart_cycle, volatile=volatile)
            snapshot = self.read_snapshot()
            self.assertFalse(snapshot["loop"]["healthy"])
            self.assertEqual(state.timestamp(snapshot["snapshot_published_at"]), self.now - timedelta(seconds=5))
            return {key: failure[key] + recovered[key] for key in failure}

        expected_before = dict(snapshot_writes=2, persistent_snapshot_writes=2, log_records=120)
        if BASELINE_FILE:
            self.assertEqual(run(baseline, False), expected_before)
            for snapshot in self.output.glob("snapshot_*"):
                snapshot.unlink()
            self.now = self.start
        after = run(publisher, True)
        self.assertEqual(after, dict(snapshot_writes=2, persistent_snapshot_writes=0, log_records=10))
        recovery_writes = after["persistent_snapshot_writes"] + after["log_records"]
        self.assertLessEqual(recovery_writes * 10, sum(
            expected_before[key] for key in ("persistent_snapshot_writes", "log_records")
        ))

    def test_mount_guard_rejects_disk_and_accepts_exact_tmpfs_bind(self):
        self.output.mkdir()
        device = self.output.stat().st_dev
        mount = f"50 40 {os.major(device)}:{os.minor(device)} / {self.output} rw - "
        with patch.object(Path, "read_text", return_value=mount + "ext4 /dev/sda rw"):
            with self.assertRaisesRegex(RuntimeError, "requires a tmpfs"):
                publisher.require_tmpfs(self.output)
        with patch.object(Path, "read_text", return_value=mount + "tmpfs tmpfs rw"):
            publisher.require_tmpfs(self.output)
            with self.assertRaisesRegex(RuntimeError, "requires a tmpfs"):
                publisher.require_tmpfs(self.output.parent)
