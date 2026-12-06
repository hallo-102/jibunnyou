"""Formal boundary tests with temporary evidence and the actual system clock."""
import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from .formal import FormalStore, read_capture, record_market_response
from .validation import digest, json_bytes


class FormalEvidenceTests(unittest.TestCase):
    def test_hashes_capture_and_exact_current_market_binding(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            now = datetime.now(timezone.utc)
            day, race = now.strftime("%Y%m%d"), "202606050212"
            quote = {"horse_no": 1, "popularity": 1, "odds": 2.1}
            raw = json_bytes([quote])
            hashes = record_market_response(root / "quote", day=day, race_id=race,
                                             source_url="https://www.jra.go.jp/test",
                                             fetch=lambda _: raw, parse=json.loads)
            path = root / "quote"
            dl = dict(day=day, race_id=race, lane="observed", market_sha256=hashes["market.json"],
                      input_sha256="b" * 64, runtime_source_sha256="c" * 64,
                      completed_at=datetime.now(timezone.utc).isoformat(),
                      rows=[dict(horse_no=1, rank=1, probability=0.6)])
            dl_path = root / "dl.json"
            dl_path.write_bytes(json_bytes(dl))
            expected = dict(market_sha256=hashes["market.json"], acquisition_log_sha256=hashes["acquisition.json"],
                            dl_sha256=digest(dl_path.read_bytes()), response_sha256=hashes["response.bin"],
                            input_sha256=dl["input_sha256"])
            args = (path / "market.json", path / "acquisition.json", dl_path, path / "response.bin", expected)
            opts = dict(day=day, race_id=race, horses={1}, start=now + timedelta(minutes=15),
                        provider="www.jra.go.jp", dl_runtime=dl["runtime_source_sha256"])
            _, rows, artifacts = read_capture(*args, **opts)
            self.assertEqual(rows, [dict(quote, raw_dl_rank=1, raw_dl_prob=0.6)])
            self.assertEqual(artifacts[-1], raw)
            with self.assertRaisesRegex(ValueError, "horse sets"):
                read_capture(*args, **dict(opts, horses={1, 2}))
            with self.assertRaisesRegex(ValueError, "clock / start"):
                read_capture(*args, **dict(opts, start=now))
            dl_path.write_bytes(json_bytes(dict(dl, market_sha256="d" * 64)))
            with self.assertRaisesRegex(ValueError, "do not match SHA256"):
                read_capture(*args, **opts)
            expected["dl_sha256"] = digest(dl_path.read_bytes())
            with self.assertRaisesRegex(ValueError, "recompute DL"):
                read_capture(*args, **opts)
            (path / "response.bin").write_bytes(b"changed")
            with self.assertRaisesRegex(ValueError, "do not match SHA256"):
                read_capture(*args, **opts)

    def test_formal_store_refuses_unapproved_and_trial_roots(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with self.assertRaisesRegex(ValueError, "separate formal root"):
                FormalStore(root / "trial")
            with self.assertRaises(FileNotFoundError):
                FormalStore(root / "formal")

    def test_scope_lock_keeps_an_exclusion_and_an_unfixed_race_distinct(self):
        from .accepted_gate.prototype import archive
        from .validation import preserve

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "formal"
            material = root / "evidence"
            material.mkdir(parents=True)
            start = max(datetime.now(timezone.utc) + timedelta(days=3),
                        datetime(2026, 12, 12, 10, tzinfo=timezone.utc))
            day = start.strftime("%Y%m%d")
            period = (start.date().isoformat(),) * 2
            races = [f"{day[:4]}06050101", f"{day[:4]}06050102"]
            cell = dict(day=day, venue="06", meeting=5, session=1, state="scheduled")

            def proof(label):
                data = f"isolated scope test {label}".encode()
                token = digest(data)
                (material / token).write_bytes(data)
                return dict(url="https://www.jra.go.jp/", source_version=label,
                            retrieved_at=datetime.now(timezone.utc).isoformat(),
                            artifact_sha256=token, state="confirmed_cards")

            body = dict(first=period[0], last=period[1], venues=["06"])
            scope = archive(material, "scope", dict(body, source=proof("scope"), cells=[cell]))
            table = archive(material, "table", dict(body, source=proof("table"), cells=[dict(cell, ids=races)]))
            rows = [
                dict(day=day, race_id=race, scheduled_start_at=start.isoformat(), race_class=kind,
                     exclude_reasons=excluded)
                for race, kind, excluded in zip(races, ("1勝", "新馬"), ([], ["新馬"]), strict=True)
            ]
            plan = archive(material, "plan", dict(days={day: proof("plan")}, rows=rows, events=[]))
            approval = dict(lane="formal", approval_reference="ISOLATED TEST FIXTURE", period=period,
                            dl_runtime_sha256="a" * 64, market_provider="www.jra.go.jp")
            for name, payload in (("plan", plan), ("table", table), ("official", scope)):
                raw = json_bytes(payload)
                approval[f"{name}_sha256"] = digest(raw)
                (material / digest(raw)).write_bytes(raw)
            preserve(root / "authorization", {"meta.json": json_bytes(approval)})
            runner = FormalStore(root)
            report = runner.report([dict(day=day, race_id=races[0], pre_save_failed=True)])
            self.assertFalse(report["formal_confirmed"])
            self.assertEqual(report["schedule_gate"]["expected"], 2)
            self.assertEqual(report["schedule_gate"]["daily"][day]["excluded"][0]["race_id"], races[1])
            self.assertEqual(report["coverage"]["gaps"][0]["reason"], "pre_save_failed")
            self.assertEqual(FormalStore(root).excluded, {(day, races[1])})
            changed = dict(approval, approval_reference="different")
            changed_bytes = json_bytes(changed)
            authorization = root / "authorization"
            (authorization / "meta.json").write_bytes(changed_bytes)
            (authorization / "manifest.json").write_bytes(json_bytes({"meta.json": digest(changed_bytes)}))
            with self.assertRaisesRegex(ValueError, "conflicting immutable bundle"):
                FormalStore(root)


    def test_batch_reports_hold_when_actual_clock_is_past_start(self):
        with tempfile.TemporaryDirectory() as directory:
            store = FormalStore.__new__(FormalStore)
            past = datetime.now(timezone.utc) - timedelta(days=1)
            day = past.strftime("%Y%m%d")
            race = "202606050201"
            store.keys = {(day, race)}
            store.cancelled = set()
            store.excluded = set()
            store.rows = {(day, race): {"scheduled_start_at": past.isoformat()}}
            source = Path(directory) / "archive.json"
            source.write_bytes(json_bytes(dict(day=day, mode="prospective")))
            holds = store.publish_predictions(source, {}, Path(directory), day, {race: ((), {})},
                                              training_master=Path(directory))
            self.assertEqual(holds, {race: {"state": "HOLD", "reason": "scheduled start has passed"}})

    def test_old_master_cannot_pass_next_week_freshness_gate(self):
        from openpyxl import Workbook
        from .formal import check_next_week_sources

        with tempfile.TemporaryDirectory() as directory:
            parent = Path(directory)
            master = parent / "master.xlsx"
            levels = parent / "levels.xlsx"
            book = Workbook()
            book.active.title = "20261130"
            book.save(master)
            book.save(levels)
            sha = digest(master.read_bytes())
            cutoff = "2026-12-12T06:00:00+09:00"
            generation = dict(training_master_sha256=sha, training_cutoff=cutoff)
            approved = dict(generation, race_levels_sha256=digest(levels.read_bytes()))
            with self.assertRaisesRegex(ValueError, "confirmed day 20261205"):
                check_next_week_sources("20261212", master, levels, generation, approved)
