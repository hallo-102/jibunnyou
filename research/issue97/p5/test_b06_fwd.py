from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import b06_fwd as fwd
from tools_issue81.accepted_gate.prototype import archive
from tools_issue81.validation import csv_bytes


class ForwardTest(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        self.formal, self.ledger, self.receipt = (root / name for name in ("formal", "b06-fwd", "receipt.json"))
        self.start = max(fwd.now() + timedelta(days=2), datetime(2026, 12, 12, tzinfo=timezone.utc))
        self.before = self.start - timedelta(minutes=20)
        self.day = self.start.strftime("%Y%m%d")
        self.race = self.day[:4] + "06050101"
        self.key = self.day, self.race
        self.identity = dict(day=self.day, race_id=self.race)
        self.month = self.start.strftime("%Y-%m")
        clock = patch.object(fwd, "now", return_value=self.before)
        self.clock = clock.start()
        self.addCleanup(clock.stop)
        self.store = self.formal / "records" / self.day / self.race
        self.pre = self.store / "pre_race" / "frozen"
        self.horses = list(range(1, 6))
        material = self.formal / "evidence"
        material.mkdir(parents=True)

        def proof(label):
            raw = label.encode()
            token = fwd.digest(raw)
            (material / token).write_bytes(raw)
            return dict(url="https://www.jra.go.jp/", source_version=label,
                        retrieved_at=self.before.isoformat(), artifact_sha256=token, state="confirmed_cards")

        date = self.start.date().isoformat()
        period = dict(first=date, last=date, venues=["06"])
        cell = dict(day=self.day, venue="06", meeting=5, session=1, state="scheduled")
        plan = archive(material, "plan", dict(days={self.day: proof("entries")}, rows=[
            dict(self.identity, scheduled_start_at=self.start.isoformat(), race_class="1勝",
                 race_name="テスト競走", horse_numbers=self.horses)], events=[]))
        table = archive(material, "table", dict(period, source=proof("table"), cells=[dict(cell, ids=[self.race])]))
        scope = archive(material, "scope", dict(period, source=proof("scope"), cells=[cell]))
        approval = dict(lane="formal", approval_reference="synthetic", period=[date, date])
        for name, payload in (("plan", plan), ("table", table), ("official", scope)):
            raw = fwd.json_bytes(payload)
            token = fwd.digest(raw)
            (material / token).write_bytes(raw)
            approval[f"{name}_sha256"] = token
        for name in ("authorization", "scope_lock"):
            fwd.preserve(self.formal / name, {"meta.json": fwd.json_bytes(approval)})
        self.receipt.write_bytes(fwd.json_bytes(dict(track=fwd.TRACK, start_approval_reference="fixture",
                                approved_at=self.before.isoformat(),
                                formal_authorization_sha256=fwd.manifest_hash(self.formal / "authorization"))))

    def snapshot(self, duplicate=False):
        stamp = self.before.isoformat()
        raw, market, dl, workbook = b"raw odds", b"normalized odds", b"dl", b"workbook"
        response_sha, market_sha = map(fwd.digest, (raw, market))
        acquisition = fwd.json_bytes(dict(self.identity, lane="observed", completed_at=stamp,
                                           response_sha256=response_sha, market_sha256=market_sha))
        fwd.preserve(self.formal / "captures" / self.day / self.race,
                     {"response.bin": raw, "market.json": market, "dl.json": dl, "acquisition.json": acquisition})
        evidence = dict(self.identity, response_sha256=response_sha, source_sha256=market_sha,
                        acquisition_log_sha256=fwd.digest(acquisition), dl_sha256=fwd.digest(dl))
        name, weight, effective = fwd.MODELS["V00"]
        model = dict(actual_model_name=name, actual_weight_file_sha256=weight, actual_effective_weight_sha256=effective,
                     feature_code_commit=fwd.FEATURE_COMMIT, scoring_code_commit=fwd.SCORING_COMMIT,
                     runtime_source_sha256=fwd.RUNTIME_SOURCES, runtime_config_sha256="a" * 64)
        predictions = [dict(model_id=m, horse_no=h, predicted_rank=4 if h == 5 and duplicate else h,
                            pre_popularity=h, pre_win_odds=h+1, odds_observed_at=stamp, target_rating_percentile=0, target_recent3_time_idx=0)
                       for m in ("V00", "V01") for h in self.horses]
        from tools_issue81.policy import FEATURE_COLUMNS

        features = [dict(model_id=row["model_id"], horse_no=row["horse_no"], **dict.fromkeys(FEATURE_COLUMNS, 0),
                         raw_features_json=fwd.json_bytes(dict.fromkeys(FEATURE_COLUMNS, 0)).decode(),
                         imputation_status="{}", missing_features="[]", raw_dl_rank=1, raw_dl_prob=0.5, dl_score=0, dl_bonus=0)
                    for row in predictions]
        features = [{k: str(v) for k,v in row.items()} for row in features]
        predictions = [{k: str(v) for k,v in row.items()} for row in predictions]
        meta = dict(self.identity, id="frozen", lane="formal", generated_at=stamp, decision_at=stamp, fixed_at=stamp,
                    scheduled_start_at=self.start.isoformat(), models={"V00": model}, market_evidence=evidence,
                    market_evidence_sha256=fwd.digest(fwd.json_bytes(evidence)),
                    original_excel_sha256=fwd.digest(workbook))
        meta["common_input_sha256"] = fwd.official.common_input_sha256(meta, predictions, features)
        decision = dict(self.identity, strategy_id="T00", model_id="V00", snapshot_id="frozen", decision="SKIP")
        fwd.preserve(self.pre, {"meta.json": fwd.json_bytes(meta), "original.xlsx": workbook,
                                "features.csv": csv_bytes(features), "predictions.csv": csv_bytes(predictions),
                                "decisions.csv": csv_bytes([decision])})
        fixed = dict(self.identity, snapshot_id="frozen", selected_at=stamp,
                     common_input_sha256=meta["common_input_sha256"], snapshot_manifest_sha256=fwd.manifest_hash(self.pre))
        fwd.preserve(self.store / "evaluation" / "selected", {"meta.json": fwd.json_bytes(fixed)})

    def publish_result(self, revision, refund_state, seconds, *, actual=None):
        acquired = self.start + timedelta(seconds=seconds)
        self.clock.return_value = acquired + timedelta(seconds=1)
        meta = dict(self.identity, id=revision, source="https://www.jra.go.jp/JRADB/accessS.html",
                    acquired_at=acquired.isoformat(), race_state="completed",
                    actual_start_at=(actual or self.start).isoformat())
        marks = [dict(horse_no=h, finish=str(h)) for h in self.horses]
        awards = [dict(kind="trio", combo="1-2-3", amount=1200)]
        extract = dict(meta, official_refund_status=refund_state, official_refund_horses=[], **{
            "results.csv": marks, "results.csv_columns": list(marks[0]),
            "payouts.csv": awards, "payouts.csv_columns": list(awards[0])})
        raw = fwd.json_bytes(extract)
        refund = dict(status=refund_state, horse_numbers=[], source_sha256=fwd.digest(raw),
                      source=meta["source"], acquired_at=meta["acquired_at"])
        fwd.preserve(self.formal / "result_sources" / self.day / self.race / revision, {"result.json": raw})
        fwd.preserve(self.store / "post_race" / revision, {
            "meta.json": fwd.json_bytes(dict(meta, lane="formal", official_refund=refund)),
            "results.csv": csv_bytes(marks), "payouts.csv": csv_bytes(awards)})

    def start_track(self):
        track = fwd.Track(self.formal, self.ledger, self.receipt)
        track.seal_scope()
        return track

    def test_freeze_revision_and_monthly(self):
        self.snapshot()
        track = self.start_track()
        fixed = track.collect(self.key)
        self.assertEqual(fixed["tickets"], [[1,2,3], [1,2,4], [1,3,4], [2,3,4]])
        self.assertEqual(fixed["planned_yen"], 400)
        self.assertEqual(fwd.report(self.ledger, self.month)["monthly"]["hold_races"], 1)
        self.publish_result("r1", "UNKNOWN", 60)
        self.assertEqual(track.revise(self.key, "r1", None)["reason"], "official_refund_unknown")
        self.assertEqual(track.collect(self.key), fixed)
        self.publish_result("r2", "CONFIRMED_NO_REFUND", 120)
        with self.assertRaisesRegex(ValueError, "current revision"):
            track.revise(self.key, "r2", None)
        self.assertEqual(track.revise(self.key, "r2", "r1")["profit"], 800)
        self.assertEqual(track.revise(self.key, "r2", "r1")["profit"], 800)
        report = fwd.report(self.ledger, self.month)
        self.assertEqual(report["rows"][0]["cumulative_profit"], 800)
        self.assertEqual(report["monthly"]["B00_comparison"]["gross_investment_reduction"], 600)
        self.assertEqual(report["monthly"]["T00_comparison"]["matched_races"], 1)
        self.assertFalse(report["adoption_checks"]["settled_300"])
        self.assertTrue((track.race_path(self.key) / "results" / "first").exists())

    def test_new_freeze_is_refused_after_start(self):
        self.snapshot()
        track = self.start_track()
        self.clock.return_value = self.start
        with self.assertRaisesRegex(ValueError, "before scheduled start"):
            track.collect(self.key)
        self.assertEqual(fwd.report(self.ledger, self.month)["holds"][0]["reason"], "no_prestart_freeze")

    def test_duplicate_rank_and_tamper(self):
        self.snapshot(duplicate=True)
        track = self.start_track()
        with self.assertRaisesRegex(ValueError, "duplicate"):
            track.collect(self.key)
        (self.pre / "predictions.csv").write_text("changed")
        with self.assertRaisesRegex(ValueError, "bundle hash"):
            track.collect(self.key)

    def test_early_actual_start_and_missing_approval(self):
        self.snapshot()
        track = self.start_track()
        track.collect(self.key)
        self.publish_result("r1", "CONFIRMED_NO_REFUND", 60, actual=self.before)
        self.assertEqual(track.revise(self.key, "r1", None)["reason"], "snapshot_not_before_actual_start")
        self.receipt.unlink()
        with self.assertRaises(FileNotFoundError):
            fwd.Track(self.formal, self.ledger, self.receipt)

    def test_confirmed_partial_and_full_refunds(self):
        pre = dict(self.identity, horses=self.horses, tickets=fwd.box(self.horses[:4]),
                   b00_tickets=fwd.box(self.horses), t00={"decision": "HOLD"},
                   start=self.start.isoformat(), decision_at=self.before.isoformat())
        marks = {1: "1", 2: "2", 3: "3", 4: "取消", 5: "4"}
        refund = {"status": "CONFIRMED_REFUND", "horse_numbers": [4]}
        result = fwd.settle_race(pre, dict(race_state="completed", actual_start_at=self.start.isoformat()),
                                 marks, {(1,2,3): 1200}, {}, refund)
        self.assertEqual(result["strategies"]["B06"]["refund"], 300)
        self.assertEqual(result["profit"], 1100)
        full = fwd.settle_race(pre, dict(race_state="cancelled", full_refund_confirmed=True),
                               {}, {}, {}, dict(refund, horse_numbers=[]))
        self.assertEqual(full["strategies"]["B06"]["refund"], 400)
        self.assertEqual(full["profit"], 0)
