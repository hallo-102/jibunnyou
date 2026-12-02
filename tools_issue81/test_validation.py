import tempfile
import unittest
from itertools import combinations
from pathlib import Path

from tools_issue81.validation import decision, preserve, settle, summarize, verify_pre_times


class SettlementTests(unittest.TestCase):
    def test_dead_heat_requires_all_winning_combinations(self):
        tickets = list(combinations(range(1, 6), 3))
        finishes = {1: "1", 2: "2", 3: "3", 4: "3", 5: "中止"}
        payouts = {(1, 2, 3): 1300, (1, 2, 4): 1700}
        self.assertEqual(settle(tickets, finishes, payouts)["hit"], 3000)
        self.assertEqual(settle(tickets, finishes, {(1, 2, 3): 1300})["state"], "unsettled")

    def test_refund_per_ticket_and_unknowns(self):
        tickets = list(combinations(range(1, 6), 3))
        finishes = {1: "1", 2: "2", 3: "3", 4: "取消", 5: "除外", 6: "失格"}
        result = settle(tickets, finishes, {(1, 2, 3): 900})
        self.assertEqual((result["refund"], result["refund_source"]), (900, "derived_refund"))
        finishes[5] = "中止"
        self.assertEqual(settle(tickets, finishes, {(1, 2, 3): 900})["refund"], 600)
        for state in ("unacquired", "cancelled", "not_held", "held"):
            result = settle(tickets, {}, {}, race_state=state)
            self.assertEqual(result["state"], "unsettled")
            self.assertNotIn("hit", result)
        self.assertEqual(settle(tickets, {}, {}, race_state="not_held", full_refund_confirmed=True)["refund"], 1000)

    def test_drawdown_and_unsettled(self):
        base = dict(day="20261122", start="15:30", race_id="A")
        rows = [dict(base, **settle([(1, 2, 3)], {}, {}, race_state="not_held")),
                dict(base, race_id="B", state="settled", gross=100, refund=0, hit=0, profit=-100)]
        result = summarize(rows)
        self.assertEqual((result["max_drawdown"], result["unsettled"], result["gross"]), (100, 1, 100))


class SnapshotTests(unittest.TestCase):
    def test_resend_and_separation(self):
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            pre = base / "pre_race" / "one"
            post = base / "post_race" / "one"
            files = {"original.xlsx": b"snapshot"}
            first = preserve(pre, files)
            self.assertEqual(preserve(pre, files), first)
            with self.assertRaises(ValueError):
                preserve(pre, {"original.xlsx": b"changed"})
            preserve(post, {"results.csv": b"finish", "payouts.csv": b"trio"})
            self.assertEqual((pre / "original.xlsx").read_bytes(), b"snapshot")
            self.assertFalse((pre / "results.csv").exists())

    def test_strict_and_auxiliary_filter(self):
        horses = [dict(horse_no=i, selection_rank=i, pre_popularity=min(i, 6)) for i in range(1, 8)]
        expected = {"T00": "HOLD", "T01": "HOLD", "T02": "BUY", "T03": "HOLD",
                    "F01": "HOLD", "F02": "BUY", "F03": "BUY"}
        for strategy, status in expected.items():
            self.assertEqual(decision(strategy, horses, "S")["decision"], status)
        horses[-1]["pre_popularity"] = 5
        self.assertEqual(decision("F03", horses, "S")["decision"], "HOLD")
        self.assertEqual(decision("F02", horses, "S", observed=False)["decision"], "HOLD")
        with self.assertRaises(ValueError):
            verify_pre_times("2026-11-22T10:00+09:00", "2026-11-22T10:00+09:00",
                             "2026-11-22T10:00+09:00", "2026-11-22T11:00+09:00",
                             "2026-11-22T11:00+09:00")

    def test_workflow_freezes_then_reports_once(self):
        import json
        from datetime import datetime, timedelta, timezone
        from zipfile import ZipFile

        from tools_issue81.__main__ import evaluate, save_post, save_pre
        from tools_issue81.validation import FEATURE_COMMIT, MODELS, csv_bytes, digest

        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            pre, post, store = (base / name for name in ("input", "result", "store"))
            pre.mkdir()
            post.mkdir()
            original = pre / "original.xlsx"
            with ZipFile(original, "w") as archive:
                archive.writestr("xl/workbook.xml", '<workbook xmlns="urn:test"><sheet name="TARGET"/></workbook>')
            now = datetime.now(timezone.utc)
            start = now + timedelta(hours=1)
            common = {"day": now.strftime("%Y%m%d"), "race_id": "R1"}
            sha = "a" * 64
            models = {
                key: dict(actual_model_name=name, configured_model_name=name,
                          actual_weight_file_sha256=weight, configured_weight_sha256=weight,
                          actual_effective_weight_sha256=effective, runtime_config_sha256=sha,
                          runtime_source_sha256={"source.py": sha},
                          feature_code_commit=FEATURE_COMMIT, scoring_code_commit="b" * 40)
                for key, (name, weight, effective) in MODELS.items()
            }
            features = [f"feature_{i}" for i in range(101)]
            metadata = dict(common, id="s1", scheduled_start_at=start.isoformat(),
                            generated_at=now.isoformat(), decision_at=now.isoformat(),
                            fixed_at=now.isoformat(), grades={"V00": "S", "V01": "S"},
                            models=models, original_excel_sha256=digest(original.read_bytes()),
                            feature_columns=features, eligible=True, race_class="1勝")
            (pre / "meta.json").write_text(json.dumps(metadata))
            keys = [dict(model_id=m, horse_no=h) for m in ("V00", "V01") for h in range(1, 6)]
            (pre / "predictions.csv").write_bytes(csv_bytes([
                dict(k, predicted_rank=k["horse_no"], selection_rank=k["horse_no"],
                     pre_popularity=k["horse_no"], odds_observed_at=now.isoformat()) for k in keys]))
            stages = dict.fromkeys(("missing_features", "imputation_status", "total_raw", "score_raw",
                                    "extra_penalty", "favorite_risk", "rest_dist_risk", "dl_score",
                                    "dl_bonus", "best_weight_total", "five_block_rank", "data_confidence"), "")
            (pre / "features.csv").write_bytes(csv_bytes([
                dict(k, **stages, **dict.fromkeys(features, "0")) for k in keys]))
            first = save_pre(store, pre)
            self.assertEqual(first, save_pre(store, pre))
            index = dict(common, snapshot_id="s1")
            self.assertEqual(evaluate(store, [index])["cumulative"]["T00"]["unsettled"], 1)

            (post / "meta.json").write_text(json.dumps(dict(
                common, id="r1", race_state="completed", source="fixture",
                acquired_at=(start + timedelta(minutes=5)).isoformat())))
            (post / "results.csv").write_bytes(csv_bytes([
                dict(horse_no=h, finish=str(h) if h < 5 else "取消") for h in range(1, 6)]))
            (post / "payouts.csv").write_bytes(csv_bytes([dict(kind="trio", combo="1-2-3", amount=500)]))
            self.assertEqual(save_post(store, post), save_post(store, post))
            index["revision_id"] = "r1"
            report = evaluate(store, [index])
            self.assertEqual((report["cumulative"]["T00"]["profit"], report["cumulative"]["T00"]["settled"]),
                             (100, 1))
            with self.assertRaises(ValueError):
                evaluate(store, [index, index])
