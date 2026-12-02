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
        horses = [dict(horse_no=i, selection_rank=i, pre_popularity=min(i, 6), pre_win_odds=min(i, 6) + 1) for i in range(1, 8)]
        expected = {"T00": "HOLD", "T01": "HOLD", "T02": "BUY", "T03": "HOLD",
                    "F01": "HOLD", "F02": "BUY", "F03": "BUY"}
        for strategy, status in expected.items():
            self.assertEqual(decision(strategy, horses, "S")["decision"], status)
        horses[0]["pre_win_odds"] = 99
        self.assertEqual(decision("F03", horses, "S")["decision"], "HOLD")
        horses[0]["pre_win_odds"] = 2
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
        from unittest.mock import patch

        from tools_issue81.__main__ import evaluate, freeze_pre, save_post, save_pre
        from tools_issue81.policy import FEATURE_COLUMNS, RUNTIME_SOURCES, SCORING_COMMIT, VERSIONS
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
                          runtime_source_sha256=RUNTIME_SOURCES,
                          feature_code_commit=FEATURE_COMMIT, scoring_code_commit=SCORING_COMMIT)
                for key, (name, weight, effective) in MODELS.items()
            }
            features = FEATURE_COLUMNS
            metadata = dict(common, id="s1", scheduled_start_at=start.isoformat(),
                            generated_at=now.isoformat(), decision_at=now.isoformat(),
                            fixed_at=now.isoformat(), grades={"V00": "S", "V01": "S"},
                            models=models, original_excel_sha256=digest(original.read_bytes()),
                            feature_columns=features, versions=VERSIONS, eligible=True, race_class="1勝")
            (pre / "meta.json").write_text(json.dumps(metadata))
            keys = [dict(model_id=m, horse_no=h) for m in ("V00", "V01") for h in range(1, 6)]
            predictions = [
                dict(k, predicted_rank=k["horse_no"], selection_rank=k["horse_no"],
                     pre_popularity=k["horse_no"], pre_win_odds=k["horse_no"] + 1,
                     score=100 - k["horse_no"], display_rank_method="unique",
                     target_rating_percentile=90, target_recent3_time_idx=95,
                     odds_observed_at=now.isoformat()) for k in keys]
            (pre / "predictions.csv").write_bytes(csv_bytes(predictions))
            stages = dict.fromkeys(("total_raw", "extra_penalty", "favorite_risk", "rest_dist_risk",
                                    "dl_score", "dl_bonus", "best_weight_total", "five_block_rank",
                                    "data_confidence", "risk_score"), "0")
            feature_rows = [
                dict(k, **stages, **dict.fromkeys(features, "0"), score_raw=100 - k["horse_no"],
                     missing_features="[]", imputation_status="{}") for k in keys]
            (pre / "features.csv").write_bytes(csv_bytes(feature_rows))
            (pre / "meta.json").write_text(json.dumps(dict(
                metadata, feature_columns=["wrong", *features[1:]])))
            with self.assertRaisesRegex(ValueError, "official 101"):
                save_pre(store, pre)
            (pre / "meta.json").write_text(json.dumps(metadata))
            (pre / "predictions.csv").write_bytes(csv_bytes([
                *predictions[:-1], dict(predictions[-1], pre_win_odds=99)]))
            with self.assertRaisesRegex(ValueError, "inputs differ"):
                save_pre(store, pre)
            (pre / "predictions.csv").write_bytes(csv_bytes(predictions))
            (pre / "features.csv").write_bytes(csv_bytes([
                *feature_rows[:-1], dict(feature_rows[-1], total_raw="nan")]))
            with self.assertRaisesRegex(ValueError, "intermediate"):
                save_pre(store, pre)
            (pre / "features.csv").write_bytes(csv_bytes(feature_rows))
            first = save_pre(store, pre)
            self.assertEqual(first, save_pre(store, pre))
            index = dict(common)
            self.assertEqual(evaluate(store, [index])["collection_status"][0]["reason"],
                             "evaluation_snapshot_not_fixed")
            class AfterStart(datetime):
                @classmethod
                def now(cls, tz=None):
                    return start + timedelta(seconds=1)

            with patch("tools_issue81.__main__.datetime", AfterStart):
                with self.assertRaisesRegex(ValueError, "before start"):
                    freeze_pre(store, dict(common, snapshot_id="s1"))
            selection = dict(common, snapshot_id="s1")
            self.assertEqual(freeze_pre(store, selection), freeze_pre(store, selection))
            self.assertEqual(evaluate(store, [])["cumulative"]["T00"]["unsettled"], 1)
            self.assertTrue(evaluate(store, [index])["provisional"])
            wrong = dict(models["V00"], scoring_code_commit="b" * 40)
            (pre / "meta.json").write_text(json.dumps(dict(metadata, id="s2", models=dict(models, V00=wrong))))
            save_pre(store, pre)
            from tools_issue81.validation import read_csv
            decisions = read_csv(store / common["day"] / "R1" / "pre_race" / "s2" / "decisions.csv")
            self.assertEqual(decisions[0]["reason"], "actual_model_mismatch")
            with self.assertRaisesRegex(ValueError, "already fixed"):
                freeze_pre(store, dict(selection, snapshot_id="s2"))
            with self.assertRaisesRegex(ValueError, "cannot select"):
                evaluate(store, [dict(index, snapshot_id="s2")])

            (post / "meta.json").write_text(json.dumps(dict(
                common, id="r1", race_state="completed", source="fixture",
                acquired_at=(start + timedelta(minutes=5)).isoformat())))
            (post / "results.csv").write_bytes(csv_bytes([
                dict(horse_no=h, finish=str(h) if h < 5 else "取消") for h in range(1, 6)]))
            (post / "payouts.csv").write_bytes(csv_bytes([dict(kind="trio", combo="1-2-3", amount=500)]))
            self.assertEqual(save_post(store, post), save_post(store, post))
            index["revision_id"] = "r1"
            report = evaluate(store, [index])
            self.assertFalse(report["provisional"])
            self.assertEqual(report["cumulative"]["T03"]["profit_vs_t00"], 0)
            self.assertEqual(report["cumulative"]["T03"]["exclude_top_1"]["profit"], 0)
            incomplete = dict(common, id="r2", race_state="completed", source="fixture",
                              acquired_at=(start + timedelta(minutes=5)).isoformat())
            (post / "meta.json").write_text(json.dumps(incomplete))
            (post / "results.csv").write_bytes(csv_bytes([
                dict(horse_no=h, finish=str(h)) for h in range(1, 5)]))
            save_post(store, post)
            pending = evaluate(store, [dict(index, revision_id="r2")])
            self.assertTrue(pending["provisional"])
            self.assertNotIn("hit", pending["settlements"][0])
            self.assertEqual(pending["settlements"][0]["reason"], "result_horse_set_mismatch")
            self.assertEqual((report["cumulative"]["T00"]["profit"], report["cumulative"]["T00"]["settled"]),
                             (100, 1))
            with self.assertRaises(ValueError):
                evaluate(store, [index, index])


class StageTwoTests(unittest.TestCase):
    def test_capture_model_measures_source_weight_file_and_effective_weights(self):
        import json
        from unittest.mock import patch

        from model_registry import normalized_weights_sha256
        from tools_issue81.connection import capture_model
        from tools_issue81.policy import SCORING_COMMIT
        from tools_issue81.validation import FEATURE_COMMIT, digest

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source, config, weight = (root / name for name in ("scorer.py", "config.json", "weights.py"))
            source.write_bytes(b"approved scorer")
            weight.write_bytes(b"persisted weights")
            config.write_text(json.dumps({"model_name": "model", "file_sha256": digest(weight.read_bytes())}))
            weights = {"__default__": {"x": 2.0}}
            arguments = dict(runtime_sources={"scorer.py": source}, scoring_commit=SCORING_COMMIT,
                             feature_commit=FEATURE_COMMIT, config_path=config, actual_weight_path=weight,
                             actual_model_name="model", effective_weights=weights)
            with patch("tools_issue81.connection.RUNTIME_SOURCES", {"scorer.py": digest(source.read_bytes())}):
                evidence = capture_model(**arguments)
                self.assertEqual(evidence["actual_weight_file_sha256"], digest(weight.read_bytes()))
                self.assertEqual(evidence["actual_effective_weight_sha256"], normalized_weights_sha256(weights))
                source.write_bytes(b"different scorer")
                with self.assertRaisesRegex(ValueError, "loaded runtime sources"):
                    capture_model(**arguments)

    def test_summary_losing_streak_and_top_three_sensitivity(self):
        records = [
            dict(day="20261122", start=f"12:{i:02}", race_id=str(i), state="settled",
                 hit=hit, gross=100, refund=0, profit=hit - 100)
            for i, hit in enumerate((0, 0, 300, 200, 100, 0))]
        report = summarize(records)
        self.assertEqual(report["max_losing_streak"], 2)
        self.assertEqual(report["exclude_top_1"]["profit"], -200)
        self.assertEqual(report["exclude_top_3"]["profit"], -300)
