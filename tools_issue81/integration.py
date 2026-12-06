"""Adapt a captured independent scoring replay to the trial snapshot contract."""
import json
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory

from . import __main__ as validation_cli
from .accepted_gate.gate import annotate, gate
from .policy import FEATURE_COLUMNS, RUNTIME_SOURCES, STAGES, VERSIONS
from .validation import MODELS, csv_bytes, digest, json_bytes, read_csv


def market_observations(market, race, inputs, expected_sha, *, trial=False):
    """Validate source identity and per-horse observation times without time inference."""
    if market.get("lane") != ("test_clock" if trial else "observed"):
        raise ValueError("market evidence belongs to a different lane")
    if not trial:
        if not str(market.get("source_url", "")).startswith("https://"):
            raise ValueError("market observation requires the provider URL")
        validation_cli.check_sha(market.get("acquisition_log_sha256", ""), "market acquisition log")
    start = datetime.fromisoformat(race["scheduled_start_at"])
    if (start.utcoffset() is None or start.strftime("%Y%m%d") != race["day"]
            or market.get("source_sha256") != expected_sha or market.get("day") != race["day"]
            or market.get("race_id") != race["race_id"]):
        raise ValueError("race or market source differs from the captured replay")
    observed = validation_cli.unique_map((h["horse_no"], h) for h in market["rows"])
    if not inputs or inputs.keys() != observed.keys():
        raise ValueError("market and scoring horse sets differ")
    for horse, row in inputs.items():
        quote = observed[horse]
        if (quote["popularity"], quote["odds"]) != (row["popularity"], row["odds"]):
            raise ValueError("market and scoring values differ")
        timestamp = datetime.fromisoformat(quote.get("observed_at") or "1900-01-01")
        if timestamp.utcoffset() is None or timestamp >= start:
            raise ValueError("time-zoned pre-start odds observation required")
    return observed


def trial_snapshot(replay, workbook, race, market):
    return snapshot_files(replay, workbook, race, market, trial=True)


def snapshot_files(replay, workbook, race, market, *, trial):
    """Build snapshot inputs with explicit trial odds evidence and no inferred timestamps."""
    meta = validation_cli.verify_bundle(replay)
    lanes = {"isolated_replay", "isolated_dl_scoring"} if trial else {"current_scoring_capture"}
    if meta["lane"] not in lanes or race["day"] != meta["day"]:
        raise ValueError("trial snapshot requires the matching isolated replay")
    raw = workbook.read_bytes()
    if digest(raw) != meta["source_sha256"]["prediction"]:
        raise ValueError("prediction archive differs from the captured replay")
    inputs = validation_cli.unique_map((h["horse_no"], h) for h in
        json.loads((replay / "common_input.json").read_bytes()) if h["race_id"] == race["race_id"])
    chances = meta.get("live_market_sha256_by_race", {})
    fallback = meta["source_sha256"]["odds"] if trial else meta["live_market_sha256"]
    odds_sha = chances.get(race["race_id"], fallback)
    observed = market_observations(market, race, inputs, odds_sha, trial=trial)
    models = {}
    for model, info in meta["models"].items():
        scorer_sources = meta["scoring_source_sha256"].copy()
        # The policy pins feature generation separately from the adapter's scorer helpers.
        scorer_sources["scorer_helpers/1_keibayosou_features.py"] = scorer_sources["1_keibayosou_features.py"]
        scorer_sources["1_keibayosou_features.py"] = meta["generator_sha256"]
        if any(scorer_sources.get(k) != v for k, v in RUNTIME_SOURCES.items()):
            raise ValueError("captured sources differ from the pinned generation")
        models[model] = dict(runtime_source_sha256=scorer_sources, feature_code_commit=meta["feature_commit"],
                             scoring_code_commit=meta["scoring_commit"], runtime_config_sha256=info["config_sha256"],
                             configured_model_name=info["model_name"], actual_model_name=info["model_name"],
                             configured_weight_sha256=info["file_sha256"], actual_weight_file_sha256=info["file_sha256"],
                             actual_effective_weight_sha256=info["effective_sha256"])

    grades, predictions, features = {}, [], []
    for row in read_csv(replay / "predictions.csv"):
        if row["race_id"] != race["race_id"]:
            continue
        model, horse = row["model_id"], int(row["horse_no"])
        before = inputs[horse]
        values, imputation = before["features"], before["imputation"]
        missing = {k for k, v in values.items() if v is None}
        if set(values) != set(FEATURE_COLUMNS) or imputation != dict.fromkeys(missing, "weighted_sum_zero"):
            raise ValueError("feature or missing-value processing evidence incomplete")
        if not trial and (before["raw_dl_rank"] is None or before["raw_dl_prob"] is None):
            raise ValueError("actual common DL input is missing")
        grades[model] = row["grade"]
        key = dict(model_id=model, horse_no=horse)
        predictions.append(dict(key, predicted_rank=row["rank"], selection_rank=row["rank"],
                                pre_popularity=before["popularity"], pre_win_odds=before["odds"],
                                odds_observed_at=observed[horse]["observed_at"], score=row["score"],
                                display_rank_method="unique",
                                target_rating_percentile=values["master_rating_field_percentile"],
                                target_recent3_time_idx=values["recent3_time_idx"]))
        feature_values = {k: 0 if v is None else v for k, v in values.items()}
        features.append(dict(key, **feature_values, **{k: row[k] for k in STAGES},
                             missing_features=json.dumps(sorted(missing)),
                             imputation_status=json.dumps(dict.fromkeys(sorted(missing), "imputed")),
                             raw_features_json=json_bytes(values).decode().strip(),
                             raw_dl_rank=before.get("raw_dl_rank"), raw_dl_prob=before.get("raw_dl_prob")))
    if not trial:
        keys = {(row["model_id"], row["horse_no"]) for row in predictions}
        expected = {(model, horse) for model in MODELS for horse in inputs}
        if keys != expected or len(predictions) != len(expected):
            raise ValueError("scored horse set is incomplete for V00 or V01")
    snapshot = dict(race, grades=grades, models=models, versions=VERSIONS, feature_columns=FEATURE_COLUMNS,
                    lane="isolated_integration" if trial else "formal", replay_capture_sha256=meta["common_input_sha256"],
                    market_evidence=market, market_evidence_sha256=digest(json_bytes(market)),
                    original_excel_sha256=digest(raw))
    return {"original.xlsx": raw, "meta.json": json_bytes(snapshot), "features.csv": csv_bytes(features),
            "predictions.csv": csv_bytes(predictions)}


def publish_trial(store, files, *, seal=True):
    """Send prepared bytes to the existing saver and latch using the explicit trial lane."""
    with TemporaryDirectory() as directory:
        source = Path(directory)
        for name, value in files.items():
            (source / name).write_bytes(value)
        hashes = validation_cli.save_pre(store, source, trial=True)
        if seal:
            meta = json.loads(files["meta.json"])
            validation_cli.freeze_pre(store, dict(day=meta["day"], race_id=meta["race_id"],
                                                  snapshot_id=meta["id"]), trial=True)
        return hashes


def report_trial(store, index, plan, table, evidence, *, period, official):
    """Join the existing evaluation report and the independently sealed schedule gate."""
    runtime = validation_cli.evaluate(store, index, trial=True)
    checked = gate(plan, index, table, evidence, runtime, period=period, official=official)
    runtime["schedule_gate"] = checked
    return annotate(runtime, checked)
