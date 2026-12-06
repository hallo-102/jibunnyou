"""Replay a sealed source archive into a separate, trial-only scoring bundle."""

import argparse
import importlib
import json
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

from .policy import FEATURE_COLUMNS, RUNTIME_SOURCES, SCORING_COMMIT, STAGES
from .validation import FEATURE_COMMIT, MODELS, STRATEGIES, csv_bytes, decision, digest, json_bytes, preserve

KEYS = ["rid_str", "馬番"]
ARCHIVED = {"input": "input.xlsx", "prediction": "prediction.xlsx", "odds": "odds.csv",
            "levels": "masters/race_levels.xlsx", "base_time": "masters/場所_馬場_タイム.xlsx"}


def capture_input(pd, frame, context):
    """Capture raw values and the fixed weighted-sum scorer's missing-value behavior."""
    expected = set(FEATURE_COLUMNS) | set(KEYS) | {"dl_rank_score", "dl_score"}
    if not frame.columns.is_unique or set(frame) != expected or frame.duplicated(KEYS).any() or frame.empty:
        raise ValueError("scoring frame must contain the official feature set and unique race/horse keys")
    rows = []
    for row in frame.merge(context, on=KEYS, validate="one_to_one").sort_values(KEYS).to_dict("records"):
        values = {name: None if pd.isna(row[name]) else float(row[name]) for name in FEATURE_COLUMNS}
        missing = {name: "weighted_sum_zero" for name, value in values.items() if value is None}
        rows.append(dict(race_id=row["rid_str"], horse_no=int(row["馬番"]), features=values,
                         imputation=missing, popularity=int(row["人気"]), odds=float(row["単勝オッズ"]),
                         odds_observed_at=None, dl_score=float(row["dl_score"]),
                         raw_dl_rank=None if pd.isna(row.get("dl_rank")) else int(row["dl_rank"]),
                         raw_dl_prob=None if pd.isna(row.get("dl_prob")) else float(row["dl_prob"]),
                         dl_rank_score=float(row["dl_rank_score"]), dl_bonus=(float(row["dl_score"]) - 0.5)
                         * row["dl_bonus_factor"], place=row["場所"], surface=row["芝・ダ"],
                         going=None if pd.isna(row["馬場"]) else row["馬場"],
                         field_size=int(row["頭数"]),
                         race_class=None if pd.isna(row["クラス"]) else row["クラス"]))
    if len(rows) != len(frame):
        raise ValueError("scoring and archived context keys differ")
    return json.dumps(rows, ensure_ascii=False, sort_keys=True, allow_nan=False, separators=(",", ":")).encode()


def run(archive_manifest, files, adapter, output, *, fresh=None):
    manifest_bytes = archive_manifest.read_bytes()
    archive = json.loads(manifest_bytes)
    day = archive["day"]
    source_hashes = {name: digest(files[name].read_bytes()) for name in ARCHIVED}
    if any(source_hashes[name] != archive["files"][label] for name, label in ARCHIVED.items()):
        raise ValueError("source file differs from the pre-race archive manifest")
    if output.exists():
        raise ValueError("trial output must be a new directory")
    actual = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=adapter, text=True).strip()
    if actual != SCORING_COMMIT or subprocess.check_output(
        ["git", "status", "--porcelain", "--untracked-files=no"], cwd=adapter, text=True
    ).strip():
        raise ValueError("a clean, fixed replay adapter is required")

    sys.path.insert(0, str(adapter.resolve()))
    from tools_baseline_repro.adapter import generations as generations
    from tools_baseline_repro.reproduce import reproduce
    from .acceptance import grade_for

    pipeline = importlib.import_module("1_keibayosou_pipeline")
    pd = generations.pd
    generator_blob = generations.git_blob(FEATURE_COMMIT, generations.FEATURE_FILE)
    generator_sha = digest(generator_blob)
    if (generations.FEATURE_REFS["pre"] != FEATURE_COMMIT
            or generator_sha != RUNTIME_SOURCES[generations.FEATURE_FILE]
            or set(pipeline.FEAT_COLS) != set(FEATURE_COLUMNS) | {"dl_rank_score"}):
        raise ValueError("feature generation differs from the approved policy")
    scorer_sources = {name: digest((adapter / name).read_bytes()) for name in RUNTIME_SOURCES}
    if any(scorer_sources[name] != sha for name, sha in RUNTIME_SOURCES.items()
           if name != generations.FEATURE_FILE):
        raise ValueError("replay scorer sources differ from the approved policy")
    scorer_sources["1_keibayosou_loaders.py"] = digest((adapter / "1_keibayosou_loaders.py").read_bytes())

    generator = next(generations.feature_modules())[1]
    levels = pipeline.load_race_levels(str(files["levels"]), raceday=day)
    base_time = pipeline.load_base_time(str(files["base_time"]))
    odds = pipeline.load_odds_csv(str(files["odds"]), raceday=day)
    if any(frame.empty for frame in [levels, base_time, odds]):
        raise ValueError("required archived master or odds data could not be read")
    merged, features = generator.build_features_from_excel(
        str(files["input"]), levels, base_time, odds, raceday=day,
    )
    merged, features = pipeline._exclude_races_with_missing_history(merged, features)
    if set(features) != set(KEYS) | set(pipeline.FEAT_COLS) | {"馬名"}:
        raise ValueError("generated feature columns differ from the approved policy")

    saved = generations.normalize_keys(pd.read_excel(files["prediction"], sheet_name="今走レース情報"),
                                      pipeline, "archived prediction context")
    context_columns = ["場所", "芝・ダ", "頭数", "馬場", "クラス", "人気", "単勝オッズ"]
    context = merged[[*KEYS, *context_columns[:5]]].merge(
        saved[[*KEYS, *context_columns[5:], "dl_rank", "dl_prob", "score", "rank"]],
        on=KEYS, validate="one_to_one",
    )
    if fresh is None:
        if len(context) != len(features) or set(map(tuple, context[KEYS].values)) != set(map(tuple, saved[KEYS].values)):
            raise ValueError("archived DL and regenerated participant keys differ")
        comparison = context.assign(race_no=context["rid_str"].str[-2:]).merge(
            odds[["place", "race_no", "umaban", "tansho"]], left_on=["場所", "race_no", "馬番"],
            right_on=["place", "race_no", "umaban"], how="left", validate="one_to_one",
        )
        if not comparison["単勝オッズ"].eq(comparison["tansho"]).all():
            raise ValueError("archived prediction odds differ from archived odds CSV")
    else:
        captures = fresh.get("races") or {fresh["race_id"]: fresh}
        replacements = pd.DataFrame([
            dict(row, rid_str=race) for race, capture in captures.items() for row in capture["rows"]
        ]).rename(columns={"horse_no": "馬番", "popularity": "人気", "odds": "単勝オッズ",
                          "raw_dl_rank": "dl_rank", "raw_dl_prob": "dl_prob"})
        context = context.loc[context["rid_str"].isin(captures)].drop(
            columns=["人気", "単勝オッズ", "dl_rank", "dl_prob"],
        )
        context = context.merge(replacements, on=KEYS, validate="one_to_one", how="outer", indicator=True)
        if context.empty or not context["_merge"].eq("both").all():
            raise ValueError("fresh market/DL and scorer entry sets differ")
        context = context.drop(columns="_merge")
        if set(map(tuple, context[KEYS].values)) != set(map(tuple, features.loc[
                features["rid_str"].isin(captures), KEYS].values)):
            raise ValueError("fresh market and generated feature horse sets differ")
    frame = features[[*KEYS, *FEATURE_COLUMNS]].merge(context, on=KEYS, validate="one_to_one")
    options = dict(pipeline.__dict__)
    evidence_context = context[[*KEYS, *context_columns, "dl_rank", "dl_prob"]].assign(dl_bonus_factor=pipeline.DL_SCORE_BONUS)
    payloads, predictions, models, grades, populations = {}, [], {}, {}, {}

    for model, (name, (weights, info)) in zip(("V00", "V01"), generations.weight_generations(pipeline), strict=True):
        def score(scorer_frame, *args, **kwargs):
            payloads[model] = capture_input(pd, scorer_frame, evidence_context)
            return pipeline.compute_scores_with_pipeline_logic(scorer_frame, *args, **kwargs)

        scorer = SimpleNamespace(**dict(options, compute_scores_with_pipeline_logic=score))
        scored = reproduce(frame.copy(), scorer, weights, "人気")
        if (name, info["file_sha256"], info["effective_sha256"]) != MODELS[model]:
            raise ValueError(f"weights do not match the approved {model} model")
        models[model] = dict(model_name=name, **{k: info[k] for k in (
            "config_commit", "file_sha256", "effective_sha256")},
                             config_sha256=digest(generations.git_blob(info["config_commit"], "config/production_model.json")))
        for race, group in scored.groupby("rid_str"):
            ranked = group.sort_values("rank")
            inputs = frame.loc[frame["rid_str"].eq(race)].set_index("馬番")
            metrics = inputs.assign(**{"マスタrating百分位": inputs["master_rating_field_percentile"],
                                       "近3走平均タイム指数": inputs["recent3_time_idx"]})
            grades[race, model] = grade_for(pipeline, ranked, metrics)
            populations[race, model] = [
                dict(horse_no=int(horse), selection_rank=int(rank),
                     pre_popularity=int(inputs.loc[horse, "人気"]), pre_win_odds=float(inputs.loc[horse, "単勝オッズ"]))
                for horse, rank in zip(ranked["馬番"], ranked["rank"])
            ]
            predictions.extend(dict(race_id=race, model_id=model, horse_no=int(row["馬番"]),
                                    rank=int(row["rank"]), score=float(row["score"]), grade=grades[race, model],
                                    **{name: float(row[name]) for name in STAGES})
                               for row in ranked.to_dict("records"))
    if payloads["V00"] != payloads["V01"]:
        raise ValueError("V00 and V01 consumed different scoring inputs")
    decisions = []
    for race, group in context.groupby("rid_str"):
        eligible = group["クラス"].notna().all() and not group["クラス"].astype(str).str.contains("新馬|未勝利|障害").any()
        for strategy, model in STRATEGIES.items():
            decisions.append(dict(race_id=race, **decision(strategy, populations[race, model],
                                                         grades[race, model], eligible, observed=fresh is not None)))

    loaded_dependencies = {}
    for module in tuple(sys.modules.values()):
        filename = getattr(module, "__file__", None)
        if filename:
            path = Path(filename).resolve()
            if path.is_relative_to(adapter.resolve()) and path.suffix == ".py":
                loaded_dependencies[path.relative_to(adapter.resolve()).as_posix()] = digest(path.read_bytes())
    metadata = dict(day=day, lane="isolated_replay", eligible_for_formal_evaluation=False,
                    captured_at=datetime.now(timezone.utc).isoformat(), archive_saved_at=archive["saved_at"],
                    archive_manifest_sha256=digest(manifest_bytes), source_sha256=source_hashes,
                    feature_commit=FEATURE_COMMIT, generator_sha256=generator_sha,
                    scoring_commit=actual, scoring_source_sha256=scorer_sources, models=models,
                    python_version=sys.version.split()[0], pandas_version=pd.__version__,
                    loaded_adapter_dependencies_sha256=loaded_dependencies,
                    common_input_sha256=digest(payloads["V00"]), odds_observed_at=None,
                    feature_columns=FEATURE_COLUMNS, race_count=int(context["rid_str"].nunique()),
                    horse_count=len(context))
    if fresh is not None:
        metadata.update(lane="isolated_dl_scoring" if fresh.get("trial") else "current_scoring_capture",
                        live_market_sha256=fresh.get("source_sha256"),
                        live_market_sha256_by_race={race: row["source_sha256"] for race, row in captures.items()})
    hashes = preserve(output, {"meta.json": json_bytes(metadata), "common_input.json": payloads["V00"],
                              "predictions.csv": csv_bytes(predictions), "decisions.csv": csv_bytes(decisions)})
    return hashes


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive_manifest", type=Path)
    parser.add_argument("adapter", type=Path)
    parser.add_argument("output", type=Path)
    for name in ARCHIVED:
        parser.add_argument(f"--{name.replace('_', '-')}", type=Path, required=True)
    options = parser.parse_args()
    print(json.dumps(run(options.archive_manifest, {name: getattr(options, name) for name in ARCHIVED},
                         options.adapter, options.output), indent=2))


if __name__ == "__main__":
    main()
