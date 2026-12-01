"""Compare ordinary prediction workbooks against the Issue #74 generation matrix."""

import argparse
from datetime import datetime
import hashlib
import importlib
import json
from pathlib import Path
import re
import subprocess
import tempfile
import types
from zipfile import BadZipFile

import numpy as np
import pandas as pd

from model_registry import load_model_spec, sha256_file, validate_effective_weights
from tokutyouryou_keisann.baseline import load_effective_weights_file
from tools_baseline_repro.adapter.__main__ import KEYS, run, top_members
from tools_baseline_repro.adapter.ranking import apply_final_rank, apply_five_block_rank
from tools_baseline_repro.reproduce import compare, reproduce

ROOT = Path(__file__).resolve().parents[2]
FEATURE_FILE = "1_keibayosou_features.py"
FEATURE_REFS = {
    "pre": "9051a5fcadc5a454b5edfa04594696fe762c6a8a",
    "post": "2f0295e3603b0da08301fd52f0413183ffd0d993",
}
WEIGHT_REFS = ("f5293ef2633833481ffe32eec02fee0db1919bab",
               "265e0a4fc021f10007c25cc09b9861e3ff8aefda")
FEATURES = (
    "field_size_adjusted_finish", "bad_track_count", "bad_track_reliability",
    "bad_track_time_idx", "bad_track_top3_rate", "track_condition_time_idx_diff",
)
RANK_MODES = ("dense", "unique")
REQUIRED_STAGES = ("score", "rank", "five_block_rank")


def git_blob(ref, path):
    return subprocess.check_output(["git", "show", f"{ref}:{path}"], cwd=ROOT)


def feature_modules():
    for name, ref in FEATURE_REFS.items():
        module = types.ModuleType(f"issue74_features_{name}")
        filename = f"{ref}:{FEATURE_FILE}"
        exec(compile(git_blob(ref, FEATURE_FILE), filename, "exec"), module.__dict__)
        yield name, module


def weight_generations(pipeline):
    config_path = "config/production_model.json"
    for ref in WEIGHT_REFS:
        config_bytes = git_blob(ref, config_path)
        config = json.loads(config_bytes)
        path = config["weight_file"]
        blob = git_blob(ref, path)
        blob_sha = hashlib.sha256(blob).hexdigest()
        if blob_sha != config["file_sha256"]:
            # The old production configuration pinned the Windows file bytes.
            blob = blob.replace(b"\r\n", b"\n").replace(b"\n", b"\r\n")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for relative, data in ((config_path, config_bytes), (path, blob)):
                item = root / relative
                item.parent.mkdir(parents=True, exist_ok=True)
                item.write_bytes(data)
            spec = load_model_spec(root, config_path, expected_role="production")
            weights = load_effective_weights_file(spec.resolved_weight_path)
            metadata = validate_effective_weights(
                spec, weights, scoring_model_version=pipeline.SCORING_MODEL_VERSION,
            )
        yield spec.model_name, (weights, {
            **metadata, "config_commit": ref, "file_sha256": spec.file_sha256,
            "git_blob_sha256": blob_sha,
        })


def normalize_keys(frame, pipeline, label):
    frame = frame.copy()
    if "rid_str" not in frame and "レースID" in frame:
        frame["rid_str"] = frame["レースID"]
    frame["rid_str"] = pipeline._normalize_rid_series(frame["rid_str"])
    frame["馬番"] = pipeline._normalize_umaban_series(frame["馬番"])
    if frame.empty or frame["rid_str"].eq("").any() or frame["馬番"].isna().any():
        raise ValueError(f"{label}: レースIDまたは馬番が不足")
    if frame.duplicated(KEYS).any():
        raise ValueError(f"{label}: レースID・馬番の重複")
    if "rank" not in frame and "予想順位" in frame:
        frame["rank"] = frame["予想順位"]
    return frame


def portfolio_reference(bets, saved, pipeline):
    race_column = "rid_str" if "rid_str" in bets else "レースID"
    race_ids = pipeline._normalize_rid_series(bets[race_column])
    race_sizes = saved.groupby("rid_str").size().to_dict()
    numbers = bets[[f"{rank}位馬番" for rank in range(1, 7)]]
    outside = ~race_ids.isin(race_sizes)
    no_prediction = bets.get("予想状態", pd.Series("", index=bets.index)).eq("NO_PREDICTION")
    if (outside & ~(no_prediction & numbers.isna().all(axis=1))).any():
        raise ValueError("買い目に今走で照合できない予想があります")
    if race_ids.duplicated().any() or set(race_ids[~outside]) != set(race_sizes):
        raise ValueError("買い目と今走のレースIDが不一致")
    race_ids, numbers = race_ids[~outside], numbers.loc[~outside]
    reference = {5: {}, 6: {}}
    for race, row in zip(race_ids, numbers.itertuples(index=False, name=None)):
        for count in reference:
            positions = row[:min(count, race_sizes[race])]
            horses = pipeline._normalize_umaban_series(pd.Series(positions))
            if horses.isna().any() or horses.duplicated().any():
                raise ValueError(f"買い目の上位{count}頭に欠損・重複: {race}")
            reference[count][race] = set(horses)
    return reference


def recalculate(saved, book, date, module):
    computed = module._compute_horse_features_from_race_sheets(book, saved, None, raceday=date)
    calculated = saved[KEYS].merge(
        computed[[*KEYS, *FEATURES]], on=KEYS, how="left", validate="one_to_one", indicator=True,
    )
    if calculated["_merge"].ne("both").any():
        raise ValueError("今走に対応する過去走シートから6特徴量を再計算できません")
    inputs = saved.copy()
    evidence = {}
    for name in FEATURES:
        values = calculated[name]
        original = pd.to_numeric(saved[name], errors="coerce") if name in saved else None
        if original is not None:
            same = np.isclose(original, values, atol=1e-9, rtol=0, equal_nan=True)
            evidence[name] = {"compared": len(saved), "mismatches": int((~same).sum())}
        inputs[name] = values
        if f"{name}_feat" in inputs:
            inputs[f"{name}_feat"] = values
    return inputs, evidence


def top_diagnostics(scored, portfolios):
    rows = []
    for count, reference in portfolios.items():
        actual = top_members(scored, "portfolio_rank" if "portfolio_rank" in scored else "rank", count)
        for race, expected in reference.items():
            horses = actual.get(race, set())
            rows.append({
                "rid_str": race, "top": count, "saved": " ".join(map(str, sorted(expected))),
                "reproduced": " ".join(map(str, sorted(horses))), "match": horses == expected,
            })
    return pd.DataFrame(rows)


def compare_experiments(paths):
    keys = ["variant", *KEYS]
    first, second = (
        pd.read_csv(path / "horses.csv", dtype={"rid_str": str}).set_index(keys).sort_index()
        for path in paths
    )
    if not first.index.is_unique or not first.index.equals(second.index):
        raise ValueError("候補間でバリアント・レースID・馬番のキーが不一致")
    horse_counts = first[["score", "rank"]].ne(second[["score", "rank"]]).groupby("variant").sum()
    horse_counts = horse_counts.rename(columns={"score": "score_horses", "rank": "rank_horses"})
    for count in (5, 6):
        memberships = [
            frame.get("portfolio_rank", frame["rank"]).le(count) for frame in (first, second)
        ]
        horse_counts[f"top{count}_races"] = (
            memberships[0].ne(memberships[1]).groupby(["variant", "rid_str"]).any()
            .groupby("variant").sum()
        )
    return horse_counts


def replay_workbook(path, output, pipeline, exclusion, modules, weights_by_name, summary,
                    *, compare_ambiguous=False):
    date = summary["date"]
    book = pd.read_excel(path, sheet_name=None, engine="openpyxl")
    saved = normalize_keys(book["今走レース情報"], pipeline, "今走")
    summary.update(horses=len(saved), races=int(saved["rid_str"].nunique()), columns=len(saved.columns))
    target = normalize_keys(book["TARGET"], pipeline, "TARGET")
    expected = saved.set_index(KEYS)[["score", "rank"]].sort_index()
    target_values = target.set_index(KEYS)[["score", "rank"]].sort_index()
    if not expected.astype(float).equals(target_values.astype(float)):
        raise ValueError("今走とTARGETの保存score・rankまたは出走キーが不一致")
    portfolios = portfolio_reference(book["買い目_レース別1行"], saved, pipeline)
    required = (set(pipeline.FEAT_COLS) - {"dl_rank_score"} - set(FEATURES)) | {"場所", "芝・ダ", "頭数", "馬場"}
    missing = sorted(required - set(saved))
    summary["missing_scoring_columns"] = missing
    summary["saved_five_block_rank"] = "five_block_rank" in saved
    inputs_by_code = {}
    matches = []
    for code, module in modules.items():
        try:
            inputs, evidence = recalculate(saved, book, date, module)
        except (KeyError, ValueError) as error:
            inputs, evidence = None, {"error": str(error)}
        inputs_by_code[code] = inputs
        summary["features"][code] = {"commit": FEATURE_REFS[code], "saved_comparison": evidence}
        code_matches = all(
            report["mismatches"] == 0 for report in evidence.values()
        ) if inputs is not None else False
        for name, (weights, _) in weights_by_name.items():
            scored = reproduce(inputs, pipeline, weights, None) if inputs is not None and not missing else None
            for mode in RANK_MODES:
                candidate = {"feature_code": code, "weights": name, "rank_mode": mode, "final_rank_mode": "unique", "matches": False}
                summary["candidates"].append(candidate)
                if scored is None:
                    candidate["status"] = "scoring_inputs_missing" if missing else "feature_recalculation_failed"
                    continue
                replay = apply_five_block_rank(scored, mode)
                report, stages = compare(saved, replay)
                top = top_diagnostics(replay, portfolios)
                folder = output / f"{code}-{name}-{mode}"
                folder.mkdir()
                report.to_csv(folder / "m00_comparison.csv", index=False, encoding="utf-8-sig")
                top.to_csv(folder / "m00_top.csv", index=False, encoding="utf-8-sig")
                top_counts = {f"top{count}": int((~group["match"]).sum()) for count, group in top.groupby("top")}
                accepted = code_matches and not any(top_counts.values()) and all(
                    stages.get(stage) == {"compared": len(saved), "mismatches": 0}
                    for stage in REQUIRED_STAGES
                )
                candidate.update(stages=stages, top_mismatch_races=top_counts, matches=accepted)
                if accepted:
                    matches.append((code, name, mode, "unique"))
                elif (
                    code_matches and not any(top_counts.values())
                    and all(stages.get(stage) == {"compared": len(saved), "mismatches": 0}
                            for stage in ("score", "five_block_rank"))
                    and stages["rank"]["mismatches"] > 0
                    and saved["rank"].notna().all()
                ):
                    dense = apply_final_rank(replay, "dense")
                    dense_report, dense_stages = compare(saved, dense)
                    dense_report["reproduced_portfolio_rank"] = dense["portfolio_rank"]
                    dense_report.to_csv(folder / "m00_final_rank_dense.csv", index=False, encoding="utf-8-sig")
                    dense_matches = dense_stages["rank"]["mismatches"] == 0
                    summary["candidates"].append({
                        **candidate, "final_rank_mode": "dense", "stages": dense_stages, "matches": dense_matches,
                    })
                    if dense_matches:
                        matches.append((code, name, mode, "dense"))
    summary["status"] = ("identified" if len(matches) == 1 else
                         "ambiguous" if matches else
                         "unverifiable" if missing or not summary["saved_five_block_rank"] else "no_match")
    if len(matches) != 1 and not (compare_ambiguous and len(matches) == 2):
        return

    paths = []
    for code, name, mode, final_mode in matches:
        weights, metadata = weights_by_name[name]
        folder = "exclusions"
        if len(matches) == 2:
            folder += f"-{code}-{name}-{mode}-{final_mode}"
        path = output / folder
        result = run(
            inputs_by_code[code], pipeline, weights, exclusion, path,
            metadata={**metadata, "feature_commit": FEATURE_REFS[code], "rank_mode": mode,
                      "final_rank_mode": final_mode},
            five_block_rank_mode=mode, final_rank_mode=final_mode, saved_portfolios=portfolios,
        )
        if len(result["variants"]) != 116:
            raise RuntimeError("一致候補で116バリアントを完了できませんでした")
        paths.append(path)

    summary["exclusion_variants"] = 116 * len(paths)
    if len(paths) == 2:
        differences = compare_experiments(paths)
        differences.to_csv(output / "experiment_comparison.csv", encoding="utf-8-sig")
        same = differences.eq(0).all(axis=1)
        summary["experiment_comparison"] = {
            "status": "common" if same.all() else "different",
            "identical_variants": int(same.sum()),
            "mismatches": differences.sum().to_dict(),
            "candidate_outputs": [path.name for path in paths],
        }


def write_json(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("workbooks", nargs="+", type=Path, help="YYYYMMDD_plain.xlsx")
    parser.add_argument("--output", required=True, type=Path, help="新規出力ディレクトリ")
    parser.add_argument("--compare-ambiguous", action="store_true",
                        help="M00一致が2候補の日に両候補で除外を実行し比較")
    args = parser.parse_args()
    dates = []
    for path in args.workbooks:
        match = re.fullmatch(r"(\d{8})_plain\.xlsx", path.name)
        if not match:
            parser.error(f"開催日を YYYYMMDD_plain.xlsx 形式で指定してください: {path.name}")
        date = match[1]
        datetime.strptime(date, "%Y%m%d")
        dates.append(date)
    if len(set(dates)) != len(dates):
        parser.error("開催日が重複しています")
    from tools import feature_exclusion as exclusion

    pipeline = importlib.import_module("1_keibayosou_pipeline")
    modules = dict(feature_modules())
    weights = dict(weight_generations(pipeline))
    args.output.mkdir(parents=True, exist_ok=False)
    results = []
    for path, date in zip(args.workbooks, dates):
        output = args.output / date
        output.mkdir()
        summary = {"date": date, "workbook": path.name, "features": {}, "candidates": [], "exclusion_variants": 0}
        try:
            summary["input_sha256"] = sha256_file(path)
            replay_workbook(path, output, pipeline, exclusion, modules, weights, summary,
                            compare_ambiguous=args.compare_ambiguous)
        except (BadZipFile, KeyError, OSError, ValueError) as error:
            summary.update(status="unverifiable", error=str(error))
        write_json(output / "generation.json", summary)
        results.append(summary)
        print(date, summary["status"], summary["exclusion_variants"], flush=True)
    write_json(args.output / "batch.json", {
        "weights": {name: metadata for name, (_, metadata) in weights.items()}, "days": results,
    })
    return int(any(day["status"] != "identified" and "experiment_comparison" not in day
                   for day in results))


if __name__ == "__main__":
    raise SystemExit(main())
