"""Run the unchanged Issue #75 DL learner and inference in a standalone process."""
import argparse
import importlib
import io
import json
import re
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

from .policy import SCORING_COMMIT
from .validation import digest, json_bytes, preserve

RUNNER = "1_keibayosou_best_import_roi_runner.py"
RUNNER_SHA256 = "7a3ca48bdd06f9ac29b0fafef0340a32ad2b2d942e06c1381c5795ce9266e023"
SETTINGS = dict(seed=42, split="random rows 80/20", batch_size=256, epochs=20, optimizer="Adam",
                learning_rate=0.001, loss="BCEWithLogitsLoss", layers=[64, 32, 1], dropout=0.2)


def checked_bytes(path, expected):
    data = path.read_bytes()
    if digest(data) != expected:
        raise ValueError(f"DL source bytes differ: {path.name}")
    return data


def generate(adapter, master, workbook, captures, output, *, cutoff, trial=False):
    """Train once, then predict every captured race from exactly its market bytes."""
    head = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=adapter, text=True).strip()
    if head != SCORING_COMMIT or subprocess.check_output(
        ["git", "status", "--porcelain", "--untracked-files=no"], cwd=adapter, text=True
    ).strip():
        raise ValueError("clean fixed DL adapter required")
    source = adapter / RUNNER
    checked_bytes(source, RUNNER_SHA256)
    if output.exists():
        raise ValueError("DL output must be a new directory")
    cutoff_date = datetime.fromisoformat(cutoff)
    if cutoff_date.utcoffset() is None or cutoff_date > datetime.now(timezone.utc):
        raise ValueError("training cutoff must be an elapsed, time-zoned timestamp")
    sys.path.insert(0, str(adapter.resolve()))
    runner = importlib.import_module(source.stem)
    if Path(runner.__file__).resolve() != source.resolve():
        raise ValueError("DL runner did not load from the fixed adapter")
    pd, torch = runner.pd, runner.torch
    master_sha = digest(master.read_bytes())
    with pd.ExcelFile(master, engine="openpyxl") as historical:
        dates = sorted(historical.sheet_names)
    if not dates or any(not re.fullmatch(r"20\d{6}", name) for name in dates):
        raise ValueError("training master must identify every date sheet")
    if dates[-1] >= cutoff_date.strftime("%Y%m%d"):
        raise ValueError("training master includes data on or beyond the cutoff day")

    now = runner._ensure_rid_umaban(runner._load_now_data(workbook))
    workbook_sha = digest(workbook.read_bytes())
    frames, captures_by_id = [], {}
    for folder in captures:
        raw = (folder / "market.json").read_bytes()
        log = json.loads((folder / "acquisition.json").read_bytes())
        quotes = json.loads(raw)
        day, race = quotes["day"], quotes["race_id"]
        if (not re.fullmatch(r"20\d{6}", day) or not re.fullmatch(r"20\d{10}", race)
                or race in captures_by_id):
            raise ValueError("invalid or duplicated race key")
        if (log.get("lane") != ("test_clock" if trial else "observed")
                or log["market_sha256"] != digest(raw) or (log["day"], log["race_id"]) != (day, race)):
            raise ValueError("DL requires the same market observation and acquisition record")
        response = checked_bytes(folder / "response.bin", log["response_sha256"])
        if not response:
            raise ValueError("empty market extraction response")
        completed = datetime.fromisoformat(log["completed_at"])
        if (completed.utcoffset() is None or cutoff_date > completed
                or completed > datetime.now(timezone.utc)):
            raise ValueError("invalid DL training/market boundary")
        field = now.loc[now["rid_str"].eq(race)].copy()
        market = pd.DataFrame(quotes["rows"]).rename(columns={"horse_no": "馬番"})
        if field.empty or set(field["馬番"]) != set(market["馬番"]):
            raise ValueError("DL market and workbook must contain the same horses")
        field = field.merge(market, on="馬番", validate="one_to_one")
        field["人気"] = field["popularity"]
        field["単勝オッズ"] = field["odds"]
        frames.append(field)
        captures_by_id[race] = (day, digest(raw), digest((folder / "acquisition.json").read_bytes()))

    if not frames:
        raise ValueError("at least one market observation is required")
    df = runner._build_training_dataframe(master)
    model, mean, std = runner._train_model(df[runner.DL_FEATURE_COLS].to_numpy(dtype="float32"),
                                           df["y"].to_numpy(dtype="float32"))
    trained_at = datetime.now(timezone.utc).isoformat()
    model_data = io.BytesIO()
    torch.save({"model": model.state_dict(), "mean": mean.tolist(), "std": std.tolist()}, model_data)
    model_bytes = model_data.getvalue()
    inference = runner._predict_dl_rank(model, mean, std, pd.concat(frames, ignore_index=True))
    inferred_at = datetime.now(timezone.utc).isoformat()
    meta = dict(lane="test_clock" if trial else "observed", code_commit=head, runtime_source_sha256=RUNNER_SHA256,
                training_master_sha256=master_sha, training_period=[dates[0], dates[-1]], training_cutoff=cutoff,
                training_rows=len(df), settings=SETTINGS, model_sha256=digest(model_bytes),
                trained_at=trained_at, completed_at=inferred_at, input_sha256=workbook_sha,
                torch_version=str(torch.__version__), pandas_version=pd.__version__)
    files = {"meta.json": json_bytes(meta), "model.pt": model_bytes}
    for race, group in inference.groupby("rid_str"):
        day, market_sha, log_sha = captures_by_id[race]
        rows = [dict(horse_no=int(h), rank=int(r), probability=float(p)) for h, r, p
                in group[["馬番", "dl_rank", "dl_prob"]].itertuples(index=False, name=None)]
        files[f"{race}.json"] = json_bytes(dict(meta, day=day, race_id=race, market_sha256=market_sha,
                                               acquisition_log_sha256=log_sha, rows=rows))
    return preserve(output, files)


def verify_generation(path, master, adapter, expected_runtime, *, trial=False):
    """Verify all physical artifacts from the generator before formal ingestion."""
    from .__main__ import verify_bundle

    if expected_runtime != RUNNER_SHA256:
        raise ValueError("DL runtime differs from the fixed generation")
    meta = verify_bundle(path.parent)
    evidence = json.loads(path.read_bytes())
    lane = "test_clock" if trial else "observed"
    if (meta["lane"] != lane or evidence["lane"] != lane
            or meta["code_commit"] != SCORING_COMMIT or meta["runtime_source_sha256"] != expected_runtime
            or meta["settings"] != SETTINGS or any(evidence.get(k) != value for k, value in meta.items())):
        raise ValueError("verified current DL generation is required")
    manifest = json.loads((path.parent / "manifest.json").read_bytes())
    checked_bytes(path, manifest[path.name])
    checked_bytes(path.parent / "model.pt", meta["model_sha256"])
    checked_bytes(master, meta["training_master_sha256"])
    checked_bytes(adapter / RUNNER, expected_runtime)
    cutoff, trained, completed = (datetime.fromisoformat(meta[k]) for k in
                                  ("training_cutoff", "trained_at", "completed_at"))
    if (any(t.utcoffset() is None for t in (cutoff, trained, completed))
            or not cutoff <= trained <= completed <= datetime.now(timezone.utc)
            or meta["training_period"][-1] >= cutoff.strftime("%Y%m%d")):
        raise ValueError("invalid DL training provenance")
    return evidence


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("adapter", "master", "workbook", "output"):
        parser.add_argument(name, type=Path)
    parser.add_argument("market", nargs="+", type=Path)
    parser.add_argument("--cutoff", required=True)
    parser.add_argument("--trial", action="store_true")
    args = parser.parse_args()
    print(json.dumps(generate(args.adapter, args.master, args.workbook, args.market, args.output,
                              cutoff=args.cutoff, trial=args.trial), indent=2))


if __name__ == "__main__":
    main()
