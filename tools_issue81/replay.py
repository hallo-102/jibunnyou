"""Reuse the fixed Issue #75 adapter to replay ordinary workbooks locally."""
import hashlib
import importlib
import sys
import subprocess
from pathlib import Path

ADAPTER_SHA = "0ffded1605f8d413f790ab226be83cbe600ca443"


def replay(path, day, adapter_root):
    actual = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=adapter_root, text=True).strip()
    if actual != ADAPTER_SHA or subprocess.check_output(
        ["git", "status", "--porcelain", "--untracked-files=no"], cwd=adapter_root, text=True
    ).strip():
        raise ValueError("a clean Issue #75 adapter at the fixed SHA is required")
    sys.path.insert(0, str(adapter_root.resolve()))
    from tools_baseline_repro.adapter import generations as generations
    from tools_baseline_repro.adapter.ranking import apply_final_rank
    from tools_baseline_repro.reproduce import reproduce, compare

    pipeline = importlib.import_module("1_keibayosou_pipeline")
    book = generations.pd.read_excel(path, sheet_name=None, engine="openpyxl")
    if "確定結果_原本" in book:
        raise ValueError("result workbook cannot supply predictions")
    saved = generations.normalize_keys(book["今走レース情報"], pipeline, "今走")
    bets = book["買い目_レース別1行"]
    portfolios = generations.portfolio_reference(bets, saved, pipeline)
    target = generations.normalize_keys(book["TARGET"], pipeline, "TARGET")
    keys = ["rid_str", "馬番"]
    if not saved.set_index(keys)[["score", "rank"]].sort_index().astype(float).equals(
        target.set_index(keys)[["score", "rank"]].sort_index().astype(float)
    ):
        raise ValueError("TARGET and saved predictions differ")
    modules = dict(generations.feature_modules())
    inputs, evidence = generations.recalculate(saved, book, day, modules["pre"])
    if any(item["mismatches"] for item in evidence.values()):
        raise ValueError("saved historical features differ from replay")
    outputs = {}
    pipeline_source = Path(pipeline.__file__).resolve()
    source_hashes = {path.relative_to(adapter_root.resolve()).as_posix():
                     hashlib.sha256(path.read_bytes()).hexdigest()
                     for path in (pipeline_source,
                                  Path(generations.__file__).resolve(),
                                  Path(sys.modules[reproduce.__module__].__file__).resolve())}
    weights_by_name = list(generations.weight_generations(pipeline))
    fixed_inputs, _ = generations.recalculate(saved, book, day, modules["post"])
    for names, frame in ((("V00", "V01"), inputs), (("V02", "V03"), fixed_inputs)):
        for model, (_, (weights, metadata)) in zip(names, weights_by_name, strict=True):
            code = "pre" if model in ("V00", "V01") else "post"
            feature_ref = generations.FEATURE_REFS[code]
            feature_source = generations.git_blob(feature_ref, generations.FEATURE_FILE)
            actual = dict(metadata, feature_code_commit=feature_ref, scoring_code_commit=ADAPTER_SHA,
                          runtime_source_sha256={**source_hashes, generations.FEATURE_FILE:
                                                 hashlib.sha256(feature_source).hexdigest()})
            outputs[model] = (reproduce(frame.copy(), pipeline, weights, None), actual)
    for column in ("マスタrating百分位", "近3走平均タイム指数"):
        inputs = inputs.merge(target[[*keys, column]], on=keys, validate="one_to_one")
    old = outputs["V00"][0]
    _, stages = compare(saved, old)
    top = generations.top_diagnostics(old, portfolios)
    dense = apply_final_rank(old, "dense")
    _, dense_stages = compare(saved, dense)
    checks = {"horses": len(saved), "races": len(portfolios[5]),
              "score_mismatches": stages["score"]["mismatches"],
              "rank_mismatches": min(stages["rank"]["mismatches"], dense_stages["rank"]["mismatches"]),
              "top_mismatches": int((~top["match"]).sum())}
    return pipeline, inputs, bets, outputs, checks
