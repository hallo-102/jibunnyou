"""Read-only adapter for an approved caller with actual scorer runtime objects."""
import json
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from model_registry import normalized_weights_sha256

from .__main__ import bundle, freeze_pre, save_pre, verify_bundle
from .policy import FEATURE_COLUMNS, RUNTIME_SOURCES, SCORING_COMMIT, VERSIONS
from .validation import FEATURE_COMMIT, csv_bytes, digest, json_bytes


def capture_model(*, runtime_sources, scoring_commit, feature_commit, config_path,
                  actual_weight_path, actual_model_name, effective_weights):
    """Invoke in the scorer process with resolved source paths and its loaded weight map."""
    configured = Path(config_path).read_bytes()
    config = json.loads(configured)
    measured = {name: digest(Path(runtime_sources[name]).read_bytes()) for name in RUNTIME_SOURCES}
    if measured != RUNTIME_SOURCES or scoring_commit != SCORING_COMMIT or feature_commit != FEATURE_COMMIT:
        raise ValueError("loaded runtime sources differ from the approved replay generation")
    return dict(configured_model_name=config["model_name"], configured_weight_sha256=config["file_sha256"],
                runtime_config_sha256=digest(configured), runtime_source_sha256=measured,
                actual_model_name=actual_model_name, actual_weight_file_sha256=digest(Path(actual_weight_path).read_bytes()),
                actual_effective_weight_sha256=normalized_weights_sha256(effective_weights),
                scoring_code_commit=scoring_commit, feature_code_commit=feature_commit)


def publish_pre(store, workbook, *, expected_excel_sha256, race, models, predictions, features):
    """Stage an already completed workbook and runtime export, then seal the chosen ID."""
    data = workbook.read_bytes()
    if digest(data) != expected_excel_sha256:
        raise ValueError("final Excel differs from the caller's completion evidence")
    current = datetime.now(timezone.utc).isoformat()
    metadata = dict(race, models=models, original_excel_sha256=expected_excel_sha256,
                    versions=VERSIONS, feature_columns=FEATURE_COLUMNS, fixed_at=current)
    # A retry must retain the initial timestamp and all originally published bytes.
    existing = bundle(store, "pre_race", metadata)
    if existing.is_dir():
        metadata["fixed_at"] = verify_bundle(existing)["fixed_at"]
    with TemporaryDirectory() as directory:
        source = Path(directory)
        (source / "original.xlsx").write_bytes(data)
        (source / "meta.json").write_bytes(json_bytes(metadata))
        (source / "predictions.csv").write_bytes(csv_bytes(predictions))
        (source / "features.csv").write_bytes(csv_bytes(features))
        save_pre(store, source)
    return freeze_pre(store, dict(day=race["day"], race_id=race["race_id"], snapshot_id=race["id"]))
