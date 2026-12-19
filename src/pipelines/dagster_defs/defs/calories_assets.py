import json
import joblib
import math
import os
import smtplib
import subprocess
import sys
from datetime import timedelta
from pathlib import Path
from typing import Any

import dagster as dg
import numpy as np
import yaml

from src.nutrition_core.exception.val_exception import DataValidationError

PROJECT_ROOT = Path(__file__).resolve().parents[4]
RAW_DIR = PROJECT_ROOT / "Artifacts" / "data" / "ml_calories" / "raw"
VALIDATED_DIR = PROJECT_ROOT / "Artifacts" / "data" / "ml_calories" / "validated"
TRANSFORMED_DIR = PROJECT_ROOT / "Artifacts" / "data" / "ml_calories" / "transformed"
MODELS_DIR = PROJECT_ROOT / "Artifacts" / "data" / "ml_calories" / "models"
REPORTS_DIR = PROJECT_ROOT / "Artifacts" / "reports" / "ml_calories"
PARTITIONS = dg.DailyPartitionsDefinition(start_date="2026-12-06", timezone="UTC")
BACKFILL_POLICY = dg.BackfillPolicy.multi_run(max_partitions_per_run=7)

INGESTION_CONFIG = PROJECT_ROOT / "config" / "pipelines" / "ml_calories" / "data_ingestion.yaml"
VALIDATION_CONFIG = PROJECT_ROOT / "config" / "pipelines" / "ml_calories" / "data_val.yaml"
DRIFT_CONFIG = PROJECT_ROOT / "config" / "pipelines" / "ml_calories" / "evidently_profile.yaml"
TRANSFORMATION_CONFIG = (
    PROJECT_ROOT / "config" / "pipelines" / "ml_calories" / "data_transformation.yaml"
)
TRAINING_CONFIG = PROJECT_ROOT / "config" / "pipelines" / "ml_calories" / "train_params.yaml"
BENTO_HOME = PROJECT_ROOT / "Artifacts" / "data" / "ml_calories" / "bentoml"


def _run_python(script: str, *args: str) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    env["PYTHONPATH"] = str(PROJECT_ROOT)
    env["PYTHONUTF8"] = "1"
    env["PYTHONIOENCODING"] = "utf-8"
    try:
        return subprocess.run(
            [sys.executable, str(PROJECT_ROOT / script), *args],
            cwd=PROJECT_ROOT,
            env=env,
            text=True,
            capture_output=True,
            check=True,
        )
    except subprocess.CalledProcessError as error:
        stderr = (error.stderr or "").strip()
        stdout = (error.stdout or "").strip()
        details = stderr or stdout or "No subprocess output was captured"
        raise RuntimeError(
            f"{script} failed with exit code {error.returncode}:\n{details}"
        ) from error


def _json(path: Path) -> dict[str, Any]:
    if not path.is_file():
        raise FileNotFoundError(f"Required report was not found: {path}")
    report = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(report, dict):
        raise ValueError(f"Required report must contain a JSON object: {path}")
    return report


def _check_report(path: Path) -> tuple[dict[str, Any], str | None]:
    try:
        return _json(path), None
    except FileNotFoundError as exc:
        return {}, str(exc)
    except ValueError as exc:
        return {}, f"Invalid JSON report at {path}: {exc}"


def _training_artifact_paths(metric_results: Any) -> dict[str, dict[str, str]]:
    if not isinstance(metric_results, dict):
        return {}

    from src.pipelines.ml_pipelines.calories_pred.model_register import (
        resolve_report_artifact_path,
    )

    artifact_paths: dict[str, dict[str, str]] = {}
    for metric_name, result in metric_results.items():
        if not isinstance(result, dict):
            continue
        paths = {
            artifact_name: str(resolve_report_artifact_path(path_value))
            for artifact_name in ("model_path", "inference_pipeline_path")
            if isinstance(path_value := result.get(artifact_name), str) and path_value.strip()
        }
        if paths:
            artifact_paths[metric_name] = paths
    return artifact_paths


def _get_drift_status(
    report: dict[str, Any],
) -> tuple[bool, float | None, float]:
    from src.pipelines.ml_pipelines.calories_pred.data_val import (
        get_dataset_drift_status,
    )

    profile_path = PROJECT_ROOT / "config" / "pipelines" / "ml_calories" / "evidently_profile.yaml"
    drift_config = yaml.safe_load(profile_path.read_text(encoding="utf-8")) or {}
    options = drift_config.get("data_drift", drift_config.get("drift_options", {}))
    threshold = float(options.get("dataset_drift_share", options.get("drift_share", 0.5)))
    dataset_drift, drift_share = get_dataset_drift_status(report, threshold)
    return dataset_drift, drift_share, threshold


calories_external_source = dg.AssetSpec(
    key="calories_external_source",
    group_name="tabular_ml",
    description="PostgreSQL calories source exposed as an external source asset.",
    metadata={
        "source_system": "PostgreSQL",
        "schema_name": "raw",
        "table_name": "calories",
        "dataset_schema": "config/datasets/calories.yaml",
        "pipeline_configs": [
            str(INGESTION_CONFIG.relative_to(PROJECT_ROOT)),
            str(VALIDATION_CONFIG.relative_to(PROJECT_ROOT)),
            str(DRIFT_CONFIG.relative_to(PROJECT_ROOT)),
            str(TRANSFORMATION_CONFIG.relative_to(PROJECT_ROOT)),
            str(TRAINING_CONFIG.relative_to(PROJECT_ROOT)),
            "config/pipelines/ml_calories/hydra_config.yaml",
            "config/pipelines/ml_calories/bentofile.yaml",
        ],
    },
)


@dg.asset(
    key="calories_ingest",
    deps=[
        dg.AssetDep(
            calories_external_source.key,
            partition_mapping=dg.AllPartitionMapping(),
        )
    ],
    partitions_def=PARTITIONS,
    backfill_policy=BACKFILL_POLICY,
    group_name="tabular_ml",
    freshness_policy=dg.FreshnessPolicy.time_window(
        fail_window=timedelta(hours=24),
        warn_window=timedelta(hours=12),
    ),
    description="Extract and split calories data from PostgreSQL.",
)
def calories_ingest() -> dg.MaterializeResult:
    config_path = INGESTION_CONFIG
    with config_path.open("r", encoding="utf-8") as file:
        config = yaml.safe_load(file)

    from src.pipelines.ml_pipelines.calories_pred.data_ingest import CaloriesDataIngestion

    pipeline = CaloriesDataIngestion(config)
    pipeline.run(report_output_dir=str(REPORTS_DIR / "ingestion"))

    report = _json(REPORTS_DIR / "ingestion" / "ingestion_report.json")
    raw_dir = Path(config["feature_store"].get("export_dir", str(RAW_DIR)))
    if not raw_dir.is_absolute():
        raw_dir = PROJECT_ROOT / raw_dir
    output_files = {
        name: raw_dir / name for name in ("current_data.csv", "train.csv", "val.csv", "test.csv")
    }
    missing_files = [str(path) for path in output_files.values() if not path.is_file()]
    if missing_files:
        raise FileNotFoundError(
            "Calories ingestion did not create required files: " + ", ".join(missing_files)
        )

    metrics = report.get("metrics", {})
    return dg.MaterializeResult(
        metadata={
            "total_rows": dg.MetadataValue.int(int(metrics.get("total_rows", 0))),
            "train_rows": dg.MetadataValue.int(int(metrics.get("train_rows", 0))),
            "validation_rows": dg.MetadataValue.int(int(metrics.get("validation_rows", 0))),
            "test_rows": dg.MetadataValue.int(int(metrics.get("test_rows", 0))),
            "raw_path": dg.MetadataValue.path(str(raw_dir)),
            "output_files": dg.MetadataValue.json(
                {name: str(path) for name, path in output_files.items()}
            ),
            "ingestion_report": dg.MetadataValue.path(
                str(REPORTS_DIR / "ingestion" / "ingestion_report.json")
            ),
        }
    )


@dg.asset(
    key="eval_drift",
    deps=[
        dg.AssetDep(
            calories_ingest,
            partition_mapping=dg.IdentityPartitionMapping(),
        )
    ],
    partitions_def=PARTITIONS,
    backfill_policy=BACKFILL_POLICY,
    group_name="tabular_ml",
    description="Run Evidently drift evaluation for the ingested training split.",
)
def eval_drift() -> dg.MaterializeResult:
    _run_python("src/pipelines/ml_pipelines/calories_pred/data_val.py")
    report_path = REPORTS_DIR / "evidently" / "drift_report.json"
    report = _json(report_path)
    validation_report_path = REPORTS_DIR / "validation" / "validation_report.json"
    validation_report = _json(validation_report_path)

    dataset_drift, drift_share, drift_threshold = _get_drift_status(report)
    metadata: dict[str, dg.MetadataValue] = {
        "drift_report": dg.MetadataValue.path(str(report_path)),
        "validation_report": dg.MetadataValue.path(str(validation_report_path)),
        "validation_status": dg.MetadataValue.text(str(validation_report.get("status", "UNKNOWN"))),
        "dataset_drift": dg.MetadataValue.bool(dataset_drift),
        "drift_threshold": dg.MetadataValue.float(drift_threshold),
    }
    if drift_share is not None:
        metadata["dataset_drift_share"] = dg.MetadataValue.float(float(drift_share))
    for split in ("train", "val", "test"):
        split_report = validation_report.get(split, {})
        metadata[f"{split}_error_count"] = dg.MetadataValue.int(
            int(split_report.get("error_count", 0))
        )
    inference_report = validation_report.get("inference", {})
    metadata["inference_status"] = dg.MetadataValue.text(
        str(inference_report.get("status", "MISSING"))
    )
    metadata["inference_error_count"] = dg.MetadataValue.int(
        int(inference_report.get("error_count", 0))
    )
    return dg.MaterializeResult(metadata=metadata)


@dg.asset(
    key="calories_validate",
    deps=[
        dg.AssetDep(
            eval_drift,
            partition_mapping=dg.IdentityPartitionMapping(),
        )
    ],
    partitions_def=PARTITIONS,
    backfill_policy=BACKFILL_POLICY,
    automation_condition=(
        dg.AutomationCondition.eager() & dg.AutomationCondition.all_deps_blocking_checks_passed()
    ),
    group_name="tabular_ml",
    description="Pandera validation and Evidently drift gate.",
)
def calories_validate() -> dg.MaterializeResult:
    validation_report = _json(REPORTS_DIR / "validation" / "validation_report.json")
    drift_report = _json(REPORTS_DIR / "evidently" / "drift_report.json")

    error_counts = {}
    error_rates = {}
    for split in ("train", "val", "test"):
        split_report = validation_report.get(split, {})
        error_counts[split] = int(split_report.get("error_count", 0))
        total_records = int(split_report.get("total_records", 0))
        error_rates[split] = error_counts[split] / total_records if total_records else 0.0
    inference_report = validation_report.get("inference", {})
    inference_records = int(inference_report.get("total_records", 0))
    inference_error_count = int(inference_report.get("error_count", 0))
    inference_error_rate = inference_error_count / inference_records if inference_records else 0.0
    dataset_drift, drift_share, drift_threshold = _get_drift_status(drift_report)
    metadata: dict[str, dg.MetadataValue] = {
        "validation_status": dg.MetadataValue.text(str(validation_report.get("status"))),
        "train_error_count": dg.MetadataValue.int(error_counts["train"]),
        "val_error_count": dg.MetadataValue.int(error_counts["val"]),
        "test_error_count": dg.MetadataValue.int(error_counts["test"]),
        "error_rates": dg.MetadataValue.json(error_rates),
        "inference_status": dg.MetadataValue.text(str(inference_report.get("status", "MISSING"))),
        "inference_error_count": dg.MetadataValue.int(inference_error_count),
        "inference_error_rate": dg.MetadataValue.float(inference_error_rate),
        "validated_path": dg.MetadataValue.path(str(VALIDATED_DIR)),
        "dataset_drift": dg.MetadataValue.bool(dataset_drift),
        "drift_threshold": dg.MetadataValue.float(drift_threshold),
    }
    if drift_share is not None:
        metadata["dataset_drift_share"] = dg.MetadataValue.float(drift_share)
    return dg.MaterializeResult(metadata=metadata)


@dg.asset_check(
    asset=calories_validate,
    partitions_def=PARTITIONS,
    blocking=True,
)
def validate_calories_data() -> dg.AssetCheckResult:
    validation_path = REPORTS_DIR / "validation" / "validation_report.json"
    drift_path = REPORTS_DIR / "evidently" / "drift_report.json"
    validation_report, validation_error = _check_report(validation_path)
    drift_report, drift_error = _check_report(drift_path)
    base_metadata = {
        "validation_report": dg.MetadataValue.path(str(validation_path)),
        "drift_report": dg.MetadataValue.path(str(drift_path)),
    }
    report_error = validation_error or drift_error
    if report_error:
        return dg.AssetCheckResult(
            passed=False,
            description=report_error,
            metadata=base_metadata,
        )

    if validation_report.get("status") != "PASSED":
        return dg.AssetCheckResult(
            passed=False,
            description="Validation report is not PASSED.",
            metadata={
                **base_metadata,
                "validation_status": dg.MetadataValue.text(
                    str(validation_report.get("status", "MISSING"))
                ),
            },
        )

    inference_report = validation_report.get("inference", {})
    inference_records = int(inference_report.get("total_records", 0))
    inference_errors = int(inference_report.get("error_count", 0))
    inference_error_rate = inference_errors / inference_records if inference_records else 0.0
    if inference_report.get("status") != "PASSED" or inference_errors:
        return dg.AssetCheckResult(
            passed=False,
            description="Inference split failed Pandera validation.",
            metadata={
                **base_metadata,
                "inference_status": dg.MetadataValue.text(
                    str(inference_report.get("status", "MISSING"))
                ),
                "inference_error_count": dg.MetadataValue.int(inference_errors),
                "inference_error_rate": dg.MetadataValue.float(inference_error_rate),
            },
        )

    total_error_rate = 0.0
    total_records = 0
    errors = 0
    split_error_rates = {}
    for split in ("train", "val", "test"):
        split_report = validation_report.get(split, {})
        if split_report.get("status") != "PASSED":
            return dg.AssetCheckResult(
                passed=False,
                description=f"{split} split failed Pandera validation.",
                metadata={
                    **base_metadata,
                    "failed_split": dg.MetadataValue.text(split),
                    "split_status": dg.MetadataValue.text(
                        str(split_report.get("status", "MISSING"))
                    ),
                    "error_count": dg.MetadataValue.int(int(split_report.get("error_count", 0))),
                },
            )
        errors += int(split_report.get("error_count", 0))
        total_records += int(split_report.get("total_records", 0))
        records = int(split_report.get("total_records", 0))
        split_error_rates[split] = (
            int(split_report.get("error_count", 0)) / records if records else 0.0
        )

    if total_records:
        total_error_rate = errors / total_records
    try:
        dataset_drift, drift_share, drift_threshold = _get_drift_status(drift_report)
    except (DataValidationError, TypeError, ValueError) as exc:
        return dg.AssetCheckResult(
            passed=False,
            description=f"Unable to evaluate Evidently drift report: {exc}",
            metadata={
                **base_metadata,
                "total_error_rate": dg.MetadataValue.float(total_error_rate),
                "split_error_rates": dg.MetadataValue.json(split_error_rates),
                "total_records": dg.MetadataValue.int(total_records),
            },
        )

    passed = (
        total_records > 0
        and total_error_rate < 0.05
        and not dataset_drift
        and drift_share is not None
    )
    return dg.AssetCheckResult(
        passed=passed,
        description=(
            f"error_rate={total_error_rate:.4f}, "
            f"dataset_drift_share={drift_share}, threshold={drift_threshold}"
        ),
        metadata={
            **base_metadata,
            "validation_status": dg.MetadataValue.text("PASSED"),
            "inference_status": dg.MetadataValue.text("PASSED"),
            "inference_error_count": dg.MetadataValue.int(inference_errors),
            "inference_error_rate": dg.MetadataValue.float(inference_error_rate),
            "total_error_rate": dg.MetadataValue.float(total_error_rate),
            "split_error_rates": dg.MetadataValue.json(split_error_rates),
            "total_records": dg.MetadataValue.int(total_records),
            "dataset_drift": dg.MetadataValue.bool(dataset_drift),
            "dataset_drift_share": (
                dg.MetadataValue.float(drift_share)
                if drift_share is not None
                else dg.MetadataValue.text("missing")
            ),
            "drift_threshold": dg.MetadataValue.float(drift_threshold),
        },
    )


@dg.asset(
    key="calories_transform",
    deps=[
        dg.AssetDep(
            calories_validate,
            partition_mapping=dg.IdentityPartitionMapping(),
        )
    ],
    partitions_def=PARTITIONS,
    backfill_policy=BACKFILL_POLICY,
    automation_condition=(
        dg.AutomationCondition.eager() & dg.AutomationCondition.all_deps_blocking_checks_passed()
    ),
    group_name="tabular_ml",
    description="Transform validated calories splits and save the fitted preprocessor.",
)
def calories_transform() -> dg.MaterializeResult:
    _run_python("src/pipelines/ml_pipelines/calories_pred/data_trans.py")
    report = _json(REPORTS_DIR / "transformation" / "transformation_report.json")
    return dg.MaterializeResult(
        metadata={
            "transformation_status": dg.MetadataValue.text(str(report.get("status", "SUCCESS"))),
            "output_shapes": dg.MetadataValue.json(report.get("output_shapes", {})),
            "transformed_path": dg.MetadataValue.path(str(TRANSFORMED_DIR)),
            "preprocessor": dg.MetadataValue.path(str(TRANSFORMED_DIR / "preprocessing.pkl")),
        }
    )


@dg.asset_check(
    asset=calories_transform,
    partitions_def=PARTITIONS,
    blocking=True,
)
def validate_transformed_calories() -> dg.AssetCheckResult:
    preprocessor_path = TRANSFORMED_DIR / "preprocessing.pkl"
    if not preprocessor_path.is_file():
        return dg.AssetCheckResult(
            passed=False,
            description="preprocessing.pkl is missing.",
            metadata={"preprocessor_path": dg.MetadataValue.path(str(preprocessor_path))},
        )
    try:
        preprocessor = joblib.load(preprocessor_path)
        feature_count = len(preprocessor.get_feature_names_out())
    except (OSError, EOFError, ValueError, TypeError, AttributeError, ImportError) as exc:
        return dg.AssetCheckResult(
            passed=False,
            description=f"Unable to load fitted preprocessor: {exc}",
            metadata={"preprocessor_path": dg.MetadataValue.path(str(preprocessor_path))},
        )
    shapes = {}
    for split in ("train", "val", "test"):
        array_path = TRANSFORMED_DIR / f"{split}.npy"
        if not array_path.is_file():
            return dg.AssetCheckResult(
                passed=False,
                description=f"{array_path.name} is missing.",
                metadata={
                    "feature_count": dg.MetadataValue.int(feature_count),
                    "observed_shapes": dg.MetadataValue.json(shapes),
                    "missing_file": dg.MetadataValue.path(str(array_path)),
                },
            )
        try:
            array = np.load(array_path, allow_pickle=False)
        except (OSError, EOFError, ValueError) as exc:
            return dg.AssetCheckResult(
                passed=False,
                description=f"Unable to load {array_path.name}: {exc}",
                metadata={
                    "feature_count": dg.MetadataValue.int(feature_count),
                    "observed_shapes": dg.MetadataValue.json(shapes),
                    "invalid_file": dg.MetadataValue.path(str(array_path)),
                },
            )
        shapes[split] = list(array.shape)
        if array.ndim != 2 or array.shape[0] == 0 or not np.isfinite(array).all():
            return dg.AssetCheckResult(
                passed=False,
                description=f"{array_path.name} is empty or contains invalid values.",
                metadata={
                    "feature_count": dg.MetadataValue.int(feature_count),
                    "observed_shapes": dg.MetadataValue.json(shapes),
                    "invalid_file": dg.MetadataValue.path(str(array_path)),
                },
            )
        if array.shape[1] - 1 != feature_count:
            return dg.AssetCheckResult(
                passed=False,
                description=f"{array_path.name} feature count does not match preprocessing.pkl.",
                metadata={
                    "feature_count": dg.MetadataValue.int(feature_count),
                    "observed_shapes": dg.MetadataValue.json(shapes),
                    "invalid_file": dg.MetadataValue.path(str(array_path)),
                },
            )
    return dg.AssetCheckResult(
        passed=True,
        description="All transformed arrays are finite and aligned.",
        metadata={
            "feature_count": dg.MetadataValue.int(feature_count),
            "observed_shapes": dg.MetadataValue.json(shapes),
            "preprocessor_path": dg.MetadataValue.path(str(preprocessor_path)),
        },
    )


@dg.asset(
    key="calories_train",
    deps=[
        dg.AssetDep(
            calories_transform,
            partition_mapping=dg.IdentityPartitionMapping(),
        )
    ],
    partitions_def=PARTITIONS,
    backfill_policy=BACKFILL_POLICY,
    automation_condition=(
        dg.AutomationCondition.on_cron("0 2 * * *")
        & dg.AutomationCondition.all_deps_blocking_checks_passed()
    ),
    freshness_policy=dg.FreshnessPolicy.time_window(
        fail_window=timedelta(days=7),
        warn_window=timedelta(days=5),
    ),
    group_name="tabular_ml",
    description="Run Optuna/HPO training and preserve the existing MLflow tracking.",
)
def calories_train() -> dg.MaterializeResult:
    _run_python("src/pipelines/ml_pipelines/calories_pred/model_train.py")
    report = _json(REPORTS_DIR / "training" / "training_report.json")
    r2 = None
    metric_results = report.get("metric_results", {})
    r2_result = metric_results.get("r2_score", {})
    if isinstance(r2_result, dict):
        r2 = r2_result.get(
            "best_score",
            r2_result.get("validation_r2_score", r2_result.get("r2_score")),
        )
    metadata: dict[str, dg.MetadataValue] = {
        "training_report": dg.MetadataValue.path(
            str(REPORTS_DIR / "training" / "training_report.json")
        ),
        "model_output": dg.MetadataValue.path(str(MODELS_DIR)),
    }
    if metric_results:
        metadata["metric_best_scores"] = dg.MetadataValue.json(
            {
                name: result["best_score"]
                for name, result in metric_results.items()
                if isinstance(result, dict) and result.get("best_score") is not None
            }
        )
        artifact_paths = _training_artifact_paths(metric_results)
        if artifact_paths:
            metadata["model_artifacts"] = dg.MetadataValue.json(artifact_paths)
        r2_artifacts = artifact_paths.get("r2_score", {})
        for artifact_name in ("model_path", "inference_pipeline_path"):
            if artifact_name in r2_artifacts:
                metadata[artifact_name] = dg.MetadataValue.path(r2_artifacts[artifact_name])
    run_id = report.get("run_id")
    if isinstance(run_id, str) and run_id:
        metadata["training_run_id"] = dg.MetadataValue.text(run_id)
    if r2 is not None:
        metadata["r2_score"] = dg.MetadataValue.float(float(r2))
    return dg.MaterializeResult(metadata=metadata)


@dg.asset_check(
    asset=calories_train,
    partitions_def=PARTITIONS,
    blocking=True,
)
def validate_trained_calories_model() -> dg.AssetCheckResult:
    report_path = REPORTS_DIR / "training" / "training_report.json"
    report, report_error = _check_report(report_path)
    if report_error:
        return dg.AssetCheckResult(
            passed=False,
            description=report_error,
            metadata={"training_report": dg.MetadataValue.path(str(report_path))},
        )

    try:
        result = report["metric_results"]["r2_score"]
        if not isinstance(result, dict):
            raise ValueError("R2 training result must be a JSON object.")
        score = result.get(
            "best_score",
            result.get("validation_r2_score", result.get("r2_score")),
        )
        if score is None:
            raise ValueError("R2 score is missing from the training result.")
        r2 = float(score)
        if not math.isfinite(r2):
            raise ValueError("R2 score must be finite.")
        run_id = report.get("run_id")
        if not isinstance(run_id, str) or not run_id:
            raise ValueError("Training report is missing a valid run_id.")
        report_data = report.get("data")
        feature_count = report_data.get("feature_count") if isinstance(report_data, dict) else None
        if (
            isinstance(feature_count, bool)
            or not isinstance(feature_count, int)
            or feature_count <= 0
        ):
            raise ValueError("Training report is missing a valid data.feature_count.")
        from src.pipelines.ml_pipelines.calories_pred.model_register import (
            load_report_model_artifacts,
        )

        model_path, pipeline_path, _, _ = load_report_model_artifacts(
            result,
            expected_feature_count=feature_count,
        )
    except (
        AttributeError,
        FileNotFoundError,
        ImportError,
        KeyError,
        OSError,
        TypeError,
        ValueError,
    ) as exc:
        return dg.AssetCheckResult(
            passed=False,
            description=f"Invalid R2 training result: {exc}",
            metadata={"training_report": dg.MetadataValue.path(str(report_path))},
        )

    passed = r2 >= 0.50
    return dg.AssetCheckResult(
        passed=passed,
        description=(
            f"r2_score={r2:.4f}, minimum=0.50; report-listed model artifacts "
            "loaded and inference smoke test passed."
        ),
        metadata={
            "training_report": dg.MetadataValue.path(str(report_path)),
            "model_path": dg.MetadataValue.path(str(model_path)),
            "inference_pipeline_path": dg.MetadataValue.path(str(pipeline_path)),
            "training_run_id": dg.MetadataValue.text(run_id),
            "r2_score": dg.MetadataValue.float(r2),
            "minimum_r2_score": dg.MetadataValue.float(0.50),
        },
    )


@dg.asset(
    key="calories_package",
    deps=[
        dg.AssetDep(
            calories_train,
            partition_mapping=dg.IdentityPartitionMapping(),
        )
    ],
    partitions_def=PARTITIONS,
    backfill_policy=BACKFILL_POLICY,
    automation_condition=(
        dg.AutomationCondition.on_cron("0 3 * * *")
        & dg.AutomationCondition.all_deps_blocking_checks_passed()
    ),
    group_name="tabular_ml",
    description="Register the trained pipelines and build the BentoML service.",
)
def calories_package() -> dg.MaterializeResult:
    _run_python("src/pipelines/ml_pipelines/calories_pred/model_package.py")
    report_path = REPORTS_DIR / "training" / "training_report.json"
    report = _json(report_path)
    metadata: dict[str, dg.MetadataValue] = {
        "bentoml_home": dg.MetadataValue.path(str(BENTO_HOME)),
        "training_report": dg.MetadataValue.path(str(report_path)),
    }
    run_id = report.get("run_id")
    if isinstance(run_id, str) and run_id:
        metadata["training_run_id"] = dg.MetadataValue.text(run_id)
    artifact_paths = _training_artifact_paths(report.get("metric_results"))
    if artifact_paths:
        metadata["model_artifacts"] = dg.MetadataValue.json(artifact_paths)
    return dg.MaterializeResult(metadata=metadata)


@dg.asset_check(
    asset=calories_package,
    partitions_def=PARTITIONS,
    blocking=True,
)
def validate_packaged_calories_bento() -> dg.AssetCheckResult:
    report_path = REPORTS_DIR / "training" / "training_report.json"
    report, report_error = _check_report(report_path)
    if report_error:
        return dg.AssetCheckResult(
            passed=False,
            description=report_error,
            metadata={"training_report": dg.MetadataValue.path(str(report_path))},
        )

    metric_results = report.get("metric_results")
    if not isinstance(metric_results, dict):
        return dg.AssetCheckResult(
            passed=False,
            description="Training report metric_results must be a JSON object.",
            metadata={"training_report": dg.MetadataValue.path(str(report_path))},
        )
    run_id = report.get("run_id")
    if not isinstance(run_id, str) or not run_id:
        return dg.AssetCheckResult(
            passed=False,
            description="Training report is missing a valid run_id.",
            metadata={"training_report": dg.MetadataValue.path(str(report_path))},
        )
    report_data = report.get("data")
    feature_count = report_data.get("feature_count") if isinstance(report_data, dict) else None
    if isinstance(feature_count, bool) or not isinstance(feature_count, int) or feature_count <= 0:
        return dg.AssetCheckResult(
            passed=False,
            description="Training report is missing a valid data.feature_count.",
            metadata={"training_report": dg.MetadataValue.path(str(report_path))},
        )
    expected_artifacts = _training_artifact_paths(metric_results)
    if set(expected_artifacts) != set(metric_results):
        return dg.AssetCheckResult(
            passed=False,
            description="Training report is missing model artifact paths for one or more metrics.",
            metadata={"training_report": dg.MetadataValue.path(str(report_path))},
        )
    expected_models = {
        f"calories_predictor_{metric_name}": metric_name for metric_name in metric_results
    }
    if not expected_models:
        return dg.AssetCheckResult(
            passed=False,
            description="Training report contains no model metrics to package.",
            metadata={"training_report": dg.MetadataValue.path(str(report_path))},
        )

    previous_bentoml_home = os.environ.get("BENTOML_HOME")
    os.environ["BENTOML_HOME"] = str(BENTO_HOME)
    try:
        import bentoml
        from src.pipelines.ml_pipelines.calories_pred.model_register import (
            validate_inference_pipeline,
        )

        models = bentoml.models.list()
        model_tags = sorted(f"{model.tag.name}:{model.tag.version}" for model in models)
        bento_tags = sorted(
            f"{bento.tag.name}:{bento.tag.version}" for bento in bentoml.bentos.list()
        )
        registered_models: dict[str, dict[str, str]] = {}
        package_validation_errors: dict[str, str] = {}
        missing_models = []
        for model_name, metric_name in expected_models.items():
            expected_paths = expected_artifacts[metric_name]
            model = next(
                (
                    stored_model
                    for stored_model in models
                    if stored_model.tag.name == model_name
                    and (stored_model.info.metadata or {}).get("training_run_id") == run_id
                    and (stored_model.info.metadata or {}).get("metric") == metric_name
                    and (stored_model.info.metadata or {}).get("model_path")
                    == expected_paths.get("model_path")
                    and (stored_model.info.metadata or {}).get("inference_pipeline_path")
                    == expected_paths.get("inference_pipeline_path")
                ),
                None,
            )
            if model is None:
                missing_models.append(model_name)
                continue
            try:
                packaged_pipeline = bentoml.sklearn.load_model(model.tag)
                validate_inference_pipeline(
                    packaged_pipeline,
                    expected_feature_count=feature_count,
                )
            except (
                AttributeError,
                ImportError,
                IndexError,
                KeyError,
                OSError,
                TypeError,
                ValueError,
            ) as exc:
                missing_models.append(model_name)
                package_validation_errors[metric_name] = str(exc)
            else:
                registered_models[metric_name] = {
                    "tag": f"{model.tag.name}:{model.tag.version}",
                    "training_run_id": run_id,
                    "model_path": expected_paths["model_path"],
                    "inference_pipeline_path": expected_paths["inference_pipeline_path"],
                }
        matching_bentos = [
            tag for tag in bento_tags if tag.split(":", 1)[0] == "calories-prediction"
        ]
    finally:
        if previous_bentoml_home is None:
            os.environ.pop("BENTOML_HOME", None)
        else:
            os.environ["BENTOML_HOME"] = previous_bentoml_home

    missing_models.sort()
    passed = not missing_models and bool(matching_bentos)
    return dg.AssetCheckResult(
        passed=passed,
        description=(
            "Current-run BentoML models load and pass inference smoke tests; "
            "the service bundle is present."
            if passed
            else "BentoML model registrations, model loads, inference checks, "
            "or calories-prediction bundle are missing."
        ),
        metadata={
            "bentoml_home": dg.MetadataValue.path(str(BENTO_HOME)),
            "training_run_id": dg.MetadataValue.text(run_id),
            "expected_model_names": dg.MetadataValue.json(sorted(expected_models)),
            "missing_model_names": dg.MetadataValue.json(missing_models),
            "package_validation_errors": dg.MetadataValue.json(package_validation_errors),
            "registered_models": dg.MetadataValue.json(registered_models),
            "expected_model_artifacts": dg.MetadataValue.json(expected_artifacts),
            "model_tags": dg.MetadataValue.json(model_tags),
            "bento_tags": dg.MetadataValue.json(matching_bentos),
        },
    )


calories_ingest_and_drift_job = dg.define_asset_job(
    name="calories_ingest_and_drift_job",
    selection=dg.AssetSelection.keys("calories_ingest", "eval_drift"),
)
calories_ingest_and_drift_schedule = dg.build_schedule_from_partitioned_job(
    job=calories_ingest_and_drift_job,
    name="calories_ingest_and_drift_schedule",
    hour_of_day=1,
    minute_of_hour=0,
    default_status=dg.DefaultScheduleStatus.RUNNING,
)

calories_automation_sensor = dg.AutomationConditionSensorDefinition(
    name="nutrition_ai_automation_sensor",
    target=dg.AssetSelection.keys(
        "calories_validate",
        "calories_transform",
        "calories_train",
        "calories_package",
    ),
    default_status=dg.DefaultSensorStatus.RUNNING,
)


@dg.run_status_sensor(
    name="nutrition_ai_run_failure_email",
    run_status=dg.DagsterRunStatus.FAILURE,
    default_status=dg.DefaultSensorStatus.RUNNING,
)
def nutrition_ai_run_failure_email(
    context: dg.RunStatusSensorContext,
) -> dg.SkipReason | None:
    recipient = os.getenv("NUTRITION_ALERT_EMAIL")
    smtp_host = os.getenv("SMTP_HOST")
    smtp_port = int(os.getenv("SMTP_PORT", "587"))
    smtp_user = os.getenv("SMTP_USER")
    smtp_password = os.getenv("SMTP_PASSWORD")
    if not recipient or not smtp_host or not smtp_user or not smtp_password:
        context.log.warning(
            "Run failure alert skipped: configure NUTRITION_ALERT_EMAIL, "
            "SMTP_HOST, SMTP_USER, and SMTP_PASSWORD."
        )
        return dg.SkipReason("Email notification is not configured.")

    message = (
        f"Subject: NutritionAI Dagster run failed\n\n"
        f"Run ID: {context.dagster_run.run_id}\n"
        f"Job: {context.dagster_run.job_name}\n"
        f"Status: {context.dagster_run.status.value}\n"
    )
    with smtplib.SMTP(smtp_host, smtp_port, timeout=15) as server:
        server.starttls()
        server.login(smtp_user, smtp_password)
        server.sendmail(smtp_user, [recipient], message)
    context.log.info("Run failure alert sent to %s", recipient)
    return None
