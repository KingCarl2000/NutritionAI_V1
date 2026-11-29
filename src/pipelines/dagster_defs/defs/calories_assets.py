import json
import os
import pickle
import smtplib
import subprocess
import sys
from datetime import timedelta
from pathlib import Path
from typing import Any

import dagster as dg
import numpy as np
import yaml


PROJECT_ROOT = Path(__file__).resolve().parents[4]
RAW_DIR = PROJECT_ROOT / "Artifacts" / "data" / "ml_calories" / "raw"
VALIDATED_DIR = PROJECT_ROOT / "Artifacts" / "data" / "ml_calories" / "validated"
TRANSFORMED_DIR = PROJECT_ROOT / "Artifacts" / "data" / "ml_calories" / "transformed"
MODELS_DIR = PROJECT_ROOT / "Artifacts" / "data" / "ml_calories" / "models"
REPORTS_DIR = PROJECT_ROOT / "Artifacts" / "reports" / "ml_calories"

PARTITIONS = dg.DailyPartitionsDefinition(start_date="2024-01-01")
BACKFILL_POLICY = dg.BackfillPolicy.multi_run(max_partitions_per_run=7)


def _run_python(script: str, *args: str) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    env["PYTHONPATH"] = str(PROJECT_ROOT)
    return subprocess.run(
        [sys.executable, str(PROJECT_ROOT / script), *args],
        cwd=PROJECT_ROOT,
        env=env,
        text=True,
        capture_output=True,
        check=True,
    )


def _json(path: Path) -> dict[str, Any]:
    if not path.is_file():
        raise FileNotFoundError(f"Required report was not found: {path}")
    return json.loads(path.read_text(encoding="utf-8"))


@dg.asset(
    key="calories_external_source",
    group_name="tabular_ml",
    description="PostgreSQL calories source exposed as an external source asset.",
)
def calories_external_source(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    config_path = PROJECT_ROOT / "config" / "datasets" / "calories.yaml"
    if not config_path.is_file():
        raise FileNotFoundError(config_path)
    context.log.info("PostgreSQL calories source is configured.")
    partition_label = context.partition_key if context.has_partition_key else "unpartitioned"
    return dg.MaterializeResult(
        metadata={
            "source_config": dg.MetadataValue.path(str(config_path)),
            "partition": dg.MetadataValue.text(partition_label),
        }
    )


@dg.asset(
    key="calories_ingest",
    deps=[calories_external_source],
    partitions_def=PARTITIONS,
    backfill_policy=BACKFILL_POLICY,
    group_name="tabular_ml",
    freshness_policy=dg.FreshnessPolicy.time_window(
        fail_window=timedelta(hours=24),
        warn_window=timedelta(hours=12),
    ),
    description="Extract and split calories data from PostgreSQL.",
)
def calories_ingest(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    config_path = PROJECT_ROOT / "config" / "pipelines" / "ml_calories" / "data_ingestion.yaml"
    with config_path.open("r", encoding="utf-8") as file:
        config = yaml.safe_load(file)

    from src.pipelines.ml_pipelines.calories_pred.data_ingest import CaloriesDataIngestion

    pipeline = CaloriesDataIngestion(config)
    pipeline.run(report_output_dir=str(REPORTS_DIR / "ingestion"))

    report = _json(REPORTS_DIR / "ingestion" / "ingestion_report.json")
    metrics = report.get("metrics", {})
    return dg.MaterializeResult(
        metadata={
            "partition": dg.MetadataValue.text(context.partition_key),
            "total_rows": dg.MetadataValue.int(int(metrics.get("total_rows", 0))),
            "train_rows": dg.MetadataValue.int(int(metrics.get("train_rows", 0))),
            "validation_rows": dg.MetadataValue.int(int(metrics.get("validation_rows", 0))),
            "test_rows": dg.MetadataValue.int(int(metrics.get("test_rows", 0))),
            "raw_path": dg.MetadataValue.path(str(RAW_DIR)),
        }
    )


@dg.asset(
    key="eval_drift",
    deps=[calories_ingest],
    group_name="tabular_ml",
    description="Run Evidently drift evaluation for the ingested training split.",
)
def eval_drift(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    _run_python("src/pipelines/ml_pipelines/calories_pred/data_val.py")
    report_path = REPORTS_DIR / "evidently" / "drift_report.json"
    report = _json(report_path)

    drift_share = None
    for metric in report.get("metrics", []):
        if metric.get("metric") == "DriftedColumnsCount":
            result = metric.get("result") or metric.get("value") or {}
            drift_share = result.get("share", result.get("drift_share"))
            break
    metadata: dict[str, dg.MetadataValue] = {
        "drift_report": dg.MetadataValue.path(str(report_path)),
    }
    if drift_share is not None:
        metadata["dataset_drift_share"] = dg.MetadataValue.float(float(drift_share))
    return dg.MaterializeResult(metadata=metadata)


@dg.asset(
    key="calories_validate",
    deps=[eval_drift],
    automation_condition=(
        dg.AutomationCondition.eager()
        & dg.AutomationCondition.all_deps_blocking_checks_passed()
    ),
    group_name="tabular_ml",
    description="Pandera validation and Evidently drift gate.",
)
def calories_validate(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    validation_report = _json(REPORTS_DIR / "validation" / "validation_report.json")
    drift_report = _json(REPORTS_DIR / "evidently" / "drift_report.json")

    error_counts = {
        split: int(validation_report.get(split, {}).get("error_count", 0))
        for split in ("train", "val", "test")
    }
    drift_share = 0.0
    for metric in drift_report.get("metrics", []):
        if metric.get("metric") == "DriftedColumnsCount":
            result = metric.get("result") or metric.get("value") or {}
            drift_share = float(result.get("share", result.get("drift_share", 0.0)))
            break
    return dg.MaterializeResult(
        metadata={
            "validation_status": dg.MetadataValue.text(str(validation_report.get("status"))),
            "train_error_count": dg.MetadataValue.int(error_counts["train"]),
            "val_error_count": dg.MetadataValue.int(error_counts["val"]),
            "test_error_count": dg.MetadataValue.int(error_counts["test"]),
            "dataset_drift_share": dg.MetadataValue.float(drift_share),
            "validated_path": dg.MetadataValue.path(str(VALIDATED_DIR)),
        }
    )


@dg.asset_check(
    asset=calories_validate,
    blocking=True,
)
def validate_calories_data() -> dg.AssetCheckResult:
    validation_report = _json(REPORTS_DIR / "validation" / "validation_report.json")
    drift_report = _json(REPORTS_DIR / "evidently" / "drift_report.json")
    if validation_report.get("status") != "PASSED":
        return dg.AssetCheckResult(passed=False, description="Validation report is not PASSED.")

    total_error_rate = 0.0
    total_records = 0
    errors = 0
    for split in ("train", "val", "test"):
        split_report = validation_report.get(split, {})
        if split_report.get("status") != "PASSED":
            return dg.AssetCheckResult(
                passed=False,
                description=f"{split} split failed Pandera validation.",
            )
        errors += int(split_report.get("error_count", 0))
        total_records += int(split_report.get("total_records", 0))
    if total_records:
        total_error_rate = errors / total_records

    drift_share = None
    drift_threshold = 0.5
    evidently_path = PROJECT_ROOT / "config" / "pipelines" / "ml_calories" / "evidently_profile.yaml"
    if evidently_path.is_file():
        drift_config = yaml.safe_load(evidently_path.read_text(encoding="utf-8")) or {}
        options = drift_config.get("data_drift", drift_config.get("drift_options", {}))
        drift_threshold = float(
            options.get("dataset_drift_share", options.get("drift_share", 0.5))
        )
    for metric in drift_report.get("metrics", []):
        if metric.get("metric") == "DriftedColumnsCount":
            result = metric.get("result") or metric.get("value") or {}
            drift_share = float(result.get("share", result.get("drift_share", 0.0)))
            break
    passed = total_error_rate < 0.05 and (
        drift_share is not None and drift_share < drift_threshold
    )
    return dg.AssetCheckResult(
        passed=passed,
        description=(
            f"error_rate={total_error_rate:.4f}, "
            f"dataset_drift_share={drift_share}, threshold={drift_threshold}"
        ),
    )


@dg.asset(
    key="calories_transform",
    deps=[calories_validate],
    automation_condition=(
        dg.AutomationCondition.eager()
        & dg.AutomationCondition.all_deps_blocking_checks_passed()
    ),
    group_name="tabular_ml",
    description="Transform validated calories splits and save the fitted preprocessor.",
)
def calories_transform(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    _run_python("src/pipelines/ml_pipelines/calories_pred/data_trans.py")
    report = _json(REPORTS_DIR / "transformation" / "transformation_report.json")
    return dg.MaterializeResult(
        metadata={
            "transformation_status": dg.MetadataValue.text(str(report.get("status", "SUCCESS"))),
            "train_shape": dg.MetadataValue.json(report.get("artifacts", {})),
            "transformed_path": dg.MetadataValue.path(str(TRANSFORMED_DIR)),
            "preprocessor": dg.MetadataValue.path(
                str(TRANSFORMED_DIR / "preprocessing.pkl")
            ),
        }
    )


@dg.asset_check(
    asset=calories_transform,
    blocking=True,
)
def validate_transformed_calories() -> dg.AssetCheckResult:
    preprocessor_path = TRANSFORMED_DIR / "preprocessing.pkl"
    if not preprocessor_path.is_file():
        return dg.AssetCheckResult(passed=False, description="preprocessing.pkl is missing.")
    with preprocessor_path.open("rb") as file:
        preprocessor = pickle.load(file)
    feature_count = int(
        getattr(preprocessor, "n_features_in_", len(preprocessor.feature_names_in_))
    )
    for split in ("train", "val", "test"):
        array_path = TRANSFORMED_DIR / f"{split}.npy"
        if not array_path.is_file():
            return dg.AssetCheckResult(passed=False, description=f"{array_path.name} is missing.")
        array = np.load(array_path, allow_pickle=False)
        if array.ndim != 2 or array.shape[0] == 0 or not np.isfinite(array).all():
            return dg.AssetCheckResult(
                passed=False,
                description=f"{array_path.name} is empty or contains invalid values.",
            )
        if array.shape[1] - 1 != feature_count:
            return dg.AssetCheckResult(
                passed=False,
                description=f"{array_path.name} feature count does not match preprocessing.pkl.",
            )
    return dg.AssetCheckResult(passed=True, description="All transformed arrays are finite and aligned.")


@dg.asset(
    key="calories_train",
    deps=[calories_transform],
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
def calories_train(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    _run_python("src/pipelines/ml_pipelines/calories_pred/model_train.py")
    report = _json(REPORTS_DIR / "training" / "training_report.json")
    r2 = None
    metric_results = report.get("metric_results", {})
    r2_result = metric_results.get("r2_score", {})
    if isinstance(r2_result, dict):
        r2 = r2_result.get("validation_r2_score") or r2_result.get("r2_score")
    metadata: dict[str, dg.MetadataValue] = {
        "training_report": dg.MetadataValue.path(
            str(REPORTS_DIR / "training" / "training_report.json")
        ),
        "model_output": dg.MetadataValue.path(str(MODELS_DIR)),
    }
    if r2 is not None:
        metadata["r2_score"] = dg.MetadataValue.float(float(r2))
    return dg.MaterializeResult(metadata=metadata)


@dg.asset_check(
    asset=calories_train,
    blocking=True,
)
def validate_trained_calories_model() -> dg.AssetCheckResult:
    report_path = REPORTS_DIR / "training" / "training_report.json"
    report = _json(report_path)
    model_candidates = [
        MODELS_DIR / "best_model_r2_score.pkl",
        MODELS_DIR / "best_model_r2_score_pipeline.pkl",
    ]
    model_path = next((path for path in model_candidates if path.is_file()), None)
    if model_path is None:
        return dg.AssetCheckResult(passed=False, description="Best R2 model artifact is missing.")

    try:
        result = report["metric_results"]["r2_score"]
        r2 = float(result.get("validation_r2_score", result.get("r2_score")))
    except (KeyError, TypeError, ValueError) as exc:
        return dg.AssetCheckResult(passed=False, description=f"Invalid R2 training result: {exc}")
    passed = r2 >= 0.50
    return dg.AssetCheckResult(
        passed=passed,
        description=f"r2_score={r2:.4f}, minimum=0.50",
        metadata={"model_path": dg.MetadataValue.path(str(model_path))},
    )


@dg.asset(
    key="calories_package",
    deps=[calories_train],
    automation_condition=(
        dg.AutomationCondition.on_cron("0 3 * * *")
        & dg.AutomationCondition.all_deps_blocking_checks_passed()
    ),
    group_name="tabular_ml",
    description="Register the trained pipelines and build the BentoML service.",
)
def calories_package(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    _run_python("src/pipelines/ml_pipelines/calories_pred/model_package.py")
    bento_dir = PROJECT_ROOT / "Artifacts" / "data" / "ml_calories" / "bentoml"
    return dg.MaterializeResult(
        metadata={
            "bentoml_home": dg.MetadataValue.path(str(bento_dir)),
            "training_report": dg.MetadataValue.path(
                str(REPORTS_DIR / "training" / "training_report.json")
            ),
        }
    )


@dg.run_status_sensor(
    name="nutrition_ai_run_failure_email",
    run_status=dg.DagsterRunStatus.FAILURE,
)
def nutrition_ai_run_failure_email(context: dg.RunStatusSensorContext) -> dg.SkipReason:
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
    return dg.SkipReason("Run failure alert sent.")