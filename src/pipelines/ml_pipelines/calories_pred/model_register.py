"""Register DVC-tracked inference pipelines in the BentoML model store."""

import argparse
import json
import joblib
import numpy as np
import re
from pathlib import Path
from typing import Any, Dict

from sklearn.pipeline import Pipeline

PROJECT_ROOT = Path(__file__).resolve().parents[4]
DEFAULT_REPORT_PATH = (
    PROJECT_ROOT / "Artifacts" / "reports" / "ml_calories" / "training" / "training_report.json"
)


def resolve_report_artifact_path(path_value: str | Path) -> Path:
    """Resolve report artifact paths relative to the repository root."""
    path = Path(path_value).expanduser()
    if not path.is_absolute():
        path = PROJECT_ROOT / path
    return path.resolve()


def load_inference_pipeline(
    path_value: str | Path,
    expected_feature_count: int | None = None,
) -> tuple[Path, Pipeline]:
    """Load and smoke-test the fitted inference pipeline recorded in a report."""
    pipeline_path = resolve_report_artifact_path(path_value)
    if not pipeline_path.is_file():
        raise FileNotFoundError(f"Inference pipeline was not found: {pipeline_path}")

    try:
        pipeline = joblib.load(pipeline_path)
    except (
        OSError,
        EOFError,
        ValueError,
        TypeError,
        ImportError,
        AttributeError,
        KeyError,
    ) as exc:
        raise ValueError(f"Unable to load inference pipeline {pipeline_path}: {exc}") from exc

    return pipeline_path, validate_inference_pipeline(
        pipeline,
        expected_feature_count=expected_feature_count,
    )


def validate_inference_pipeline(
    pipeline: Any,
    expected_feature_count: int | None = None,
) -> Pipeline:
    """Validate a fitted inference pipeline's schema and one-row prediction."""
    if not isinstance(pipeline, Pipeline):
        raise TypeError(f"Expected a scikit-learn Pipeline, got {type(pipeline).__name__}.")

    preprocessor = pipeline.named_steps.get("preprocessor")
    estimator = pipeline.named_steps.get("model")
    if preprocessor is None or estimator is None:
        raise ValueError("Inference pipeline must contain 'preprocessor' and 'model' steps.")
    input_features = getattr(preprocessor, "feature_names_in_", None)
    if input_features is None or len(input_features) == 0:
        raise ValueError("Inference pipeline does not expose its fitted input schema.")
    input_schema = tuple(str(name) for name in input_features)
    if any(not name for name in input_schema) or len(set(input_schema)) != len(input_schema):
        raise ValueError("Inference pipeline input schema has empty or duplicate names.")

    try:
        output_feature_count = len(preprocessor.get_feature_names_out())
    except (AttributeError, TypeError, ValueError) as exc:
        raise ValueError(f"Unable to resolve inference pipeline feature schema: {exc}") from exc

    if expected_feature_count is not None:
        if (
            isinstance(expected_feature_count, bool)
            or not isinstance(expected_feature_count, int)
            or expected_feature_count <= 0
        ):
            raise ValueError("Training report feature_count must be a positive integer.")
        if output_feature_count != expected_feature_count:
            raise ValueError(
                "Inference pipeline feature count does not match the training report: "
                f"{output_feature_count} != {expected_feature_count}."
            )

    model_feature_count = getattr(estimator, "n_features_in_", None)
    if model_feature_count is None or int(model_feature_count) != output_feature_count:
        raise ValueError(
            "Inference estimator feature count does not match its fitted preprocessor."
        )

    from src.pipelines.ml_pipelines.calories_pred.model_train import (
        _build_raw_input_example,
    )

    input_example = _build_raw_input_example(preprocessor)
    if tuple(str(name) for name in input_example.columns) != input_schema:
        raise ValueError("Inference input example does not match the fitted input schema.")
    try:
        prediction = np.asarray(pipeline.predict(input_example))
    except (AttributeError, IndexError, TypeError, ValueError) as exc:
        raise ValueError(f"Inference pipeline smoke test failed: {exc}") from exc
    if prediction.size != 1 or not np.isfinite(prediction).all():
        raise ValueError("Inference pipeline smoke test returned an invalid prediction.")

    return pipeline


def load_report_model_artifacts(
    metric_result: Dict[str, Any],
    expected_feature_count: int,
) -> tuple[Path, Path, Any, Pipeline]:
    """Load both report-listed model artifacts and validate their feature contract."""
    if not isinstance(metric_result, dict):
        raise ValueError("Training report metric result must be a JSON object.")

    model_path_value = metric_result.get("model_path")
    pipeline_path_value = metric_result.get("inference_pipeline_path")
    if not isinstance(model_path_value, str) or not model_path_value.strip():
        raise ValueError("Training report is missing the model_path.")
    if not isinstance(pipeline_path_value, str) or not pipeline_path_value.strip():
        raise ValueError(
            "Training report is missing the inference pipeline path " "(inference_pipeline_path)."
        )

    model_path = resolve_report_artifact_path(model_path_value)
    if not model_path.is_file():
        raise FileNotFoundError(f"Model artifact was not found: {model_path}")
    from utils.ml_utils.model.model_factory import BaseModelWrapper

    try:
        model = BaseModelWrapper.load(model_path)
    except (
        OSError,
        EOFError,
        ValueError,
        TypeError,
        ImportError,
        AttributeError,
        KeyError,
    ) as exc:
        raise ValueError(f"Unable to load model artifact {model_path}: {exc}") from exc

    model_feature_count = getattr(model.estimator, "n_features_in_", None)
    if (
        isinstance(expected_feature_count, bool)
        or not isinstance(expected_feature_count, int)
        or expected_feature_count <= 0
        or model_feature_count is None
        or int(model_feature_count) != expected_feature_count
    ):
        raise ValueError("Loaded model feature count does not match the training report.")

    pipeline_path, pipeline = load_inference_pipeline(
        pipeline_path_value,
        expected_feature_count=expected_feature_count,
    )
    return model_path, pipeline_path, model, pipeline


def register_models_from_report(
    report_path: str | Path = DEFAULT_REPORT_PATH,
    model_name_prefix: str = "calories_predictor",
) -> Dict[str, Any]:
    """Register each saved preprocessing-and-model pipeline with BentoML."""
    report_file = Path(report_path)
    if not report_file.is_file():
        raise FileNotFoundError(f"Training report was not found: {report_file}")

    report = json.loads(report_file.read_text(encoding="utf-8"))
    run_id = report.get("run_id")
    metric_results = report.get("metric_results")
    if not isinstance(run_id, str) or not run_id:
        raise ValueError("Training report is missing a valid MLflow run_id.")
    if not isinstance(metric_results, dict) or not metric_results:
        raise ValueError("Training report does not contain any metric models.")
    report_data = report.get("data")
    feature_count = report_data.get("feature_count") if isinstance(report_data, dict) else None
    if isinstance(feature_count, bool) or not isinstance(feature_count, int) or feature_count <= 0:
        raise ValueError("Training report is missing a valid data.feature_count.")
    if not re.fullmatch(r"[a-z0-9_]+", model_name_prefix):
        raise ValueError(
            "model_name_prefix must contain lowercase letters, digits, or underscores."
        )

    import bentoml

    registered_models: Dict[str, Any] = {}
    for metric_name, result in metric_results.items():
        model_path, pipeline_path, _, pipeline = load_report_model_artifacts(
            result,
            expected_feature_count=feature_count,
        )

        model_name = f"{model_name_prefix}_{metric_name}"
        if not re.fullmatch(r"[a-z0-9_]+", model_name):
            raise ValueError(f"Invalid BentoML model name: {model_name!r}")

        registered_models[metric_name] = bentoml.sklearn.save_model(
            name=model_name,
            model=pipeline,
            metadata={
                "training_run_id": run_id,
                "metric": metric_name,
                "model_path": str(model_path),
                "inference_pipeline_path": str(pipeline_path),
            },
        )

    return registered_models


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", type=Path, default=DEFAULT_REPORT_PATH)
    parser.add_argument("--model-name-prefix", default="calories_predictor")
    args = parser.parse_args()

    registered_models = register_models_from_report(
        report_path=args.report,
        model_name_prefix=args.model_name_prefix,
    )
    for metric_name, model in registered_models.items():
        print(f"Registered {metric_name}: {model}")


if __name__ == "__main__":
    main()
