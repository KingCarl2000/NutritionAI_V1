import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import Mock, patch

import joblib
import pandas as pd
from sklearn.compose import ColumnTransformer
from sklearn.linear_model import Ridge
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

from src.pipelines.ml_pipelines.calories_pred.model_register import (
    PROJECT_ROOT,
    load_inference_pipeline,
    register_models_from_report,
    resolve_report_artifact_path,
    validate_inference_pipeline,
)
from utils.ml_utils.model.model_factory import BaseModelWrapper


def _write_model_artifacts(root: Path, name: str) -> tuple[Path, Path]:
    raw_features = pd.DataFrame({"age": [18.0, 30.0, 45.0, 62.0]})
    targets = [1800.0, 2100.0, 2400.0, 2600.0]
    preprocessor = ColumnTransformer(
        [("numeric", StandardScaler(), ["age"])],
        remainder="drop",
    )
    transformed_features = preprocessor.fit_transform(raw_features)
    estimator = Ridge().fit(transformed_features, targets)

    model_path = root / f"{name}_model.pkl"
    BaseModelWrapper(estimator, name).save(model_path)
    pipeline_path = root / f"{name}_pipeline.pkl"
    joblib.dump(
        Pipeline(
            [
                ("preprocessor", preprocessor),
                ("model", estimator),
            ]
        ),
        pipeline_path,
    )
    return model_path, pipeline_path


class ModelRegisterTests(unittest.TestCase):
    def test_registers_report_listed_pipelines_with_run_lineage(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            report_path = root / "training_report.json"
            mse_model, mse_pipeline = _write_model_artifacts(root, "mse")
            r2_model, r2_pipeline = _write_model_artifacts(root, "r2")
            report_path.write_text(
                json.dumps(
                    {
                        "run_id": "run-123",
                        "data": {"feature_count": 1},
                        "metric_results": {
                            "mean_squared_error": {
                                "model_path": str(mse_model),
                                "inference_pipeline_path": str(mse_pipeline),
                            },
                            "r2_score": {
                                "model_path": str(r2_model),
                                "inference_pipeline_path": str(r2_pipeline),
                            },
                        },
                    }
                ),
                encoding="utf-8",
            )
            save_model = Mock(side_effect=["bento-mse", "bento-r2"])
            bentoml = ModuleType("bentoml")
            bentoml.sklearn = SimpleNamespace(save_model=save_model)

            with patch.dict(sys.modules, {"bentoml": bentoml}):
                result = register_models_from_report(report_path)

            self.assertEqual(
                result,
                {
                    "mean_squared_error": "bento-mse",
                    "r2_score": "bento-r2",
                },
            )
            self.assertEqual(
                [call.kwargs["name"] for call in save_model.call_args_list],
                [
                    "calories_predictor_mean_squared_error",
                    "calories_predictor_r2_score",
                ],
            )
            metadata = save_model.call_args_list[0].kwargs["metadata"]
            self.assertEqual(metadata["training_run_id"], "run-123")
            self.assertEqual(metadata["metric"], "mean_squared_error")
            self.assertEqual(metadata["model_path"], str(mse_model.resolve()))
            self.assertEqual(
                metadata["inference_pipeline_path"],
                str(mse_pipeline.resolve()),
            )

    def test_requires_report_paths_for_each_metric(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            report_path = Path(temp_dir) / "training_report.json"
            report_path.write_text(
                json.dumps(
                    {
                        "run_id": "run-123",
                        "data": {"feature_count": 1},
                        "metric_results": {"r2_score": {"model_path": "reported_model.pkl"}},
                    }
                ),
                encoding="utf-8",
            )
            bentoml = ModuleType("bentoml")
            bentoml.sklearn = SimpleNamespace(save_model=Mock())

            with (
                patch.dict(sys.modules, {"bentoml": bentoml}),
                self.assertRaisesRegex(ValueError, "inference pipeline path"),
            ):
                register_models_from_report(report_path)

    def test_rejects_pipeline_feature_count_mismatch(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            _, pipeline_path = _write_model_artifacts(Path(temp_dir), "r2")

            with self.assertRaisesRegex(ValueError, "feature count"):
                load_inference_pipeline(pipeline_path, expected_feature_count=2)

    def test_rejects_unloadable_inference_artifact(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            pipeline_path = Path(temp_dir) / "corrupt_pipeline.pkl"
            pipeline_path.write_bytes(b"not a serialized model")

            with self.assertRaisesRegex(ValueError, "Unable to load inference pipeline"):
                load_inference_pipeline(pipeline_path)

    def test_bentoml_model_load_passes_inference_validation(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            with patch.dict(os.environ, {"BENTOML_HOME": temp_dir}):
                import bentoml

                _, pipeline_path = _write_model_artifacts(Path(temp_dir), "r2")
                pipeline = joblib.load(pipeline_path)
                saved_model = bentoml.sklearn.save_model(
                    name="calories_test_pipeline",
                    model=pipeline,
                )
                loaded_model = bentoml.sklearn.load_model(saved_model.tag)

                validate_inference_pipeline(
                    loaded_model,
                    expected_feature_count=1,
                )

    def test_resolves_relative_report_paths_from_project_root(self):
        relative_path = Path("Artifacts") / "models" / "calories.pkl"

        self.assertEqual(
            resolve_report_artifact_path(relative_path),
            (PROJECT_ROOT / relative_path).resolve(),
        )


if __name__ == "__main__":
    unittest.main()
