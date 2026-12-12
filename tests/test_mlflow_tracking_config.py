import os
import unittest
from unittest.mock import patch

from src.nutrition_core.logging.mlflow_tracker import (
    DEFAULT_DAGSHUB_TRACKING_URI,
    MLOpsTracker,
)
from src.pipelines.ml_pipelines.calories_pred import model_train


class MlflowTrackingConfigTests(unittest.TestCase):
    def test_training_entrypoint_initializes_dagshub_before_training(self):
        cfg = object()
        with (
            patch("src.pipelines.ml_pipelines.calories_pred.model_train.load_dotenv"),
            patch(
                "src.pipelines.ml_pipelines.calories_pred.model_train.dagshub.init"
            ) as dagshub_init,
            patch(
                "src.pipelines.ml_pipelines.calories_pred.model_train.run_training"
            ) as run_training,
        ):
            model_train.main.__wrapped__(cfg)

        dagshub_init.assert_called_once_with(
            repo_name="NutritionAI_V1",
            repo_owner="KingCarl2000",
            mlflow=True,
            patch_mlflow=True,
        )
        run_training.assert_called_once_with(cfg)

    def test_tracker_defaults_to_dagshub_tracking_uri(self):
        with (
            patch.dict(os.environ, {}, clear=True),
            patch("src.nutrition_core.logging.mlflow_tracker.mlflow.set_tracking_uri") as set_uri,
            patch("src.nutrition_core.logging.mlflow_tracker.mlflow.set_experiment"),
            patch("src.nutrition_core.logging.mlflow_tracker.mlflow.enable_system_metrics_logging"),
        ):
            MLOpsTracker("calories_pred")

        set_uri.assert_called_once_with(DEFAULT_DAGSHUB_TRACKING_URI)

    def test_tracker_maps_dagshub_credentials_to_mlflow_environment(self):
        with (
            patch.dict(
                os.environ,
                {
                    "DAGSHUB_USER": "test-user",
                    "DAGSHUB_USER_TOKEN": "test-token",
                },
                clear=True,
            ),
            patch("src.nutrition_core.logging.mlflow_tracker.mlflow.set_tracking_uri"),
            patch("src.nutrition_core.logging.mlflow_tracker.mlflow.set_experiment"),
            patch("src.nutrition_core.logging.mlflow_tracker.mlflow.enable_system_metrics_logging"),
            patch("src.nutrition_core.logging.mlflow_tracker.load_dotenv"),
        ):
            MLOpsTracker("calories_pred")

            self.assertEqual(os.environ["MLFLOW_TRACKING_USERNAME"], "test-user")
            self.assertEqual(os.environ["MLFLOW_TRACKING_PASSWORD"], "test-token")


if __name__ == "__main__":
    unittest.main()
