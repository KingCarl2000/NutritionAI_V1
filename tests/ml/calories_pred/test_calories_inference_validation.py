import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock

import pandas as pd

from src.nutrition_core.exception.val_exception import DataValidationError
from src.pipelines.ml_pipelines.calories_pred.data_val import (
    validate_inference_dataset,
)
from config.pipelines.ml_calories.calories_schema import (
    MlCaloriesInputSchema,
    MlCaloriesTrainingSchema,
)


class CaloriesInferenceValidationTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)
        self.temp_path = Path(self.temp_dir.name)
        self.input_dir = self.temp_path / "input"
        self.input_dir.mkdir()
        self.report_path = self.temp_path / "reports" / "validation_report.json"
        self.report_path.parent.mkdir()
        self.report_path.write_text(json.dumps({"status": "PASSED"}), encoding="utf-8")
        self.tracker = Mock()

    def write_current_data(self, height=170.0):
        pd.DataFrame(
            {
                "User_ID": [1],
                "Gender": ["female"],
                "Age": [30],
                "Height": [height],
                "Weight": [65.0],
                "Duration": [30.0],
                "Heart_Rate": [100.0],
                "Body_Temp": [37.0],
                "Calories": [250.0],
            }
        ).to_csv(self.input_dir / "current_data.csv", index=False)

    def test_validates_current_data_using_inference_schema(self):
        self.write_current_data()

        report = validate_inference_dataset(
            input_dir=self.input_dir,
            training_schema_class=MlCaloriesTrainingSchema,
            inference_schema_class=MlCaloriesInputSchema,
            tracker=self.tracker,
            report_path=self.report_path,
        )

        self.assertEqual(report["status"], "PASSED")
        self.assertEqual(report["error_count"], 0)
        saved_report = json.loads(self.report_path.read_text(encoding="utf-8"))
        self.assertEqual(saved_report["inference"]["status"], "PASSED")
        self.tracker.log_artifact_file.assert_called_once_with(str(self.report_path))

    def test_failed_inference_validation_is_recorded_before_raising(self):
        self.write_current_data(height=300.0)

        with self.assertRaises(DataValidationError):
            validate_inference_dataset(
                input_dir=self.input_dir,
                training_schema_class=MlCaloriesTrainingSchema,
                inference_schema_class=MlCaloriesInputSchema,
                tracker=self.tracker,
                report_path=self.report_path,
            )

        saved_report = json.loads(self.report_path.read_text(encoding="utf-8"))
        self.assertEqual(saved_report["inference"]["status"], "FAILED")
        self.assertGreater(saved_report["inference"]["error_count"], 0)
        self.assertEqual(saved_report["status"], "FAILED")


if __name__ == "__main__":
    unittest.main()
