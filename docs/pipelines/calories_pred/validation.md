# Calories Prediction — Validation & Drift

Tài liệu mô tả cấu hình và mã nguồn thực tế của stage `calories_validate`, theo khung YAML/Python trong `docs/prompt_md.md`. Mục tiêu là theo dõi hợp đồng dữ liệu, cách stage tạo đầu ra, và các điểm cần rà soát trước khi mở rộng pipeline.

## Tổng quan pipeline

```text
Artifacts/data/ml_calories/raw/
  ├── train.csv ─┐
  ├── val.csv   ─┼─> Pandera: MlCaloriesTrainingSchema
  ├── test.csv  ─┘
  └── current_data.csv ─> Pandera: MlCaloriesInputSchema (bỏ cột target)

Validated train + reference train
  -> Evidently drift report
  -> nếu không có drift: Artifacts/data/ml_calories/validated/{train,val,test}.csv
```

- **Entrypoint:** `python src/pipelines/ml_pipelines/calories_pred/data_val.py`.
- **DVC stage:** `calories_validate` trong `dvc.yaml`; khai báo raw split/current data và reference `Artifacts/data/ml_calories/training/train.csv` là dependencies; thư mục `Artifacts/data/ml_calories/validated` là output. Metric là `Artifacts/reports/ml_calories/validation/validation_report.json` với `cache: false`.
- **Thứ tự chạy:** nạp ba YAML; dynamic import hai schema; validate train/test/val; validate `current_data.csv` theo inference schema; đọc reference; chạy Evidently so sánh reference với validated train; nếu drift vượt ngưỡng thì fail; nếu không thì ghi ba split validated.
- **Báo cáo:** `validation_report.json` ghi trạng thái các split và inference, tối đa 100 lỗi mỗi mục. Evidently ghi report HTML/JSON, snapshot đầy đủ và CSV metrics trong thư mục `engine_config.report_dir`.
- **Quarantine:** không thuộc luồng entrypoint hiện tại. Hàm `run_validation_pipeline()` riêng có hỗ trợ quarantine/ngưỡng lỗi, nhưng `__main__` không gọi hàm này.

## Hợp đồng dữ liệu

`MlCaloriesInputSchema` kế thừa `BaseSchema`, đặt `coerce=True`, `strict=True`. Schema inference yêu cầu đúng các cột đầu vào; schema training kế thừa inference và bổ sung `Calories`.

| Cột | Kiểu | Ràng buộc |
| --- | --- | --- |
| `User_ID` | `int` | `>= 1` |
| `Gender` | `str` | `male`, `female` hoặc `other`; độ dài 1–10 |
| `Age` | `int` | 0–200 |
| `Height` | `float` | 40–255 |
| `Weight` | `float` | 2–300 |
| `Duration` | `float` | 0–300 |
| `Heart_Rate` | `float` | 40–220 |
| `Body_Temp` | `float` | 35–42.5 |
| `Calories` | `float` | Chỉ schema training; 1–5000 |

Validation split hiện không drop các dòng lỗi: lỗi ở bất kỳ split nào làm validation thất bại và ngăn drift evaluation. Với inference, `Calories` được xác định là cột chỉ có ở training schema rồi loại trước khi áp dụng inference schema.

## YAML

### `data_val.yaml` (`config/pipelines/ml_calories/data_val.yaml`)

- **Vai trò:** Chọn schema train/inference, thư mục dữ liệu vào/ra và các đường dẫn validation.
- **Cách gọi trong code:** `DataValidationConfig._load_yaml()` đọc file; `_extract_configs()` dùng `schema_classes` và các key `pipeline_paths.input_dir`, `output_dir`, `quarantine_dir`.
- **Cây cấu trúc (Schema rút gọn):**
  ```yaml
  schema_classes:
    train_schema: config.pipelines.ml_calories.calories_schema.MlCaloriesTrainingSchema
    inference_schema: config.pipelines.ml_calories.calories_schema.MlCaloriesInputSchema

  pipeline_paths:
    pandera_schema_path: config/pipelines/ml_calories/calories_schema.py
    evidently_ai_profile_path: config/pipelines/ml_calories/evidently_profile.yaml
    input_dir: Artifacts/data/ml_calories/raw
    output_dir: Artifacts/data/ml_calories/validated
    quarantine_dir: Artifacts/data/ml_calories/quarantine
    evidently_report_dir: Artifacts/reports/ml_calories/evidently

  validation_params:
    error_threshold: 0.05
  ```
- **Lưu ý:** `input_dir` và `output_dir` được entrypoint sử dụng; `quarantine_dir` chỉ được dùng bởi helper `run_validation_pipeline()`, hiện không được gọi. `pandera_schema_path`, `evidently_ai_profile_path`, `evidently_report_dir` và `validation_params.error_threshold` không được entrypoint sử dụng. Schema được nạp từ `schema_classes`; Evidently config được nạp qua tham số mặc định của `DataValidationConfig`.

### `evidently_profile.yaml` (`config/pipelines/ml_calories/evidently_profile.yaml`)

- **Vai trò:** Cấu hình nguồn reference, thư mục artifact, mapping cột và kiểm định drift.
- **Cách gọi trong code:** Được `DataValidationConfig` nạp cùng hai YAML còn lại; `CaloriesDriftEvaluator` dùng `engine_config`, `column_mapping`, `data_drift`.
- **Cây cấu trúc (Schema rút gọn):**
  ```yaml
  engine_config:
    project_name: Calories_Prediction_Drift_Monitoring
    reference_data: D:/NutritionAI_V1/Artifacts/data/ml_calories/training/train.csv
    current_data: D:/NutritionAI_V1/Artifacts/data/ml_calories/validated/train.csv
    report_dir: D:/NutritionAI_V1/Artifacts/reports/ml_calories/evidently
    evidently_workspace_url: null

  column_mapping:
    target: Calories
    id_column: User_ID
    prediction: predicted_calories
    task: regression
    numerical_features: [Age, Weight, Height, Duration, Heart_Rate, Body_Temp]
    categorical_features: [Gender]

  data_drift:
    dataset_drift_share: 0.5
    num_stattest: wasserstein
    num_stattest_threshold: 0.1
    cat_stattest: jensenshannon
    cat_stattest_threshold: 0.1
    per_column_options:
      age: {stattest: ks, threshold: 0.05}
      gender: {stattest: psi, threshold: 0.1}
  ```
- **Lưu ý:** `reference_data` được đọc trong entrypoint; `current_data` không được dùng — current set là `validated_datasets["train"]`. Các đường dẫn đang gắn với `D:/NutritionAI_V1`, cần chuyển sang đường dẫn tương đối để tái lập trên môi trường khác. Tên cột trong `per_column_options` viết thường (`age`, `gender`), trong khi dữ liệu và mapping dùng `Age`, `Gender`; cần đồng bộ để override theo cột áp dụng đúng. `prediction` được cấu hình nhưng dữ liệu hiện tại/reference không có `predicted_calories`, nên engine tắt đánh giá model dựa trên prediction.

### `global.yaml` (`config/pipelines/global.yaml`)

- **Vai trò:** Cấu hình dùng chung, bao gồm MLflow và các ngưỡng MLOps.
- **Cách gọi trong code:** `DataValidationConfig` đọc file; `_extract_configs()` lấy `mlops_thresholds.data_failure_rate.info_threshold` và `warning_threshold`.
- **Cây cấu trúc (Schema rút gọn):**
  ```yaml
  mlflow_config:
    tracking_uri: https://dagshub.com/KingCarl2000/NutritionAI_V1.mlflow
    autologging: <object>
    artifacts: <object>
    requirements_mapping: <object>

  mlops_thresholds:
    data_failure_rate:
      info_threshold: 0.01
      warning_threshold: 0.05
    data_drift: <object>
    validation_sla: <object>
  ```
- **Lưu ý:** Hai ngưỡng `info_threshold`/`warning_threshold` được nạp thành thuộc tính nhưng không được dùng trong entrypoint hiện tại. `mlflow_config.tracking_uri` cũng không được truyền vào `MLOpsTracker`; tracker tự lấy URI từ biến môi trường hoặc giá trị mặc định trong module.

## Python modules

### `data_val.py` (`src/pipelines/ml_pipelines/calories_pred/data_val.py`)

- **Vai trò:** Nạp config/schema, validate dữ liệu train/inference, điều phối drift evaluation và ghi đầu ra validated.
- **Import chuẩn:**
  ```python
  from src.pipelines.ml_pipelines.calories_pred.data_val import (
      DataValidationConfig,
      load_class_from_registry,
      validate_with_pandas_backend,
      validate_dataset_splits,
      validate_inference_dataset,
      get_dataset_drift_status,
  )
  ```
- **Public Interface (Stub):**
  ```python
  def load_class_from_registry(api_path: str) -> Any: ...

  class DataValidationConfig:
      def __init__(
          self,
          global_config_path: str = "config/pipelines/global.yaml",
          pipeline_config_path: str = "config/pipelines/ml_calories/data_val.yaml",
          evidently_config_path: str = "config/pipelines/ml_calories/evidently_profile.yaml",
      ): ...

      def get_schema(self, mode: str = "train") -> Type[Any]: ...

  def validate_with_pandas_backend(
      df: pd.DataFrame,
      schema_class: Type[Any],
      lazy: bool = True,
      tracker: Optional[MLOpsTracker] = None,
  ) -> Tuple[pd.DataFrame, List[dict]]: ...

  def validate_dataset_splits(
      input_dir: Path,
      schema_class: Type[Any],
      tracker: MLOpsTracker,
      report_path: Path,
  ) -> Dict[str, pd.DataFrame]: ...

  def validate_inference_dataset(
      input_dir: Path,
      training_schema_class: Type[Any],
      inference_schema_class: Type[Any],
      tracker: MLOpsTracker,
      report_path: Path,
  ) -> Dict[str, Any]: ...

  def get_dataset_drift_status(
      report_dict: Dict[str, Any],
      drift_threshold: float,
  ) -> Tuple[bool, Optional[float]]: ...
  ```
- **Lưu ý:** Entry point dùng `validate_dataset_splits()` và `validate_inference_dataset()`; không gọi `run_validation_pipeline()`. Các split lỗi được ghi vào report rồi pipeline raise `DataValidationError`; chỉ khi split và inference đều hợp lệ mới chạy drift. Khi drift được xác nhận, pipeline fail trước khi ghi thư mục validated.

### `calories_schema.py` (`config/pipelines/ml_calories/calories_schema.py`)

- **Vai trò:** Khai báo Pandera schema đặc thù cho input inference và dữ liệu có target dùng training.
- **Import chuẩn:**
  ```python
  from config.pipelines.ml_calories.calories_schema import (
      MlCaloriesInputSchema,
      MlCaloriesTrainingSchema,
  )
  ```
- **Public Interface (Stub):**
  ```python
  class MlCaloriesInputSchema(BaseSchema):
      class Config(BaseSchema.Config):
          coerce = True
          strict = True
      # Các trường và miền giá trị được liệt kê trong "Hợp đồng dữ liệu".

  class MlCaloriesTrainingSchema(MlCaloriesInputSchema):
      Calories: Series[float]  # 1.0 <= Calories <= 5000.0
  ```
- **Lưu ý:** Import `src.nutrition_core.pandera.api.check` để đăng ký custom checks trước khi Pandera diễn giải `pa.Field`. Schema strict sẽ báo lỗi nếu thiếu hoặc có cột ngoài hợp đồng.

### `eval_drift.py` (`src/pipelines/ml_pipelines/calories_pred/eval_drift.py`)

- **Vai trò:** Chuẩn hóa mapping/options từ Evidently YAML, gọi engine, xuất artifact và chuyển kết quả drift về entrypoint.
- **Import chuẩn:**
  ```python
  from src.pipelines.ml_pipelines.calories_pred.eval_drift import CaloriesDriftEvaluator
  ```
- **Public Interface (Stub):**
  ```python
  class CaloriesDriftEvaluator:
      def __init__(
          self,
          config: Dict[str, Any],
          mlops_tracker: Optional[MLOpsTracker] = None,
      ): ...

      def execute_evaluation(
          self,
          current_df: pd.DataFrame,
          reference_df: pd.DataFrame,
      ) -> Dict[str, Any]: ...
  ```
- **Lưu ý:** Tạo `EvidentlyDriftEngine` từ `engine_config`; xuất `drift_report.html`, `drift_report.json`, `drift_snapshot.json`, `drift_metrics.csv` khi có snapshot. Snapshot không có metrics thì CSV bị bỏ qua kèm warning. `per_column_options` được chuyển thành mapping stattest và threshold; tên cột cần khớp chữ hoa/thường với DataFrame.

### `evidently_engine.py` (`src/nutrition_core/pandera/evidently_engine.py`)

- **Vai trò:** Tạo Evidently report/snapshot/test suite, cấu hình phép drift và tùy chọn đồng bộ workspace.
- **Import chuẩn:**
  ```python
  from src.nutrition_core.pandera.evidently_engine import EvidentlyDriftEngine
  ```
- **Public Interface (Stub):**
  ```python
  class EvidentlyDriftEngine:
      def __init__(
          self,
          artifact_dir: str,
          project_name: str,
          evidently_workspace_url: Optional[str] = None,
          mlops_tracker: Optional[MLOpsTracker] = None,
      ): ...

      def validate_schema(
          self,
          df: pd.DataFrame,
          schema_model: pa.DataFrameModel,
      ) -> Tuple[bool, Optional[pd.DataFrame]]: ...

      def run_drift_detection(
          self,
          current_df: pd.DataFrame,
          reference_df: pd.DataFrame,
          column_mapping_cfg: Dict[str, Any],
          drift_options_cfg: Dict[str, Any],
          **kwargs,
      ) -> Dict[str, Any]: ...

      def log_metrics_to_mlflow(
          self,
          report_json: Dict[str, Any],
          test_suite_json: Optional[Dict[str, Any]] = None,
      ) -> None: ...
  ```
- **Lưu ý:** `run_drift_detection()` lọc feature columns theo giao giữa current/reference; target/prediction không có trong cả hai thì bị bỏ khỏi đánh giá model. `artifact_dir` được tạo khi khởi tạo. Đồng bộ Workspace chỉ xảy ra khi có `evidently_workspace_url`.

### `base.py` (`src/nutrition_core/pandera/api/base.py`)

- **Vai trò:** Cung cấp `BaseSchema` và API validation chung cho Pandera DataFrame model.
- **Import chuẩn:**
  ```python
  from src.nutrition_core.pandera.api.base import BaseSchema
  ```
- **Public Interface (Stub):**
  ```python
  class BaseSchema(pa.DataFrameModel):
      class Config:
          coerce = True
          strict = False
          ordered = False
          unique_column_names = True
          add_missing_columns = True

      @classmethod
      def validate_df(
          cls,
          df: pd.DataFrame,
          lazy: bool = True,
          drop_invalid_rows: bool = False,
          mlflow_tracker: Optional[MLOpsTracker] = None,
          return_errors: bool = False,
      ) -> Any: ...
  ```
- **Lưu ý:** `validate_df()` gọi `NutritionPandasBackend`, tùy chọn ghi errors/metrics qua tracker và có thể trả `(validated_df, errors)` khi `return_errors=True`. Pipeline validation dùng chế độ này để tổng hợp report thay vì dừng ngay ở lần lỗi đầu.

### `pandas_executor.py` (`src/nutrition_core/pandera/backends/pandas_executor.py`)

- **Vai trò:** Ép kiểu, thực thi Pandera schema trên DataFrame và gom failure cases.
- **Import chuẩn:**
  ```python
  from src.nutrition_core.pandera.backends.pandas_executor import NutritionPandasBackend
  ```
- **Public Interface (Stub):**
  ```python
  class NutritionPandasBackend:
      def __init__(
          self,
          schema: pa.DataFrameSchema,
          lazy: bool = True,
          drop_invalid_rows: bool = False,
      ): ...

      @classmethod
      def resolve_backend(cls, data: Any) -> bool: ...

      def run_pipeline(
          self,
          df: pd.DataFrame,
      ) -> Tuple[pd.DataFrame, List[Dict[str, Any]]]: ...
  ```
- **Lưu ý:** Dù backend có tùy chọn drop invalid rows, đường chạy hiện tại truyền `drop_invalid_rows=False`. `resolve_backend()` chỉ nhận `pandas.DataFrame`.

### `check.py` (`src/nutrition_core/pandera/api/check.py`)

- **Vai trò:** Đăng ký custom field checks số/chuỗi và cung cấp factory checks dùng chung.
- **Import chuẩn:**
  ```python
  from src.nutrition_core.pandera.api.check import (
      is_in_numeric_range,
      is_valid_string_length,
      GenericCheckFactory,
  )
  ```
- **Public Interface (Stub):**
  ```python
  def is_in_numeric_range(
      pandas_obj: pd.Series,
      *,
      min_val: float = 0.0,
      max_val: float = 1e9,
  ) -> pd.Series: ...

  def is_valid_string_length(
      pandas_obj: pd.Series,
      *,
      min_len: int = 1,
      max_len: int = 255,
  ) -> pd.Series: ...
  ```
- **Lưu ý:** Hai check này được `calories_schema.py` sử dụng. `GenericCheckFactory` tồn tại cho các ràng buộc tổng quát khác nhưng không được schema Calories hiện tại gọi.

### `val_exception.py` (`src/nutrition_core/exception/val_exception.py`)

- **Vai trò:** Chuẩn hóa các lỗi Pandera thành exception có danh sách lỗi để report/log.
- **Import chuẩn:**
  ```python
  from src.nutrition_core.exception.val_exception import (
      DataValidationError,
      PanderaErrorHandler,
  )
  ```
- **Public Interface (Stub):**
  ```python
  class DataValidationError(Exception):
      def __init__(
          self,
          message: str,
          errors: List[Dict[str, Any]] = None,
      ): ...

  class PanderaErrorHandler:
      @staticmethod
      def parse_lazy_errors(err: SchemaErrors) -> List[Dict[str, Any]]: ...
      @staticmethod
      def parse_eager_error(err: SchemaError) -> List[Dict[str, Any]]: ...
      @classmethod
      def handle_validation_error(
          cls,
          err: Union[SchemaError, SchemaErrors],
          schema_name: str,
      ) -> DataValidationError: ...
  ```
- **Lưu ý:** `parse_lazy_errors()` trích `column`, `check_rule`, `failure_value`, `index` từ Pandera `failure_cases`; pipeline dùng `errors` để ghi chi tiết và quyết định fail stage.

### `config.py` (`src/nutrition_core/pandera/config.py`)

- **Vai trò:** Áp dụng Pandera validation depth theo biến môi trường và ghi cấu hình vào MLflow khi có tracker.
- **Import chuẩn:**
  ```python
  from src.nutrition_core.pandera.config import setup_pandera_validation
  ```
- **Public Interface (Stub):**
  ```python
  def setup_pandera_validation(
      mlflow_tracker: Optional[MLOpsTracker] = None,
  ) -> config_context: ...
  ```
- **Lưu ý:** Đọc `PANDERA_VALIDATION_DEPTH`; hỗ trợ `SCHEMA_ONLY`, `DATA_ONLY`, `SCHEMA_AND_DATA`, mặc định `SCHEMA_AND_DATA`. Entrypoint dùng kết quả làm context manager bao quanh bước Pandera và drift.

### `logger.py` (`src/nutrition_core/logging/logger.py`)

- **Vai trò:** Cung cấp logger dùng chung và decorator ghi nhận lỗi validation.
- **Import chuẩn:**
  ```python
  from src.nutrition_core.logging.logger import logger, validation_error_handler
  ```
- **Public Interface (Stub):**
  ```python
  logger: logging.Logger

  def validation_error_handler(): ...
  ```
- **Lưu ý:** `BaseSchema.validate_df()` được bọc bởi decorator này; decorator ghi log lỗi Pandera/`DataValidationError` rồi ném lại ngoại lệ. Import module tạo log file theo ngày trong `logs/`.

### `mlflow_tracker.py` (`src/nutrition_core/logging/mlflow_tracker.py`)

- **Vai trò:** Tạo tracking run và lưu metrics/params/artifacts trong lúc validation.
- **Import chuẩn:**
  ```python
  from src.nutrition_core.logging.mlflow_tracker import MLOpsTracker
  ```
- **Public Interface (Stub):**
  ```python
  class MLOpsTracker:
      def __init__(
          self,
          experiment_name: str,
          tracking_uri: Optional[str] = None,
      ): ...

      def start_run(self, run_name: Optional[str] = None): ...
      def log_params_and_metrics(
          self,
          params: Optional[Dict[str, Any]] = None,
          metrics: Optional[Dict[str, float]] = None,
          step: Optional[int] = None,
      ): ...
      def log_artifact_file(
          self,
          local_path: str,
          artifact_path: Optional[str] = None,
      ): ...
  ```
- **Lưu ý:** Tracker lấy URI/credentials từ biến môi trường hoặc mặc định trong module; không ghi secret vào config/tài liệu. API hiện có `log_params_and_metrics()` nhưng không có `log_metrics()`.

## Các điểm cần cải thiện / xác minh

1. **Đưa helper vào hoặc gỡ khỏi luồng:** `run_validation_pipeline()` có ngưỡng lỗi/quarantine nhưng entrypoint dùng `validate_dataset_splits()` và `validate_inference_dataset()`, vốn fail khi có lỗi thay vì quarantine. `quarantine_dir`, `validation_params.error_threshold`, `info_threshold`, `warning_threshold` hiện không ảnh hưởng kết quả stage.
2. **Chuẩn hóa đường dẫn:** `evidently_profile.yaml` chứa absolute paths dưới `D:/NutritionAI_V1`; chuyển sang relative paths dựa trên `DataValidationConfig.base_dir` để DVC chạy được ở checkout khác. Làm rõ `engine_config.current_data` đang thừa hoặc tích hợp vào code.
3. **Đồng bộ tên cột override:** đổi key `age`/`gender` trong `per_column_options` thành đúng `Age`/`Gender` nếu engine nhận tên cột phân biệt hoa thường.
4. **Đồng bộ artifact với DVC:** `calories_validate` không khai báo `Artifacts/reports/ml_calories/evidently/drift_report.json` là output, nhưng `calories_transform` khai báo file này là dependency. Khai báo report drift là output của validation stage hoặc sửa dependency/downstream contract.
5. **Bổ sung DVC dependencies bị thiếu:** stage import `src/nutrition_core/exception/val_exception.py` qua code validation nhưng file này không nằm trong danh sách `calories_validate.deps`; xác minh các thay đổi handler có cần invalidate stage không.
6. **Sửa API log metrics Evidently:** `EvidentlyDriftEngine.log_metrics_to_mlflow()` dò `tracker.log_metrics`, trong khi `MLOpsTracker` hiện cung cấp `log_params_and_metrics()`. Vì vậy không nên kỳ vọng metrics drift ở engine được ghi qua tracker hiện tại; status/share được entrypoint log riêng qua `log_params_and_metrics()`.
7. **Định nghĩa rõ ý nghĩa error count:** report hiện đếm số failure cases, không phải số dòng lỗi duy nhất; cùng một bản ghi có thể có nhiều lỗi. Nếu cần áp dụng threshold theo tỷ lệ dòng, hãy tính distinct index và dùng chung logic ở cả split/inference.
8. **Bỏ cấu hình/API không dùng hoặc nối vào code:** `pipeline_paths.pandera_schema_path`, `evidently_ai_profile_path`, `evidently_report_dir`, cùng `global.yaml` thresholds được nạp/khai báo nhưng không quyết định hành vi entrypoint; giữ chúng chỉ khi có consumer cụ thể.
