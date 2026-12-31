# Calories Prediction — Data Transformation

Tài liệu mô tả stage `calories_transform` theo khung YAML/Python trong `docs/prompt_md.md`, dựa trên code và cấu hình hiện tại. Mục tiêu là thể hiện rõ đầu vào, gatekeeper, cách fit/transform, artifacts và các điểm cần rà soát.

## Tổng quan pipeline

```text
Artifacts/data/ml_calories/validated/{train,val,test}.csv
  + validation_report.json
  + evidently/drift_report.json
       |
       v
verify_gatekeeper_reports()
       |
       v
Đọc split -> bỏ User_ID -> tách features/Calories
       |
       v
fit preprocessor trên train; transform val/test
       |
       +--> train.npy, val.npy, test.npy (features đã biến đổi + Calories)
       +--> preprocessing.pkl
       +--> transformation_report.json
```

- **Entrypoint:** `python src/pipelines/ml_pipelines/calories_pred/data_trans.py`.
- **DVC stage:** `calories_transform` trong `dvc.yaml`.
- **Dependencies:** validated `train/val/test.csv`, validation report, drift report, config transformation và các module transformation/DVC/logging/exception.
- **Gatekeeper:** validation report phải có status `PASSED`; mỗi split train/val/test phải `PASSED` và `error_count == 0`. Drift report phải có đúng một metric `DriftedColumnsCount` và không được báo dataset drift.
- **Đầu ra:** `train.npy`, `val.npy`, `test.npy`, `preprocessing.pkl` trong `Artifacts/data/ml_calories/transformed`; transformation report JSON là DVC metric với `cache: false`.
- **Chia train/validation/test:** không thực hiện tại stage này; stage nhận các split đã validation. Preprocessor chỉ fit trên train, sau đó transform val và test để tránh leakage.

Mỗi `.npy` là mảng dense `float64`, gồm các feature đã biến đổi và target `Calories` ở cột cuối. `User_ID` bị loại trước preprocessing. Tên feature sau biến đổi được ghi vào report; danh sách này không bao gồm target.

## YAML

### `data_transformation.yaml` (`config/pipelines/ml_calories/data_transformation.yaml`)

- **Vai trò:** Cấu hình đường dẫn artifacts, target/feature columns, preprocessing và logging MLflow.
- **Cách gọi trong code:** `CaloriesDataTransformation.__init__()` nạp YAML bằng `yaml.safe_load()`; các phần `artifacts`, `column_mapping`, `preprocessing` được lưu vào thuộc tính tương ứng.
- **Cây cấu trúc (Schema rút gọn):**
  ```yaml
  artifacts:
    root_dir: Artifacts/data/ml_calories/transformed
    valid_train_path: Artifacts/data/ml_calories/validated/train.csv
    valid_val_path: Artifacts/data/ml_calories/validated/val.csv
    valid_test_path: Artifacts/data/ml_calories/validated/test.csv
    valid_report_path: Artifacts/reports/ml_calories/validation/validation_report.json
    drift_report_path: Artifacts/reports/ml_calories/evidently/drift_report.json
    transformed_train_path: Artifacts/data/ml_calories/transformed/train.npy
    transformed_val_path: Artifacts/data/ml_calories/transformed/val.npy
    transformed_test_path: Artifacts/data/ml_calories/transformed/test.npy
    preprocessor_obj_path: Artifacts/data/ml_calories/transformed/preprocessing.pkl
    transformed_report_path: Artifacts/reports/ml_calories/transformation/transformation_report.json

  column_mapping:
    target: Calories
    id_column: User_ID
    numerical_features: [Age, Weight, Height, Duration, Heart_Rate, Body_Temp]
    categorical_features: [Gender]

  preprocessing:
    numerical:
      imputer: {type: knn, n_neighbors: 5, weights: uniform, strategy: median}
      scaler: {type: robust, with_centering: true, with_scaling: true, quantile_range: [25.0, 75.0]}
    categorical:
      imputer: {type: simple, strategy: most_frequent}
      encoder: {type: onehot, handle_unknown: ignore, sparse_output: false, drop: null}

  mlflow:
    experiment_name: calories_pred
    run_name: data_transformation
    log_params: true
    log_data_shapes: true
    register_preprocessor: true
  ```
- **Lưu ý:** Đường dẫn tương đối được phân giải từ `PROJECT_ROOT`; từng đường dẫn artifacts được đọc riêng. `artifacts.root_dir` hiện không được sử dụng. `preprocessing.numerical.imputer.strategy` chỉ có tác dụng khi `type: simple`, không ảnh hưởng khi `type: knn`. `register_preprocessor` chỉ quyết định gọi `mlflow.log_artifact()` cho file pickle, không đăng ký preprocessor vào MLflow Model Registry.

## Python modules

### `data_trans.py` (`src/pipelines/ml_pipelines/calories_pred/data_trans.py`)

- **Vai trò:** Kiểm tra gatekeeper reports, nạp validated splits, build/fit preprocessing pipeline, ghi artifacts và log kết quả MLflow.
- **Import chuẩn:**
  ```python
  from src.pipelines.ml_pipelines.calories_pred.data_trans import (
      CaloriesDataTransformation,
      transform_splits,
      verify_gatekeeper_reports,
  )
  ```
- **Public Interface (Stub):**
  ```python
  PROJECT_ROOT: Path
  DEFAULT_CONFIG_PATH: Path
  EXPECTED_SPLITS: Tuple[str, ...]

  def transform_splits(
      preprocessor: ColumnTransformer,
      feature_splits: Mapping[str, pd.DataFrame],
      target_splits: Mapping[str, pd.Series],
  ) -> Dict[str, np.ndarray]: ...

  def verify_gatekeeper_reports(
      validation_report_path: Path,
      drift_report_path: Path,
  ) -> Dict[str, Any]: ...

  class CaloriesDataTransformation:
      def __init__(self, config_path: Path = DEFAULT_CONFIG_PATH) -> None: ...
      def run(self) -> Dict[str, Any]: ...
  ```
- **Lưu ý:** Gatekeeper chạy trước khi mở MLflow run. `_load_datasets()` đọc CSV qua `DVCHandler` với `fallback_path` cục bộ; yêu cầu split không rỗng, đủ feature/target và target không null; sau đó bỏ `id_column`. Feature null được đếm trước imputation. `run()` lưu các mảng `.npy`, preprocessor bằng `joblib.dump()`, report JSON và log params/shape metrics; `.npy` được quản lý bởi DVC output chứ không upload trực tiếp lên MLflow.

### `preprocessing.py` (`src/pipelines/ml_pipelines/calories_pred/preprocessing.py`)

- **Vai trò:** Tạo `ColumnTransformer` gồm pipeline riêng cho numerical và categorical features.
- **Import chuẩn:**
  ```python
  from src.pipelines.ml_pipelines.calories_pred.preprocessing import build_preprocessing_pipeline
  ```
- **Public Interface (Stub):**
  ```python
  def build_preprocessing_pipeline(
      config: Mapping[str, Any],
      numerical_features: Sequence[str],
      categorical_features: Sequence[str],
  ) -> ColumnTransformer: ...
  ```
- **Lưu ý:** Numerical imputer hỗ trợ `knn` hoặc `simple`; scaler hỗ trợ `robust`, `standard`, `minmax`, `none`. Categorical imputer chỉ hỗ trợ `simple`; encoder hỗ trợ `onehot` hoặc `ordinal`. Loại không hỗ trợ sẽ raise `ValueError`. `ColumnTransformer` đặt `remainder="drop"` và `sparse_threshold=0.0`, nên output dense.

### `dvc_handler.py` (`src/data_io/dvc_handler.py`)

- **Vai trò:** Đọc validated split qua DVC API và hỗ trợ fallback local cho dataset khi lỗi remote phù hợp.
- **Import chuẩn:**
  ```python
  from src.data_io.dvc_handler import DVCHandler
  ```
- **Public Interface (Stub):**
  ```python
  class DVCHandler:
      def __init__(
          self,
          repo: Optional[str] = None,
          rev: Optional[str] = None,
      ): ...

      def get_dataset(
          self,
          data_path: str,
          format_type: str = "csv",
          fallback_path: Optional[str] = None,
      ) -> pd.DataFrame: ...
  ```
- **Lưu ý:** Transformation khởi tạo handler với `repo=str(PROJECT_ROOT)` và truyền đường dẫn tương đối trong repo cùng file local làm fallback. `get_dataset()` hiện hỗ trợ CSV/Parquet; decorator chỉ kích hoạt fallback sau khi phân loại lỗi là lỗi remote/network, không phải mọi lỗi đọc dữ liệu.

### `exception.py` (`src/nutrition_core/exception/exception.py`)

- **Vai trò:** Định nghĩa exception dùng chung; transformation dùng `DataTransformationError` cho lỗi dữ liệu và gatekeeper.
- **Import chuẩn:**
  ```python
  from src.nutrition_core.exception.exception import DataTransformationError
  ```
- **Public Interface (Stub):**
  ```python
  class DataPipelineException(NutritionBaseException): ...

  class DataTransformationError(DataPipelineException): ...
  ```
- **Lưu ý:** Các lỗi thiếu file/JSON không hợp lệ từ gatekeeper có thể tiếp tục là lỗi I/O/JSON gốc; `DataTransformationError` được dùng cho các điều kiện gatekeeper hoặc dữ liệu không hợp lệ mà code kiểm tra rõ.

### `mlflow_tracker.py` (`src/nutrition_core/logging/mlflow_tracker.py`)

- **Vai trò:** Cấu hình MLflow experiment/run và ghi params/metrics cho transformation.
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
  ```
- **Lưu ý:** Transformation dùng tracker để khởi tạo run và ghi params/shape metrics; report và preprocessor được log bằng `mlflow.log_artifact()` trực tiếp. Tracking URI/credentials lấy theo cấu hình môi trường hoặc mặc định của tracker; không ghi secret vào YAML.

### `logger.py` (`src/nutrition_core/logging/logger.py`)

- **Vai trò:** Cung cấp logger chung được transformation và DVC adapter sử dụng.
- **Import chuẩn:**
  ```python
  from src.nutrition_core.logging.logger import logger
  ```
- **Public Interface (Stub):**
  ```python
  logger: logging.Logger
  ```
- **Lưu ý:** Import module tạo log file theo ngày trong `logs/` và ghi ra console; DVC adapter dùng thêm `dvc_error_handler` để retry/map lỗi.

## Các điểm cần cải thiện / xác minh

1. **Drift report chưa phải output của upstream DVC stage:** transformation yêu cầu `drift_report.json`, và `calories_transform` khai báo file này là dependency, nhưng `calories_validate` hiện không khai báo thư mục Evidently/report này là output. Khai báo output phù hợp hoặc sửa contract để `dvc repro` có thể dựng dependency rõ ràng.
2. **Đồng bộ gatekeeper contract:** xác nhận validation report luôn có top-level `status`, ba mục split và `error_count`; drift snapshot phải chứa chính xác một metric `DriftedColumnsCount`. Cập nhật hai bên đồng thời nếu schema báo cáo thay đổi.
3. **Đặt tên `register_preprocessor`:** đổi thành tên phản ánh việc upload artifact, hoặc triển khai đăng ký model thực sự nếu đó là ý định. Hiện tại code chỉ log `preprocessing.pkl`.
4. **Loại cấu hình không hiệu lực:** bỏ `artifacts.root_dir` nếu không dùng; chỉ giữ `strategy` khi chọn `simple` imputer hoặc tách config theo từng loại imputer để tránh hiểu nhầm.
5. **Bổ sung kiểm tra preprocessing:** xác thực rằng feature lists không trùng/thiếu cột, và feature output có số cột/kiểu phù hợp trước khi lưu. Hiện code kiểm tra cột bắt buộc, nhưng không kiểm tra các feature list bị lặp.
6. **Làm rõ report semantics:** `transformed_feature_names` chỉ gồm feature, còn `.npy` có thêm target ở cuối. Ghi rõ target column/order hoặc xuất metadata feature+target tường minh cho consumer downstream.
7. **Xử lý đường dẫn và tính tái lập:** kiểm tra `config_path`/artifact paths nhất quán với `PROJECT_ROOT` và DVC; hiện mỗi artifact path được resolve riêng, còn `root_dir` không đóng vai trò gốc chung.
