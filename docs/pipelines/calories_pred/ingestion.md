# Calories Prediction — Data Ingestion

Tài liệu mô tả stage `calories_ingest` theo cấu hình và mã nguồn hiện tại, giúp lần theo cấu trúc dự án, hợp đồng dữ liệu và các điểm cần rà soát. Các tên file bên dưới dùng đường dẫn tương đối từ thư mục gốc repository.

## Tổng quan pipeline

```text
PostgreSQL: raw.calories
  -> src/pipelines/ml_pipelines/calories_pred/data_ingest.py
  -> Artifacts/data/ml_calories/raw/
       current_data.csv, train.csv, val.csv, test.csv
  -> calories_validate (data_val.py)
  -> Artifacts/data/ml_calories/validated/
```

- **Entrypoint:** `python src/pipelines/ml_pipelines/calories_pred/data_ingest.py`.
- **DVC stage:** `calories_ingest` trong `dvc.yaml`; `src/scripts/setup_dvc_stages.sh` cũng khai báo stage này.
- **Nguồn dữ liệu:** bảng PostgreSQL lấy từ `database.schema_name` và `database.table_name` trong `data_ingestion.yaml`.
- **Trích xuất:** `CaloriesDataIngestion` gọi `BasePostgresExtractor.fetch_as_dataframe()`, đặt `User_ID` làm index và gửi thông tin lineage lên MLflow.
- **Chia tập:** theo các tỷ lệ train/validation/test; mã hiện tại cố định `random_state=42`.
- **Đầu ra:** bốn CSV trong `Artifacts/data/ml_calories/raw/`. `data_val.yaml` dùng thư mục này làm `input_dir` và kiểm tra ba split cùng `current_data.csv`.
- **Báo cáo:** entrypoint truyền `Artifacts/reports/ml_calories/ingestion` cho `run()`, tạo `ingestion_report.json`. DVC khai báo báo cáo là metric với `cache: false`.

DVC stage khai báo các module extractor, DVC handler, logger và MLflow tracker là dependencies; hai YAML cấu hình được khai báo là params; thư mục raw là output. Stage tiếp theo là `calories_validate`, rồi `calories_transform`, `calories_train` và `calories_package`.

## YAML

### `data_ingestion.yaml` (`config/pipelines/ml_calories/data_ingestion.yaml`)

- **Vai trò:** Cấu hình nguồn PostgreSQL, chia tập và thư mục xuất của stage ingestion.
- **Cách gọi trong code:** Entrypoint đọc file bằng `yaml.safe_load()` rồi truyền dict vào `CaloriesDataIngestion`; `_load_schema()` đọc thêm `schema.data_config_file`.
- **Cây cấu trúc (Schema rút gọn):**
  ```yaml
  database:
    schema_name: raw
    table_name: calories

  schema:
    data_config_file: config/datasets/calories.yaml
    target_column: Calories

  data_split:
    train_ratio: 0.70
    test_ratio: 0.15
    validation_ratio: 0.15
    random_state: 42

  feature_store:
    dvc_tracked: true
    export_dir: Artifacts/data/ml_calories/raw
  ```
- **Lưu ý:** `schema.target_column`, `data_split.random_state` và `feature_store.dvc_tracked` hiện không được ingestion sử dụng. `schema.columns_to_drop` được đọc trong code nhưng chưa có trong file YAML này. Báo cáo không lấy thư mục từ YAML; entrypoint truyền trực tiếp đường dẫn.

### `calories.yaml` (`config/datasets/calories.yaml`)

- **Vai trò:** Mô tả bảng/dataset calories và các cột nguồn.
- **Cách gọi trong code:** Được đọc bởi `CaloriesDataIngestion._load_schema()` qua đường dẫn `schema.data_config_file`.
- **Cây cấu trúc (Schema rút gọn):**
  ```yaml
  calories:
    db_schema: raw
    table_name: calories
    source_path: D:/NutritionAI_V1/Data/raw/calories.csv
    columns:
      User_ID: {type: integer, nullable: false, description: ""}
      Gender: {type: categorical, nullable: false, description: ""}
      Age: {type: integer, nullable: false, description: ""}
      Height: {type: float, nullable: false, description: ""}
      Weight: {type: float, nullable: false, description: ""}
      Duration: {type: float, nullable: false, description: ""}
      Heart_Rate: {type: float, nullable: false, description: ""}
      Body_Temp: {type: float, nullable: false, description: ""}
      Calories: {type: float, nullable: false, description: ""}
    numerical_columns: [User_ID, Age, Height, Weight, Duration, Heart_Rate, Body_Temp, Calories]
    categorical_columns: [Gender]
  ```
- **Lưu ý:** YAML có root key `calories`, trong khi fallback trong ingestion tìm `table_name` ở root. Hiện tại truy vấn vẫn có tên bảng vì `data_ingestion.yaml` cung cấp `database.table_name`. `source_path`, metadata cột và danh sách loại cột chưa được ingestion áp dụng; `source_path` hiện là đường dẫn tuyệt đối của môi trường phát triển.

## Python modules

### `data_ingest.py` (`src/pipelines/ml_pipelines/calories_pred/data_ingest.py`)

- **Vai trò:** Điều phối trích xuất, chia tập, xuất CSV, ghi metrics MLflow và báo cáo JSON.
- **Import chuẩn:**
  ```python
  from src.pipelines.ml_pipelines.calories_pred.data_ingest import CaloriesDataIngestion
  ```
- **Public Interface (Stub):**
  ```python
  class CaloriesDataIngestion(BasePostgresExtractor):
      def __init__(
          self,
          config: dict,
          tracker: Optional[MLOpsTracker] = None,
      ) -> None: ...

      def extract_data_from_postgresql(self) -> pd.DataFrame: ...
      def process_and_split_data(self, df: pd.DataFrame): ...
      def export_to_feature_store(
          self,
          df: pd.DataFrame,
          train_df: pd.DataFrame,
          val_df: pd.DataFrame,
          test_df: pd.DataFrame,
      ): ...
      def export_ingestion_report(
          self, report_dir: str, metrics: dict, params: dict
      ): ...
      def extract(self) -> pd.DataFrame: ...
      def run(self, report_output_dir: Optional[str] = None): ...
  ```
- **Lưu ý:** `run()` hiện không trả về dict như một số mô tả trước đây; nó quản lý MLflow run theo context manager và chỉ ghi báo cáo offline nếu có `report_output_dir`. Module khởi tạo `DVCHandler`, nhưng không gọi handler. `export_to_feature_store()` có hai `@monitor_performance` lồng nhau (ngưỡng 30 giây và 15 giây). Câu SQL được ghép từ tên schema/bảng cấu hình; nên giới hạn/kiểm tra identifier trước khi truy vấn.

### `base_extractor.py` (`src/data_io/base_extractor.py`)

- **Vai trò:** Lớp cơ sở trích xuất DataFrame từ PostgreSQL, chuẩn hóa kiểu, tùy chọn flatten JSON và log lineage.
- **Import chuẩn:**
  ```python
  from src.data_io.base_extractor import BasePostgresExtractor
  ```
- **Public Interface (Stub):**
  ```python
  class BasePostgresExtractor(ABC):
      def _get_connection(self): ...

      def _convert_data_types(
          self,
          df: pd.DataFrame,
          schema_mapping: Optional[Dict[str, Any]] = None,
          flatten_json_cols: Optional[List[str]] = None,
      ) -> pd.DataFrame: ...

      def fetch_as_dataframe(
          self,
          query: str,
          params: Optional[Dict[str, Any]] = None,
          schema_mapping: Optional[Dict[str, Any]] = None,
          flatten_json_cols: Optional[List[str]] = None,
          index_col: Optional[Union[str, List[str]]] = None,
          mlflow_tracker: Optional[MLOpsTracker] = None,
          dataset_name: str = "raw_postgresql_data",
      ) -> pd.DataFrame: ...

      @abstractmethod
      def extract(self, *args, **kwargs) -> pd.DataFrame: ...
  ```
- **Lưu ý:** `_get_connection()` lấy SQLAlchemy connection qua `src.postgres.core.connection.get_connection()`. Chuyển kiểu tự động dựa trên giá trị hợp lệ đầu tiên mỗi cột; lineage URI được tạo từ hash của query. Các lỗi trong lúc đọc/chuyển đổi được ánh xạ sang exception của project.

### `dvc_handler.py` (`src/data_io/dvc_handler.py`)

- **Vai trò:** Bao lớp thao tác DVC như đồng bộ, đọc dataset/model/metrics và thêm retry/fallback theo decorator.
- **Import chuẩn:**
  ```python
  from src.data_io.dvc_handler import DVCHandler
  ```
- **Public Interface (Stub):**
  ```python
  class DVCHandler:
      def __init__(self, repo: Optional[str] = None, rev: Optional[str] = None): ...
      def sync_data(self) -> None: ...
      def is_data_updated(self) -> bool: ...
      def get_dataset(
          self,
          data_path: str,
          format_type: str = "csv",
          fallback_path: Optional[str] = None,
      ) -> pd.DataFrame: ...
      def add_data(self, file_path: str) -> None: ...
  ```
- **Lưu ý:** `add_data()` hiện chỉ ghi cảnh báo và không chạy `dvc add`; code ingestion cũng không gọi hàm này. DVC track output của stage thông qua `outs` trong `dvc.yaml`. `get_dataset()` hỗ trợ CSV/Parquet; các hàm khác trong module phục vụ đọc model, metrics và ảnh, không thuộc luồng ingestion trực tiếp.

### `logger.py` (`src/nutrition_core/logging/logger.py`)

- **Vai trò:** Cung cấp logger dùng chung cùng decorator đo thời gian và xử lý lỗi DVC.
- **Import chuẩn:**
  ```python
  from src.nutrition_core.logging.logger import logger, monitor_performance
  ```
- **Public Interface (Stub):**
  ```python
  logger: logging.Logger

  def monitor_performance(time_limit=5.0): ...
  def dvc_error_handler(
      max_retries: int = 3,
      retry_delay: int = 2,
      fallback_func=None,
  ): ...
  ```
- **Lưu ý:** Pipeline ingestion dùng `logger` và `monitor_performance`; `dvc_error_handler` được dùng trong `DVCHandler`. Log được ghi ra console và các file `logs/oper_logs`, `logs/warm_logs`, `logs/error_logs`.

### `mlflow_tracker.py` (`src/nutrition_core/logging/mlflow_tracker.py`)

- **Vai trò:** Cấu hình và ghi nhận run, params/metrics, dataset lineage, artifacts và system logs lên MLflow.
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
      def log_dataset_lineage(
          self, df: pd.DataFrame, dataset_name: str, source_uri: str
      ): ...
      def log_artifact_file(
          self, local_path: str, artifact_path: Optional[str] = None
      ): ...
      def end_run(self, status: str = "FINISHED"): ...
  ```
- **Lưu ý:** Tracking URI và thông tin xác thực có thể lấy từ biến môi trường; không ghi credentials vào tài liệu. `start_run()` trả về context manager MLflow. Trong pipeline, `with tracker.start_run(...)` không gọi trực tiếp `MLOpsTracker.end_run()`, nên không nên giả định system logs được upload qua phương thức đó trong luồng hiện tại.

## Hợp đồng dữ liệu và liên kết downstream

- Trong DataFrame trích xuất, `User_ID` là index; `to_csv(index=True)` ghi index thành cột CSV có tên `User_ID`, để downstream `read_csv()` nạp lại thành cột.
- Split gồm `train.csv`, `val.csv`, `test.csv`; `current_data.csv` là toàn bộ DataFrame sau bước lọc cột (hiện không có cột nào bị loại do cấu hình).
- `data_val.yaml` đặt `input_dir` là `Artifacts/data/ml_calories/raw`, dùng `MlCaloriesTrainingSchema` cho các split có nhãn và `MlCaloriesInputSchema` cho `current_data.csv`.
- Schema kiểm tra các trường `User_ID`, `Gender`, `Age`, `Height`, `Weight`, `Duration`, `Heart_Rate`, `Body_Temp`; schema training bổ sung `Calories`. Quy tắc kiểu và miền giá trị được định nghĩa tại `config/pipelines/ml_calories/calories_schema.py`.
- Ngưỡng lỗi riêng của validation là `error_threshold: 0.05`; các ngưỡng dùng chung nằm trong `config/pipelines/global.yaml`. Đây là hành vi của bước validation, không phải bộ lọc được ingestion áp dụng.

## Các điểm cần cải thiện / xác minh

1. **Cấu hình bỏ cột chưa nối đúng:** ingestion đọc `config.schema.columns_to_drop`, nhưng `data_ingestion.yaml` không khai báo key này; `calories.yaml` lại đặt mô tả dưới root `calories` và cũng không có `columns_to_drop`. Xác định một nguồn cấu hình duy nhất và kiểm thử danh sách cột sau ingestion.
2. **Các tham số cấu hình chưa có hiệu lực:** `random_state` được khai báo nhưng code hard-code `42`; `target_column` cũng chưa được dùng. Hoặc sử dụng các key này, hoặc bỏ khỏi YAML để tránh tạo kỳ vọng sai.
3. **Cờ DVC gây hiểu nhầm:** `dvc_tracked` được ghi vào params/report nhưng không điều khiển tracking; `add_data()` là no-op có chủ ý. Quyết định rõ DVC stage là cách track duy nhất và bỏ cờ không cần thiết, hoặc triển khai hành vi standalone riêng.
4. **Cấu hình dataset chưa được tiêu thụ đầy đủ:** `calories.yaml` hiện được đọc nhưng phần lớn metadata cột và `source_path` không tác động đến query/chuyển đổi. Làm rõ đây là metadata cho migration/EDA hay ingestion, tránh coi nó là schema runtime.
5. **Đồng bộ báo cáo:** đường dẫn báo cáo được hard-code trong `__main__`, dù DVC cũng khai báo đúng metric path; chuyển đường dẫn vào config hoặc giữ một nguồn duy nhất. Gọi `run()` ngoài entrypoint không tạo report nếu không truyền tham số.
6. **Logging/MLflow cleanup:** module ingestion đặt `MLFLOW_DISABLE_SYSTEM_METRICS_LOGGING=true`, trong khi tracker bật `MLFLOW_ENABLE_SYSTEM_METRICS_LOGGING=true`. Kiểm tra hành vi cấu hình thực tế và chuẩn hóa một cờ; nếu cần upload system logs, gọi cơ chế upload/end-run rõ ràng thay vì giả định context manager dùng `MLOpsTracker.end_run()`.
7. **Tính tái lập và truy vấn an toàn:** dùng cấu hình split thay vì hằng số và validate/quote tên bảng, schema trước khi ghép SQL. Hiện tên lấy từ YAML nội bộ nhưng vẫn là identifier được nội suy trực tiếp.
8. **Theo dõi dependency DVC:** `base_extractor.py` import `src.postgres.core.connection` và cấu hình DB, nhưng các dependency này không xuất hiện trong `calories_ingest.deps`. Xác minh chúng có được theo dõi gián tiếp hay cần khai báo trực tiếp để thay đổi kết nối làm stage được chạy lại.
