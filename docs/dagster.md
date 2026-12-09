# Dagster orchestration — `calories_pred`

Tài liệu này mô tả cách Dagster bọc các pipeline Calories Prediction hiện có. Dagster quản lý lineage, kiểm tra chất lượng, automation và metadata; logic ETL/ML vẫn do các module trong `src/pipelines/ml_pipelines/calories_pred` thực thi.

## Luồng tài sản

```text
calories_external_source
  └── calories_ingest
        └── eval_drift
              └── calories_validate [blocking check]
                    └── calories_transform [blocking check]
                          └── calories_train [blocking check]
                                └── calories_package
```

- `calories_external_source` khai báo nguồn PostgreSQL và tham chiếu cấu hình; `calories_ingest` thực hiện ingestion thật.
- `eval_drift` gọi pipeline `data_val.py`, pipeline này thực thi cả Pandera validation và Evidently drift evaluation. `calories_validate` đọc các báo cáo đầu ra để ghi metadata Dagster và chạy asset check.
- `calories_transform`, `calories_train` và `calories_package` gọi lại các entrypoint hiện hữu, không viết lại nghiệp vụ.
- Assets nằm trong group `tabular_ml`; group `rag_llm` chưa có assets ở giai đoạn này.

## Chạy Dagster cục bộ

Trong PowerShell tại repository root, cài project cùng các ML extras vào virtual environment đang dùng:

```powershell
.\venv\python.exe -m pip install -e ".[ml]"
```

Tạo `.env` từ `.env.example`, rồi cập nhật credentials và host/port phù hợp với PostgreSQL cục bộ. Không commit `.env`. Đặt `DAGSTER_HOME` trong `.env` thành đường dẫn tuyệt đối (ví dụ `D:/NutritionAI_V1/.dagster_home` trên máy này): Dagster CLI tự nạp `.env` và giá trị tương đối sẽ gây lỗi khi tạo instance. Launcher cũng dùng `.dagster_home` trong repository nếu biến này không được cấu hình; nếu thư mục home chưa có `dagster.yaml`, launcher khởi tạo từ `dagster.yaml` ở repository root. Cấu hình hiện có không bị ghi đè.

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
.\venv\python.exe scripts/run_dagster_local.py
```

Mọi lệnh cần dùng cùng một `DAGSTER_HOME` để giữ run history và schedule state. Launcher mở rộng `~` và biến môi trường trong đường dẫn, chuyển đường dẫn tương đối thành tuyệt đối dựa trên repository root và gán lại `DAGSTER_HOME` trước khi chạy Dagster. Tuy nhiên, Dagster CLI tự nạp `.env` khi tạo instance và có thể ghi đè giá trị trong tiến trình, vì vậy giá trị `DAGSTER_HOME` trong `.env` cần là đường dẫn tuyệt đối.

Để kiểm tra code location bằng các lệnh `dg`, trước tiên xác nhận `DAGSTER_HOME` trong `.env` là đường dẫn tuyệt đối. Dagster CLI tự nạp `.env` khi chạy lệnh, do đó đặt biến chỉ trong PowerShell có thể bị giá trị trong `.env` ghi đè:

```powershell
dg check defs
dg list defs
dg list component-tree
```

Nếu dùng Dagster home tùy chỉnh, đặt đường dẫn tuyệt đối đó trong `.env` và tạo thư mục nếu cần.

Trong trường hợp môi trường chỉ cung cấp CLI Dagster cũ, có thể kiểm tra code location bằng:

```powershell
.\venv\python.exe -m dagster definitions validate -m pipelines.dagster_defs.definitions -d src
```

Chạy Docker Compose từ repository root:

```powershell
docker compose -f infra/docker-compose.yml up
```

Compose mở Dagster UI tại `http://localhost:3000`, mount repository vào `/workspace`, mount volume `dagster_home` vào `/dagster`, và đợi PostgreSQL healthy. File `.env` phải cung cấp cấu hình PostgreSQL cho service database. Không đặt credentials SMTP trực tiếp trong YAML.

## Thư mục `.dagster_home` (Local Instance State)

- **Vai trò:** Lưu trữ cấu hình instance và trạng thái vận hành cục bộ của Dagster khi chạy không dùng Docker.
- **Cấu trúc thư mục:** Dagster tự tạo các thư mục lịch sử run, logs, schedule và storage bên dưới `DAGSTER_HOME`; không đưa các dữ liệu runtime này vào Git.

## YAML

### `dagster.yaml` (`dagster.yaml`)

- **Vai trò:** Cấu hình Dagster instance, giới hạn concurrency, gom Python logs và bật freshness.
- **Cách gọi trong code:** Dagster tự nạp file từ `DAGSTER_HOME`. Launcher local sẽ copy cấu hình root vào home nếu file đích chưa tồn tại.
- **Cây cấu trúc (Schema rút gọn):**
  ```yaml
  run_coordinator:
    module: dagster.core.run_coordinator
    class: QueuedRunCoordinator
    config:
      max_concurrent_runs: 2
  python_logs:
    managed_python_loggers: [dvc, alembic, pandera, evidently, mlflow, optuna, bentoml, src.nutrition_core]
    python_log_level: INFO
  freshness:
    enabled: true
  ```
- **Lưu ý:** Email alerts được cấu hình ở sensor Python, không phải trong `dagster.yaml`.

### `workspace.yaml` (`workspace.yaml`)

- **Vai trò:** Khai báo code location để Dagster load definitions từ package.
- **Cách gọi trong code:** `dg dev -w workspace.yaml` hoặc công cụ Dagster đọc workspace mặc định.
- **Cây cấu trúc (Schema rút gọn):**
  ```yaml
  load_from:
    - python_module:
        module_name: src.pipelines.dagster_defs.definitions
        working_directory: .
  ```
- **Lưu ý:** Chạy từ repository root để `working_directory: .` phân giải đúng.

### `defs.yaml` (`src/pipelines/dagster_defs/components/calories_pipeline/defs.yaml`)

- **Vai trò:** Khởi tạo custom Dagster Component cho pipeline Calories.
- **Cách gọi trong code:** Dagster Components đọc file khi quét defs folder; component type được nạp theo đường dẫn Python.
- **Cây cấu trúc (Schema rút gọn):**
  ```yaml
  type: src.pipelines.dagster_defs.components.calories_pipeline_component.CaloriesPipelineComponent
  attributes:
    pipeline_name: calories_pred
    enable_debug: false
  ```
- **Lưu ý:** `enable_debug` hiện chỉ là thuộc tính cấu hình; chưa tự động bật debugger.

### `docker-compose.yml` (`infra/docker-compose.yml`)

- **Vai trò:** Chạy Dagster webserver và PostgreSQL cục bộ trong cùng Docker network.
- **Cách gọi trong code:** `docker compose -f infra/docker-compose.yml up`.
- **Cây cấu trúc (Schema rút gọn):**
  ```yaml
  services:
    dagster:
      image: python:3.12-slim
      environment: {DAGSTER_HOME: /dagster, PYTHONPATH: /workspace}
      ports: ["3000:3000"]
      depends_on: {postgres: {condition: service_healthy}}
    postgres:
      image: pgvector/pgvector:pg18-trixie
  volumes: [pg_data, dagster_home]
  ```
- **Lưu ý:** Compose nạp thông tin DB từ `../.env`; không đưa secrets vào file này.

### `data_ingestion.yaml` (`config/pipelines/ml_calories/data_ingestion.yaml`)

- **Vai trò:** Cấu hình bảng PostgreSQL, chia dữ liệu và thư mục xuất của ingestion Calories.
- **Cách gọi trong code:** Được parse bằng `yaml.safe_load` trong asset `calories_ingest`, rồi truyền vào `CaloriesDataIngestion(config)`.
- **Cây cấu trúc (Schema rút gọn):**
  ```yaml
  database: {schema_name: raw, table_name: calories}
  schema:
    data_config_file: config/datasets/calories.yaml
    target_column: Calories
    columns_to_drop: [User_ID]
  data_split:
    train_ratio: 0.70
    test_ratio: 0.15
    validation_ratio: 0.15
    random_state: 42
  feature_store:
    dvc_tracked: true
    export_dir: Artifacts/data/ml_calories/raw
  ```
- **Lưu ý:** Kết nối DB lấy từ cấu hình môi trường của repository; ba tỷ lệ split cần cộng thành `1.0`.

### `calories.yaml` (`config/datasets/calories.yaml`)

- **Vai trò:** Mô tả bảng Calories và schema các cột của nguồn dữ liệu.
- **Cách gọi trong code:** Được `calories_external_source` tham chiếu làm metadata; cũng được đọc bởi `CaloriesDataIngestion._load_schema()`.
- **Cây cấu trúc (Schema rút gọn):**
  ```yaml
  calories:
    db_schema: raw
    table_name: calories
    source_path: <path>
    columns: <mapping tên cột sang type, nullable, description>
    numerical_columns: [User_ID, Age, Height, Weight, Duration, Heart_Rate, Body_Temp, Calories]
    categorical_columns: [Gender]
  ```
- **Lưu ý:** `source_path` hiện là đường dẫn tuyệt đối của môi trường phát triển; cần thay bằng đường dẫn phù hợp khi chuyển máy. Ingestion hiện truy vấn PostgreSQL, không dùng `source_path` để đọc CSV.

### `data_val.yaml` (`config/pipelines/ml_calories/data_val.yaml`)

- **Vai trò:** Chỉ định schema Pandera, đường dẫn input/output và ngưỡng lỗi cho validation.
- **Cách gọi trong code:** Được đọc bởi `DataValidationConfig` trong `data_val.py`.
- **Cây cấu trúc (Schema rút gọn):**
  ```yaml
  schema_classes:
    train_schema: config.pipelines.ml_calories.calories_schema.MlCaloriesTrainingSchema
    inference_schema: config.pipelines.ml_calories.calories_schema.MlCaloriesInputSchema
  pipeline_paths:
    input_dir: Artifacts/data/ml_calories/raw
    output_dir: Artifacts/data/ml_calories/validated
    quarantine_dir: Artifacts/data/ml_calories/quarantine
    evidently_report_dir: Artifacts/reports/ml_calories/evidently
  validation_params:
    error_threshold: 0.05
  ```
- **Lưu ý:** `data_val.py` đọc ba split từ `input_dir`, ghi validation report và lưu các split hợp lệ vào `output_dir`.

### `evidently_profile.yaml` (`config/pipelines/ml_calories/evidently_profile.yaml`)

- **Vai trò:** Cấu hình reference/current data, feature mapping và ngưỡng Evidently drift.
- **Cách gọi trong code:** Được `DataValidationConfig` nạp và truyền cho `CaloriesDriftEvaluator`.
- **Cây cấu trúc (Schema rút gọn):**
  ```yaml
  engine_config:
    reference_data: <path>
    current_data: <path>
    report_dir: <path>
  column_mapping:
    target: Calories
    numerical_features: [Age, Weight, Height, Duration, Heart_Rate, Body_Temp]
    categorical_features: [Gender]
  data_drift:
    dataset_drift_share: 0.5
    num_stattest: wasserstein
    cat_stattest: jensenshannon
    per_column_options: <mapping tên cột tới stattest và threshold>
  ```
- **Lưu ý:** `reference_data`, `current_data` và `report_dir` hiện dùng đường dẫn tuyệt đối Windows. Asset check chặn drift khi `dataset_drift_share` đạt/vượt ngưỡng cấu hình.

### `data_transformation.yaml` (`config/pipelines/ml_calories/data_transformation.yaml`)

- **Vai trò:** Khai báo artifact inputs/outputs và cấu hình preprocessing cho ba split.
- **Cách gọi trong code:** Được `CaloriesDataTransformation` đọc khi asset `calories_transform` gọi `data_trans.py`.
- **Cây cấu trúc (Schema rút gọn):**
  ```yaml
  artifacts:
    valid_train_path: <path>
    valid_val_path: <path>
    valid_test_path: <path>
    transformed_train_path: <path>
    transformed_val_path: <path>
    transformed_test_path: <path>
    preprocessor_obj_path: <path>
  column_mapping:
    target: Calories
    id_column: User_ID
    numerical_features: [Age, Weight, Height, Duration, Heart_Rate, Body_Temp]
    categorical_features: [Gender]
  preprocessing:
    numerical: <imputer và scaler>
    categorical: <imputer và encoder>
  mlflow: {experiment_name: calories_pred, log_params: true, log_data_shapes: true}
  ```
- **Lưu ý:** `calories_transform` dựa vào validation/drift reports upstream; `.npy` chứa features đã biến đổi và cột target.

### `hydra_config.yaml` (`config/pipelines/ml_calories/hydra_config.yaml`)

- **Vai trò:** Cấu hình Hydra cho training/HPO và logging của Calories.
- **Cách gọi trong code:** `model_train.py` nạp cấu hình qua `@hydra.main(config_name="hydra_config")`.
- **Cây cấu trúc (Schema rút gọn):**
  ```yaml
  defaults:
    - _self_
    - train_params
    - override hydra/launcher: joblib
  task: {pipeline_name: calories_prediction, debug: false, seed: 42}
  training:
    n_trials: 20
    n_jobs: 1
    metric_names: ${train_params.metric_names}
  optuna: {study_name: calories_regression, storage: sqlite:///Artifacts/optuna/calories.db}
  hydra:
    mode: RUN
    job: {chdir: false}
  ```
- **Lưu ý:** Asset `calories_train` chạy script từ project root; Hydra config hiện giữ `n_jobs: 1` để giới hạn tài nguyên.

### `train_params.yaml` (`config/pipelines/ml_calories/train_params.yaml`)

- **Vai trò:** Cung cấp tham số model, danh sách metrics và vị trí artifacts cho Hydra training.
- **Cách gọi trong code:** Được nạp qua `defaults` trong `hydra_config.yaml`; các interpolation `${train_params...}` tham chiếu đến đây.
- **Cây cấu trúc (Schema rút gọn):**
  ```yaml
  train_params:
    random_state: 42
    model_type: auto
    metric_names: [mean_squared_error, r2_score, root_mean_squared_error]
    artifacts:
      transformed_train_path: <path>
      transformed_val_path: <path>
      preprocessor_path: <path>
      best_model_path: <path>
      training_report_path: <path>
    mlflow:
      experiment_name: calories_pred
      tracking_uri: ${oc.env:MLFLOW_TRACKING_URI,sqlite:///mlflow.db}
  ```
- **Lưu ý:** `tracking_uri` lấy `MLFLOW_TRACKING_URI` nếu được đặt, nếu không dùng SQLite cục bộ. Asset check training đọc `model_path` và `inference_pipeline_path` từ report, kiểm tra khả năng nạp/schema/inference và áp dụng R² tối thiểu `0.50`.

## Python modules

### `definitions.py` (`src/pipelines/dagster_defs/definitions.py`)

- **Vai trò:** Nạp Dagster definitions từ thư mục definitions của project.
- **Import chuẩn:** `from src.pipelines.dagster_defs.definitions import defs`
- **Public Interface (Stub):**
  ```python
  from pathlib import Path
  import dagster as dg

  defs: dg.Definitions
  ```
- **Lưu ý:** `load_from_defs_folder` dùng `path_within_project=Path("src/pipelines/dagster_defs")`.

### `calories_assets.py` (`src/pipelines/dagster_defs/defs/calories_assets.py`)

- **Vai trò:** Khai báo external asset source, chuỗi assets, blocking asset checks, partitions, schedule/automation sensor, metadata và cảnh báo lỗi cho pipeline Calories.
- **Import chuẩn:**
  ```python
  from src.pipelines.dagster_defs.defs.calories_assets import (
      calories_automation_sensor,
      calories_external_source,
      calories_ingest,
      calories_ingest_and_drift_job,
      calories_ingest_and_drift_schedule,
      calories_package,
      calories_train,
      calories_transform,
      calories_validate,
      eval_drift,
      nutrition_ai_run_failure_email,
      validate_calories_data,
      validate_packaged_calories_bento,
      validate_trained_calories_model,
      validate_transformed_calories,
  )
  ```
- **Public Interface (Stub):**
  ```python
  from pathlib import Path
  import dagster as dg

  # 1. Constants & Definitions
  PROJECT_ROOT: Path
  RAW_DIR: Path
  VALIDATED_DIR: Path
  TRANSFORMED_DIR: Path
  MODELS_DIR: Path
  REPORTS_DIR: Path
  BENTO_HOME: Path

  INGESTION_CONFIG: Path
  VALIDATION_CONFIG: Path
  DRIFT_CONFIG: Path
  TRANSFORMATION_CONFIG: Path
  TRAINING_CONFIG: Path

  PARTITIONS: dg.DailyPartitionsDefinition
  BACKFILL_POLICY: dg.BackfillPolicy
  calories_external_source: dg.AssetSpec

  calories_ingest_and_drift_job: dg.UnresolvedAssetJobDefinition
  calories_ingest_and_drift_schedule: dg.ScheduleDefinition
  calories_automation_sensor: dg.AutomationConditionSensorDefinition

  # 2. Assets & Asset Checks
  def calories_ingest() -> dg.MaterializeResult:
      """Trích xuất và chia tập dữ liệu calories từ PostgreSQL."""
      ...

  def eval_drift() -> dg.MaterializeResult:
      """Chạy kiểm định Pandera và đánh giá drift Evidently qua data_val.py."""
      ...

  def calories_validate() -> dg.MaterializeResult:
      """Đọc báo cáo validation/drift để ghi metadata và làm điểm neo asset check."""
      ...

  def validate_calories_data() -> dg.AssetCheckResult:
      """Blocking check xác nhận Pandera PASSED (error_rate < 5%) và không vượt ngưỡng drift."""
      ...

  def calories_transform() -> dg.MaterializeResult:
      """Biến đổi các tập dữ liệu đã kiểm định và lưu preprocessor."""
      ...

  def validate_transformed_calories() -> dg.AssetCheckResult:
      """Blocking check xác nhận train/val/test.npy hữu hạn và khớp số feature của preprocessing.pkl."""
      ...

  def calories_train() -> dg.MaterializeResult:
      """Chạy huấn luyện/tối ưu Optuna HPO và ghi nhận metadata kết quả."""
      ...

  def validate_trained_calories_model() -> dg.AssetCheckResult:
      """Blocking check xác nhận artifact model R² tồn tại và đạt ngưỡng tối thiểu 0.50."""
      ...

  def calories_package() -> dg.MaterializeResult:
      """Đăng ký các inference pipelines và đóng gói BentoML service."""
      ...

  def validate_packaged_calories_bento() -> dg.AssetCheckResult:
      """Blocking check xác nhận models và bundle calories-prediction đã có trong BENTO_HOME."""
      ...

  # 3. Sensors
  def nutrition_ai_run_failure_email(
      context: dg.RunStatusSensorContext,
  ) -> dg.SkipReason | None:
      """Gửi email cảnh báo qua SMTP khi Dagster run chuyển sang trạng thái FAILURE."""
      ...
  ```
- **Lưu ý:**
  - **Partitions & Backfill:** `PARTITIONS` (`DailyPartitionsDefinition(start_date="2026-12-06", timezone="UTC")`) và `BACKFILL_POLICY` (`max_partitions_per_run=7`) được gắn đồng bộ cho cả 6 pipeline assets (`calories_ingest` đến `calories_package`). Tuy nhiên, các script nghiệp vụ bên dưới vẫn đọc toàn bảng và ghi đè vào đường dẫn tĩnh trong `Artifacts/` chứ chưa tách thư mục theo `partition_key`.
  - **Schedule, Automation & Freshness:** `calories_ingest_and_drift_schedule` chạy `calories_ingest` và `eval_drift` lúc `01:00` UTC hằng ngày. `nutrition_ai_automation_sensor` điều phối tự động các asset downstream khi `all_deps_blocking_checks_passed()` đạt: `calories_validate` và `calories_transform` chạy `eager()`, `calories_train` chạy theo cron `0 2 * * *` (UTC), `calories_package` chạy theo cron `0 3 * * *` (UTC). `FreshnessPolicy` đặt ngưỡng cảnh báo/fail là 12h/24h cho ingestion và 5 ngày/7 ngày cho training.
  - **Thực thi & Blocking Checks:** Tất cả 4 asset checks đều đặt `blocking=True` (mức `ERROR` mặc định): `eval_drift` gọi `data_val.py` để chạy cả validation lẫn drift, còn `calories_validate` đọc JSON report để ghi metadata/check; `validate_transformed_calories` nạp `preprocessing.pkl` bằng `joblib.load` và đối chiếu `get_feature_names_out()`; `validate_trained_calories_model` yêu cầu `model_path` và `inference_pipeline_path` từ report, nạp cả hai artifact, kiểm tra schema/feature count và chạy inference smoke test trước khi áp dụng ngưỡng `r2_score >= 0.50`; `validate_packaged_calories_bento` tải lại từng model từ BentoML, lặp lại schema/smoke test, xác nhận metadata khớp report và kiểm tra Bento bundle tại `BENTO_HOME`.
  - **Cảnh báo SMTP:** `nutrition_ai_run_failure_email` yêu cầu đủ `NUTRITION_ALERT_EMAIL`, `SMTP_HOST`, `SMTP_USER` và `SMTP_PASSWORD` (`SMTP_PORT` mặc định `587`); nếu thiếu biến môi trường, sensor ghi warning và trả về `SkipReason`.

### `calories_pipeline_component.py` (`src/pipelines/dagster_defs/components/calories_pipeline_component.py`)

- **Vai trò:** Component Dagster tập hợp assets Calories vào một `Definitions`.
- **Import chuẩn:** `from src.pipelines.dagster_defs.components.calories_pipeline_component import CaloriesPipelineComponent`
- **Public Interface (Stub):**
  ```python
  import dagster as dg

  class CaloriesPipelineComponent(dg.Component, dg.Model, dg.Resolvable):
      pipeline_name: str = "calories_pred"
      enable_debug: bool = False

      def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions: ...
  ```
- **Lưu ý:** Component đưa vào defs các assets ingestion, drift, validation, transformation, training và package.

## Vận hành và giới hạn hiện tại

- Assets `calories_ingest`, `calories_validate`, `calories_transform`, `calories_train` và `calories_package` phát metadata Dagster; metrics thí nghiệm chi tiết vẫn do `MLOpsTracker` ghi sang MLflow.
- Daily partition và backfill policy hiện được gắn trực tiếp cho `calories_ingest`; các downstream assets hiện không khai báo partitions.
- Freshness policies: ingestion cảnh báo sau 12 giờ và fail sau 24 giờ; training cảnh báo sau 5 ngày và fail sau 7 ngày.
- Ngưỡng drift mặc định là `0.5` trong Evidently profile; lỗi validation bị chặn khi error rate không nhỏ hơn `5%`.
- `dagster.yaml` giới hạn concurrency tối đa 2 runs. `n_jobs: 1` trong Hydra giới hạn song song HPO ở cấu hình hiện tại; cần đánh giá lại nếu tăng tải trên máy 32 GB RAM.

### Các thiếu sót cần bổ sung trong đối chiếu kiến trúc

Các mục dưới đây đã được đối chiếu với code hiện có nhưng chưa được mô tả đầy đủ như các cấu phần vận hành hoàn chỉnh:

- **Component chưa có sensor và asset source đầy đủ:** `CaloriesPipelineComponent.build_defs()` hiện đưa vào `eval_drift`, `calories_ingest`, `calories_validate`, `calories_transform`, `calories_train` và `calories_package`, nhưng chưa đưa `calories_external_source`, asset checks hoặc `nutrition_ai_run_failure_email` vào `Definitions`. Các thành phần này vẫn tồn tại trong module assets nhưng cần được khai báo rõ ràng để component build mang toàn bộ behavior của Dagster.
- **Partitions & mappings (đã thống nhất):** Sáu executable assets và bốn asset checks dùng chung `PARTITIONS`. Các cạnh giữa assets partitioned khai báo `IdentityPartitionMapping`; external source không partition dùng `AllPartitionMapping`. Lưu ý, các entrypoint ML vẫn ghi vào đường dẫn artifact tĩnh, nên Dagster lineage có partition nhưng file vật lý chưa được cô lập theo partition.
- **Phân biệt validation và drift chưa được tách rõ:** `eval_drift` chạy `data_val.py`, entrypoint này thực thi cả Pandera validation và Evidently drift evaluation; `calories_validate` sau đó chỉ đọc report để tạo metadata và blocking check. Tài liệu luồng hiện nên gọi tên bước gốc là “đánh giá dữ liệu” thay vì mô tả `calories_validate` như bước trực tiếp chạy validation.
- **Gating model theo report (đã bổ sung):** `validate_trained_calories_model` yêu cầu đường dẫn model và inference pipeline của metric R² trong report, kiểm tra artifact load được, schema/feature count khớp, smoke-test được và đạt `r2_score >= 0.50`; không còn fallback tên file cố định.
- **Package blocking check (đã bổ sung):** `validate_packaged_calories_bento` tải lại các model registration, chạy schema/smoke test, kiểm tra metadata khớp `run_id`, metric và hai đường dẫn artifact từ report, đồng thời xác nhận Bento bundle tồn tại.
- **Docker Compose chưa cài đủ ML runtime:** service `dagster` trong `infra/docker-compose.yml` mới chạy `pip install -e /workspace dagster dagster-webserver`. Nhiều asset gọi pandas, Evidently, Pandera, MLflow, Optuna, XGBoost, BentoML, v.v. nên image chưa chắc có đủ dependency. Compose cần cài project ML extras hoặc build Dockerfile cài `requirements/base.txt` và `requirements/ml.txt`.
- **Compose chưa nạp biến môi trường ứng dụng:** service Dagster chưa cấu hình `env_file: ../.env`, nên trong container có thể thiếu PostgreSQL credentials, `MLFLOW_TRACKING_URI`, SMTP alert và các biến cấu hình liên quan. Chỉ database service hiện nạp `.env`; cần truyền env-file cho service Dagster hoặc khai báo các biến cần thiết theo cách secret-safe.
- **Cấu hình Dagster instance chưa được mount đúng:** `DAGSTER_HOME=/dagster` được đặt trong container, nhưng `dagster.yaml` từ repository chưa được mount/copy vào `/dagster/dagster.yaml`. `dagster_home` hiện chủ yếu là persistent volume, nên cần mount file cấu hình hoặc copy nó vào DAGSTER_HOME để đảm bảo queued run coordinator và log config thực sự có hiệu lực.
- **Metadata storage chưa được khai báo:** `dagster.yaml` mới cấu hình run coordinator và log; compose chưa cấu hình Dagster PostgreSQL run storage/event log storage/schedule storage. Hiện Dagster có thể dùng SQLite hoặc state mặc định trong volume; nếu triển khai lâu dài hoặc nhiều container, cần bổ sung `storage:` trỏ tới PostgreSQL đã có.
- **Đường dẫn Evidently không portable:** `evidently_profile.yaml` chứa đường dẫn tuyệt đối Windows `D:/NutritionAI_V1/...`; asset chạy trong compose container Linux hoặc máy khác sẽ không phân giải được các đường dẫn này. Cần chuyển `reference_data`, `current_data` và `report_dir` sang đường dẫn tương đối hoặc resolver theo `PROJECT_ROOT`.
- **Một số tên artifact có thể sai khi packaging:** asset package mô tả một BentoML bundle, trong khi script thực sự đăng ký ba inference pipelines và build service bằng bentofile; tài liệu cần ghi rõ package gồm cả BentoML model store và bento bundle.
- **Vai trò DVC chưa được tách với Dagster:** repo đồng thời có `dvc.yaml` và Dagster assets, nhưng hai hệ thống chưa được khai báo như một trách nhiệm duy nhất. Dagster asset entrypoint có thể chạy lại pipeline; DVC stage dùng cùng artifacts nhưng không tự được Dagster gọi. Cần xác định: Dagster là scheduler/runtime, DVC là versioning/reproducibility; tránh chạy cả hai theo hai lịch độc lập nếu không có mục đích tách biệt.
- **Dependencies ML chưa có trong DVC/Dagster đầy đủ:** `dvc.yaml` chưa theo dõi tất cả dependency runtime của một số bước, ví dụ `search_space.py`, `mlflow_tracker.py`, và một số helper trong training; Dagster cũng chưa khai báo code-version materialization hoặc source hash cho artifact. Cần bổ sung dependency/repo version vào run metadata để tái lập và truy vết tốt hơn.
- **Không có cấu hình resource limits cho ML workload:** Compose chưa giới hạn CPU/RAM hoặc cài GPU runtime; estimator có thể chạy nhiều thread dù Hydra HPO đã đặt `n_jobs: 1`. Nếu train trong container, cần đặt công cụ/thread limits, CPU/memory reservation và đánh giá lại `n_jobs` để tránh cạnh tranh tài nguyên.
- **Không có lịch riêng cho ingest và validation trong code:** tài liệu đã ghi training cron `0 2 * * *` và package cron `0 3 * * *`, nhưng ingest/validation/transform chủ yếu chạy qua eager/automation dependency. Cần bổ sung lịch hoặc sensor rõ ràng cho nguồn dữ liệu nếu ingestion không chỉ được chạy thủ công/backfill.
- **Email sensor chỉ được load nếu nằm trong Definitions:** `nutrition_ai_run_failure_email` cần được nạp qua defs/component hoặc code location; `DagsterDefinition` hiện không nhìn thấy nó nếu chỉ quét assets mà không export sensor. Compose cũng chưa cấu hình SMTP environment.
- **Workspace state chưa được chuẩn hóa:** một số tài liệu hoặc config cũ còn nhắc path/schema file không còn tồn tại hoặc tên stage/asset khác code, ví dụ `eval_drift.py` trong cây tài liệu cũ. Cần đối chiếu tài liệu này trước khi bổ sung, tránh hai tên luồng khác nhau cho cùng một asset.

### Thay đổi ưu tiên để đạt vận hành đầy đủ

1. Dựng đầy đủ `Definitions`: asset source, assets, asset checks, sensor và schedule/automation.
2. Cài ML dependencies và truyền `.env`/DAGSTER_HOME configuration cho service Dagster container.
3. Chuẩn hóa đường dẫn tương đối và biến môi trường trong Evidently, MLflow, PostgreSQL và BentoML.
4. Đã thống nhất partition contract cho assets, checks và mappings; vẫn cần quyết định cách cô lập artifact vật lý theo partition trước khi dùng backfill cho dữ liệu production.
5. Đã thêm check/package check và metadata model path, inference path, `run_id` từ training report; không dựa vào tên file model cố định.
6. Bổ sung Dagster PostgreSQL storage và resource limits khi triển khai ngoài môi trường local.

## Các cập nhật để tích hợp và vận hành thành công

Phần này ghi lại các sửa đổi đã thực hiện sau khi chạy Dagster với report/artifact thật. Các mô tả cấu hình và luồng pipeline ở trên vẫn được giữ nguyên; các ghi chú dưới đây bổ sung hành vi hiện tại của code.

### Tương thích format report Evidently

- Report drift thực tế có thể biểu diễn metric trong `metric_name` và payload trong `value`, thay vì cặp `metric` và `result`.
- Hàm `_get_drift_status()` trong `calories_assets.py` đọc ngưỡng từ `evidently_profile.yaml`, sau đó dùng lại `get_dataset_drift_status()` của `data_val.py`. Hàm dùng parser chung để chấp nhận các dạng report mà Evidently hiện tại tạo ra, tránh coi report hợp lệ là thiếu drift metric.
- `validate_calories_data` xác nhận `status: PASSED` cho cả `train`, `val`, `test`, tỷ lệ lỗi tổng hợp nhỏ hơn `5%`, có drift share, và `dataset_drift` không vượt ngưỡng profile. Check được khai báo `blocking=True`, nên lỗi sẽ chặn downstream transformation.

### Tương thích preprocessor và số lượng feature

- `CaloriesDataTransformation` lưu `preprocessing.pkl` bằng `joblib.dump`; asset check dùng `joblib.load`, không dùng `pickle.load`.
- Check lấy số feature sau preprocessing bằng `len(preprocessor.get_feature_names_out())`. Không dùng `n_features_in_` vì giá trị đó là số cột đầu vào trước one-hot encoding, không phải số cột của `.npy` sau transform.
- Check vẫn yêu cầu cả `train.npy`, `val.npy`, `test.npy` tồn tại, có dữ liệu 2D, toàn giá trị hữu hạn và có đúng số feature sau preprocessing cộng một cột target.

### Tương thích training report và blocking model gate

- `model_train.py` ghi metric tối ưu vào `metric_results.r2_score.best_score`; check đọc trường này trước, đồng thời hỗ trợ tên trường `validation_r2_score` và `r2_score` để tương thích các report cũ.
- `calories_train` đưa `run_id`, điểm metric và các đường dẫn model/inference pipeline đã phân giải từ report vào Dagster materialization metadata.
- `validate_trained_calories_model` yêu cầu cả hai artifact được liệt kê trong report, nạp wrapper và sklearn pipeline, đối chiếu feature count với `data.feature_count`, rồi chạy dự đoán một dòng để kiểm tra schema/inference. Chỉ khi kiểm tra này thành công và R² đạt tối thiểu `0.50` thì Dagster mới chạy `calories_package`.
- `model_register.py` dùng cùng validator trước khi lưu model vào BentoML và ghi `training_run_id`, metric, model path cùng inference pipeline path vào model metadata. Package check tải lại model từ BentoML, chạy lại validator, chỉ chấp nhận registration khớp report hiện tại và xác nhận Bento bundle tồn tại.

### Dagster API và code location

- `definitions.py` nạp defs folder bằng `dg.load_from_defs_folder(path_within_project=Path("src/pipelines/dagster_defs"))`. Không truyền `project_root` cùng `path_within_project` vì Dagster hiện tại báo lỗi nếu dùng đồng thời.
- `FreshnessPolicy.time_window` sử dụng `fail_window`/`warn_window` kiểu `timedelta`. Các asset checks dùng `blocking=True`; Dagster mặc định severity là `ERROR`, do đó không truyền `severity` vào decorator.
- `pyproject.toml` khai báo `code_location_name = "src.pipelines.dagster_defs.definitions"` để tên code location khớp module definitions.
- Code location đã được xác minh bằng lệnh tương thích Dagster:

  ```powershell
  python -m dagster definitions validate -m src.pipelines.dagster_defs.definitions -d .
  ```

  Kết quả kiểm tra gần nhất: `Validation successful` và `All code locations passed validation`.

### CPU và concurrency

- `max_concurrent_runs: 2` trong `dagster.yaml` giới hạn số Dagster runs đồng thời; nó không phải giới hạn số CPU threads trên mỗi run.
- HPO chạy với `training.n_jobs: 1` trong `hydra_config.yaml`. Tuy vậy, một số estimator trong `ModelFactory` (RandomForest và XGBoost) mặc định `n_jobs=-1`, nên có thể dùng nhiều lõi CPU trong một trial. Compose hiện không cấu hình quota CPU cho service Dagster.

## Cập nhật hoàn thiện Definitions cho `calories_pred`

Phần này bổ sung trạng thái triển khai hiện tại, giữ nguyên các ghi chú và thông tin lịch sử phía trên.

### Definitions và lineage

- `CaloriesPipelineComponent.build_defs()` đăng ký asset source, toàn bộ assets, bốn asset checks, automation sensor, sensor cảnh báo, job và schedule; `definitions.py` tiếp tục nạp component qua `dg.load_from_defs_folder`.
- `calories_external_source` hiện là `AssetSpec` external, mô tả PostgreSQL `raw.calories` cùng `config/datasets/calories.yaml` và các YAML pipeline. Đây là nguồn lineage, không phải một bước thực thi query.
- Thứ tự assets là `calories_external_source` → `calories_ingest` → `eval_drift` → `calories_validate` → `calories_transform` → `calories_train` → `calories_package`. Mọi asset thuộc group `tabular_ml`.
- `calories_ingest` gọi `CaloriesDataIngestion`, kiểm tra bốn CSV (`current_data.csv`, `train.csv`, `val.csv`, `test.csv`) và report ingestion. Asset ghi số dòng, đường dẫn và report thành metadata.
- `eval_drift` gọi trực tiếp entrypoint `data_val.py`; metadata gồm hai report Pandera/Evidently, trạng thái drift, ngưỡng và lỗi theo split. `calories_validate` đọc các report này để ghi metadata tổng hợp, không chạy lại validation.
- `calories_transform`, `calories_train` và `calories_package` gọi lại các entrypoint `data_trans.py`, `model_train.py` và `model_package.py`. Dagster chỉ bổ sung lineage, metadata và quality gates; MLflow vẫn được quản lý bởi các entrypoint/MLOpsTracker hiện có.

### Quality gates, automation và cảnh báo

- Các checks blocking (severity mặc định `ERROR`) là `validate_calories_data`, `validate_transformed_calories`, `validate_trained_calories_model` và `validate_packaged_calories_bento`. Metadata ghi tỷ lệ lỗi Pandera/drift, shape `.npy` và số feature, R², đường dẫn artifact, model tags và Bento tags.
- Mọi executable asset trong graph dùng `DailyPartitionsDefinition(start_date="2026-12-06", timezone="UTC")`; backfill chạy nhiều run, tối đa 7 partitions/run. `calories_external_source` là external source không partition.
- `calories_validate`, `calories_transform`, `calories_train` và `calories_package` chỉ được tự động materialize khi điều kiện automation tương ứng kích hoạt và các blocking checks ở upstream đã pass. `nutrition_ai_automation_sensor` được đăng ký với trạng thái mặc định `RUNNING`; training dùng cron `0 2 * * *`, package dùng `0 3 * * *` (UTC).
- `calories_ingest_and_drift_schedule` dùng partitioned asset job và tạo partition run hằng ngày lúc `0 1 * * *` UTC; schedule mặc định `RUNNING`. Các entrypoint hiện vẫn ghi vào cùng các đường dẫn CSV/report/model cố định, nên các partition được lưu lineage riêng trong Dagster nhưng artifact trên filesystem có thể bị partition mới ghi đè.
- Freshness policies vẫn là ingest cảnh báo sau 12 giờ/fail sau 24 giờ, training cảnh báo sau 5 ngày/fail sau 7 ngày.
- `nutrition_ai_run_failure_email` được đăng ký với trạng thái mặc định `RUNNING` và gửi email khi run thất bại. Thiếu `NUTRITION_ALERT_EMAIL`, `SMTP_HOST`, `SMTP_USER` hoặc `SMTP_PASSWORD` thì sensor ghi warning và trả `SkipReason`; `SMTP_PORT` mặc định `587`. Blocking check thất bại làm run thất bại và đi qua sensor này.
- Dagster automation cần daemon/sensor evaluation đang hoạt động để lịch và declarative automation được thực thi; đăng ký trong Definitions không tự khởi chạy daemon.

### Hoàn thiện gate Pandera và giới hạn cần biết

- `data_ingestion.yaml` không còn loại `User_ID`: `MlCaloriesTrainingSchema` yêu cầu cột này và `MlCaloriesDataTransformation` mới loại ID tại bước feature transformation.
- `data_val.py` tiếp tục là entrypoint nghiệp vụ. Nó kiểm định `train`/`val`/`test` bằng `MlCaloriesTrainingSchema`, đồng thời kiểm định `current_data.csv` sau khi bỏ các cột chỉ thuộc training schema bằng `MlCaloriesInputSchema`; kết quả inference được thêm vào `validation_report.json` và ghi nhận lên MLflow.
- `validate_calories_data` yêu cầu cả training splits lẫn inference validation thành công, error rate tổng hợp nhỏ hơn `5%`, có drift share và không vượt ngưỡng profile.
- `dvc.yaml` đã khai báo `Artifacts/data/ml_calories/raw` là output của stage `calories_ingest`, và stage validation có dependency tường minh tới `current_data.csv` cho inference schema. Dagster ghi dữ liệu vào cùng đường dẫn nhưng không tự gọi `dvc repro` hoặc `dvc push`. Trong entrypoint hiện tại, `feature_store.dvc_tracked` được ghi vào ingestion report nhưng không điều khiển việc chạy DVC.
- Lệnh `dg list defs --json` liệt kê thành công source, 6 executable assets, 4 checks, schedule và sensor. `python -m dagster definitions validate -m src.pipelines.dagster_defs.definitions -d .` cũng xác nhận code location hợp lệ.
- `dg check defs` hiện chưa chạy được trong project layout này: Dagster CLI tìm module root trong `src/src/...` và báo không tìm thấy `src.pipelines.dagster_defs`; đây là giới hạn cấu hình/layout của CLI, không phải lỗi load definitions. Dùng lệnh `python -m dagster definitions validate ...` nêu trên để xác thực code location.
- Unit tests mới cho inference schema bao phủ trường hợp dữ liệu hợp lệ và trường hợp lỗi được ghi report trước khi pipeline dừng. Chưa chạy toàn pipeline vì cần truy cập PostgreSQL và thực thi HPO/package.

### Cập nhật xác thực `dg check defs`

- Cấu hình Dagster project trước đó dùng `root_module = "src.pipelines.dagster_defs"`, khiến `dg check defs` tìm nhầm module dưới `src/src/`. Đã đổi `root_module`, `defs_module` và `code_location_target_module` sang đường dẫn module tính từ source root (`pipelines...`).
- `definitions.py` truyền đường dẫn tuyệt đối đến thư mục Definitions dựa trên `__file__`, nên loader không phụ thuộc working directory mà `dg` sử dụng.
- Xác thực hiện tại: `dg check defs` báo `All component YAML validated successfully` và `All definitions loaded successfully`. Lệnh validate Python tương thích với module path mới là `python -m dagster definitions validate -m pipelines.dagster_defs.definitions -d src`.
- `workspace.yaml` cũng dùng module path `pipelines.dagster_defs.definitions` với `working_directory: src` để giữ `dagster dev` tương thích với source layout. Để chạy `dg list defs` trực tiếp, chuyển working directory sang `src` trước; `dg` mặc định nạp module từ thư mục hiện tại.
