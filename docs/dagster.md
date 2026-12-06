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

## Khởi chạy và kiểm tra

Từ thư mục gốc repository, trong môi trường Python đã cài dependencies:

```powershell
dg check defs
dg list defs
dg list component-tree
dg dev
```

Các lệnh `dg` yêu cầu Dagster project CLI (`dg`) có trong môi trường. `dg dev` chạy local UI; để bật `DAGSTER_HOME`, đặt biến môi trường trỏ tới thư mục lưu trữ bền vững trước khi chạy. Trong trường hợp môi trường chỉ cung cấp CLI Dagster cũ, có thể kiểm tra code location bằng:

```powershell
python -m dagster definitions validate -m src.pipelines.dagster_defs.definitions -d .
```

Chạy Docker Compose từ repository root:

```powershell
docker compose -f infra/docker-compose.yml up
```

Compose mở Dagster UI tại `http://localhost:3000`, mount repository vào `/workspace`, mount volume `dagster_home` vào `/dagster`, và đợi PostgreSQL healthy. File `.env` phải cung cấp cấu hình PostgreSQL cho service database. Không đặt credentials SMTP trực tiếp trong YAML.

## YAML

### `dagster.yaml` (`dagster.yaml`)

- **Vai trò:** Cấu hình Dagster instance, giới hạn concurrency, gom Python logs và bật freshness.
- **Cách gọi trong code:** Dagster tự nạp file từ `DAGSTER_HOME`; khi dùng CLI tại repository root, file này cũng được tìm trong thư mục làm việc.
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
- **Lưu ý:** `tracking_uri` lấy `MLFLOW_TRACKING_URI` nếu được đặt, nếu không dùng SQLite cục bộ. Asset check training hiện kiểm tra R² tối thiểu `0.50` và artifact model có tên `best_model_r2_score*.pkl`.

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

- **Vai trò:** Khai báo assets, asset checks, partitions, automation, metadata và cảnh báo cho Calories.
- **Import chuẩn:** `from src.pipelines.dagster_defs.defs.calories_assets import calories_ingest, calories_validate, calories_transform, calories_train, calories_package, eval_drift`
- **Public Interface (Stub):**
  ```python
  import dagster as dg

  PARTITIONS: dg.DailyPartitionsDefinition
  BACKFILL_POLICY: dg.BackfillPolicy

  def calories_external_source(context: dg.AssetExecutionContext) -> dg.MaterializeResult: ...
  def calories_ingest(context: dg.AssetExecutionContext) -> dg.MaterializeResult: ...
  def eval_drift() -> dg.MaterializeResult: ...
  def calories_validate() -> dg.MaterializeResult: ...
  def validate_calories_data() -> dg.AssetCheckResult: ...
  def calories_transform() -> dg.MaterializeResult: ...
  def validate_transformed_calories() -> dg.AssetCheckResult: ...
  def calories_train() -> dg.MaterializeResult: ...
  def validate_trained_calories_model() -> dg.AssetCheckResult: ...
  def calories_package() -> dg.MaterializeResult: ...
  def nutrition_ai_run_failure_email(
      context: dg.RunStatusSensorContext,
  ) -> dg.SkipReason: ...
  ```
- **Lưu ý:** Ingestion được partition theo ngày từ `2024-01-01` và backfill tối đa 7 partitions/run. Training chạy cron `0 2 * * *`, package chạy `0 3 * * *` (UTC). Transform chạy eager khi dependency/check đạt; validation cũng khai báo eager. Các checks đều `blocking=True`; ngưỡng R² tối thiểu hiện là `0.50`.
- **Lưu ý:** Các asset gọi entrypoint nghiệp vụ hiện có và ghi artifacts vào `Artifacts/`. Asset `eval_drift` gọi `data_val.py`, vì vậy bước đó thực thi cả validation lẫn drift evaluation; `calories_validate` đọc report để ghi metadata/check, không chạy lại validation.
- **Lưu ý:** Email alert chỉ gửi khi có `NUTRITION_ALERT_EMAIL`, `SMTP_HOST`, `SMTP_USER`, `SMTP_PASSWORD`; `SMTP_PORT` mặc định `587`. Nếu chưa cấu hình, sensor ghi warning và bỏ qua email.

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
- **Phạm vi asset partition chưa đồng nhất:** `DailyPartitionsDefinition` và `BackfillPolicy` chỉ gắn với `calories_ingest`; các asset downstream không có partition definition. Nếu chạy backfill ingestion theo nhiều partition nhưng downstream không propagate partition key, artifact toàn pipeline có thể bị ghi trùng hoặc ghi đè thay vì được phân biệt theo từng partition. Cần quyết định: propagate cùng partition cho toàn bộ graph hoặc giữ ingestion thành một nguồn không partition và xóa backfill partition nếu dữ liệu không thực sự thời gian.
- **Phân biệt validation và drift chưa được tách rõ:** `eval_drift` chạy `data_val.py`, entrypoint này thực thi cả Pandera validation và Evidently drift evaluation; `calories_validate` sau đó chỉ đọc report để tạo metadata và blocking check. Tài liệu luồng hiện nên gọi tên bước gốc là “đánh giá dữ liệu” thay vì mô tả `calories_validate` như bước trực tiếp chạy validation.
- **Gating model chưa hoàn toàn dựa trên report:** `validate_trained_calories_model` kiểm tra hai tên R² model cố định, trong khi `model_train.py` đã ghi `model_path` và `inference_pipeline_path` theo từng metric trong `training_report.json`. Check nên ưu tiên đọc đường dẫn R² từ report rồi mới hỗ trợ các tên model cố định để tương thích ngược.
- **Packaging chưa có blocking check riêng:** `calories_package` không khai báo asset check để xác nhận Bento/service đã được đăng ký và build thành công. Sau `model_package.py`, asset chỉ ghi `bentoml_home` mà không kiểm tra service bundle hoặc model store; cần bổ sung check xác thực artifact/output trước khi coi package là hoàn tất.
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
4. Quyết định partition contract cho toàn graph; nếu dữ liệu không partition thì bỏ partition/backfill khỏi ingestion thay vì để downstream artifact không tương thích.
5. Thêm check/package check và metadata model path từ training report thay vì tên file cố định.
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
- `calories_train` cũng lấy `best_score` để đưa R² vào Dagster materialization metadata.
- `validate_trained_calories_model` kiểm tra model artifact R² và ngưỡng tối thiểu `0.50`; check không đạt thì Dagster không chạy `calories_package`.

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
