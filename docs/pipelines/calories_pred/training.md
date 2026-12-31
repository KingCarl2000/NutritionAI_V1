# Calories Prediction — Model Training

Tài liệu mô tả stage `calories_train` theo khung YAML/Python trong `docs/prompt_md.md`, dựa trên code và cấu hình hiện tại. Tập trung vào luồng dữ liệu, tuning bằng Optuna, artifacts, logging và contract với bước package.

## Tổng quan pipeline

```text
Artifacts/data/ml_calories/transformed/
  ├── train.npy ─┐
  ├── val.npy   ─┼─> tách features/target từ cột cuối
  └── preprocessing.pkl
       |
       v
Kiểm tra shape/finite + số feature so với preprocessor
       |
       v
Optuna HPO theo từng metric (ModelTrainer -> ModelFactory)
       |
       +--> best_model_<metric>.pkl
       +--> best_model_<metric>_pipeline.pkl
       +--> MLflow model + signature/input example
       +--> training_report.json
```

- **Entrypoint:** `python src/pipelines/ml_pipelines/calories_pred/model_train.py`; Hydra gọi `run_training(cfg)`.
- **Đầu vào DVC:** `train.npy`, `val.npy`, `preprocessing.pkl`, transformation report. `test.npy` không được đọc trong stage này.
- **Hợp đồng `.npy`:** mảng 2D hữu hạn, tối thiểu hai cột; cột cuối là target `Calories`, các cột trước là features đã biến đổi. Feature count phải khớp với `preprocessing.pkl`.
- **Tuning:** cấu hình mặc định chọn ba metric — MSE, R², RMSE. Mỗi metric có Optuna study riêng; hướng minimize/maximize lấy từ định nghĩa metric trong `model_train.py`.
- **Đầu ra:** thư mục `Artifacts/data/ml_calories/models`; DVC metric `Artifacts/reports/ml_calories/training/training_report.json` với `cache: false`.
- **Downstream:** `calories_package` tiêu thụ các file `best_model_<metric>_pipeline.pkl`; pipeline sklearn bao gồm preprocessor và estimator để inference nhận raw feature columns.

Với hơn một metric, mỗi metric tạo một bộ wrapper model và inference pipeline riêng. Tên model đầu ra dùng hậu tố metric, ví dụ `best_model_mean_squared_error.pkl` và `best_model_mean_squared_error_pipeline.pkl`. Tên `best_model.pkl` chỉ giữ nguyên khi chỉ chạy một metric.

## DVC stage `calories_train`

`dvc.yaml` khai báo lệnh training, artifacts đầu vào, hai YAML config, thư mục output models và training report metric. Script `src/scripts/setup_dvc_stages.sh` cũng tạo stage này nhưng danh sách dependencies hiện không giống `dvc.yaml`: script có thêm `dvc_handler.py`, `mlflow_tracker.py`, `exception.py`; trong khi `model_train.py` import trực tiếp `mlflow_tracker.py` nhưng dependency này hiện thiếu trong stage ở `dvc.yaml`.

`dvc repro calories_train` chạy riêng training stage; `dvc repro calories_package` chạy downstream pipeline theo dependencies trong DVC.

## YAML

### `hydra_config.yaml` (`config/pipelines/ml_calories/hydra_config.yaml`)

- **Vai trò:** Cấu hình Hydra cho entrypoint, ánh xạ train params, Optuna storage và thư mục chạy/logging.
- **Cách gọi trong code:** Decorator `@hydra.main(config_path="../../../../config/pipelines/ml_calories", config_name="hydra_config")` trên `main(cfg)`.
- **Cây cấu trúc (Schema rút gọn):**
  ```yaml
  defaults:
    - _self_
    - train_params
    - override hydra/launcher: joblib

  task:
    pipeline_name: calories_prediction
    debug: false
    seed: 42

  training:
    experiment_name: ${train_params.mlflow.experiment_name}
    tracking_uri: ${train_params.mlflow.tracking_uri}
    direction: ${train_params.direction}
    metric_name: ${train_params.metric_name}
    metric_names: ${train_params.metric_names}
    n_trials: 20
    n_jobs: -1
    model_name: ${train_params.model_type}
    seed: ${task.seed}

  optuna:
    study_name: calories_regression
    storage: sqlite:///Artifacts/optuna/calories.db

  hydra:
    mode: RUN
    run:
      dir: Artifacts/runs/ml_calories/${now:%Y-%m-%d}/${now:%H-%M-%S}
    sweep:
      dir: Artifacts/runs/ml_calories/multirun/${now:%Y-%m-%d}/${now:%H-%M-%S}
    launcher:
      _target_: hydra_plugins.hydra_joblib_launcher.joblib_launcher.JoblibLauncher
      n_jobs: -1
  ```
- **Lưu ý:** `training.n_jobs: -1` được truyền vào `Optuna Study.optimize`; `hydra.launcher.n_jobs` thuộc launcher Hydra và không phải nguồn `n_jobs` của Optuna. Cấu hình chạy hiện là `mode: RUN`, không phải Hydra multirun. `optuna.storage` là SQLite study storage; đường dẫn tương đối được code chuẩn hóa từ `PROJECT_ROOT` và thư mục cha được tạo nếu cần.

### `train_params.yaml` (`config/pipelines/ml_calories/train_params.yaml`)

- **Vai trò:** Tham số model/metric, artifact paths và MLflow settings được merge vào Hydra config dưới `train_params`.
- **Cách gọi trong code:** `hydra_config.yaml` nạp group `train_params`; `run_training()` đọc `cfg.train_params.artifacts` và các interpolation ở `cfg.training`.
- **Cây cấu trúc (Schema rút gọn):**
  ```yaml
  train_params:
    random_state: 42
    batch_size: 32
    learning_rate: 0.001
    n_estimators: 200
    max_depth: 6
    model_type: auto
    metric_name: auto
    metric_names: [mean_squared_error, r2_score, root_mean_squared_error]
    direction: auto
    artifacts:
      transformed_train_path: Artifacts/data/ml_calories/transformed/train.npy
      transformed_val_path: Artifacts/data/ml_calories/transformed/val.npy
      preprocessor_path: Artifacts/data/ml_calories/transformed/preprocessing.pkl
      training_output_dir: Artifacts/data/ml_calories/models
      best_model_path: Artifacts/data/ml_calories/models/best_model.pkl
      training_report_path: Artifacts/reports/ml_calories/training/training_report.json
    mlflow:
      experiment_name: calories_pred
      run_name: calories_training
      tracking_uri: ${oc.env:MLFLOW_TRACKING_URI,https://dagshub.com/KingCarl2000/NutritionAI_V1.mlflow}
      log_params: true
      log_metrics: true
      register_model: true
  ```
- **Lưu ý:** Các key `random_state`, `batch_size`, `learning_rate`, `n_estimators`, `max_depth`, `artifacts.training_output_dir`, `mlflow.run_name`, `log_params`, `log_metrics`, `register_model` hiện không được code đọc theo đúng vị trí này. `model_train.py` dùng `task.seed` (qua `training.seed`) cho Optuna sampler; run name dùng `cfg.training.run_name` hoặc fallback `"calories_training"`. `MLFLOW_TRACKING_URI` tùy chọn; mặc định là DagsHub, không phải SQLite.

## Python modules

### `model_train.py` (`src/pipelines/ml_pipelines/calories_pred/model_train.py`)

- **Vai trò:** Hydra entrypoint kiểm tra arrays/preprocessor, chạy tuning theo metric, lưu model pipelines và training report.
- **Import chuẩn:**
  ```python
  from src.pipelines.ml_pipelines.calories_pred.model_train import (
      run_training,
      main,
      METRICS,
  )
  ```
- **Public Interface (Stub):**
  ```python
  PROJECT_ROOT: Path
  CONFIG_PATH: str
  METRICS: Dict[str, Tuple[Callable[[Any, Any], float], str]]

  def run_training(cfg: DictConfig) -> Dict[str, Any]: ...
  def main(cfg: DictConfig) -> None: ...
  ```
- **Lưu ý:** Metrics hỗ trợ `mean_squared_error`, `root_mean_squared_error`, `root_mean_squared_log_error` (minimize) và `r2_score` (maximize). `metric_name` là `auto` thì chạy `metric_names`; tên phải hợp lệ và không trùng. Trước tuning, code nạp `train.npy`/`val.npy` với `allow_pickle=False`, kiểm tra finite values và feature count. Chỉ validation được dùng để chọn trial; test không tham gia.

### `model_trainer.py` (`utils/ml_utils/model/model_trainer.py`)

- **Vai trò:** Điều phối Optuna study, nested MLflow runs, chọn trial tốt nhất và lưu wrapper model.
- **Import chuẩn:**
  ```python
  from utils.ml_utils.model.model_trainer import ModelTrainer
  ```
- **Public Interface (Stub):**
  ```python
  class ModelTrainer:
      def __init__(
          self,
          experiment_name: str,
          direction: str = "maximize",
          eval_metric_fn: Optional[Callable[[Any, Any], float]] = None,
          pruner: Optional[optuna.pruners.BasePruner] = None,
          tracking_uri: Optional[str] = None,
          seed: int = 42,
          metric_name: Optional[str] = None,
          storage: Optional[Any] = None,
      ) -> None: ...

      def optimize_and_train(
          self,
          X_train: Any,
          y_train: Any,
          X_val: Any,
          y_val: Any,
          n_trials: int = 50,
          study_name: Optional[str] = None,
          timeout: Optional[float] = None,
          n_jobs: int = 1,
          model_name: Optional[str] = None,
          model_output_path: Optional[str | Path] = None,
          show_progress_bar: bool = False,
      ) -> Tuple[BaseModelWrapper, Dict[str, Any], float]: ...

      def save_best_model(self, file_path: str | Path) -> None: ...
  ```
- **Lưu ý:** Dùng `TPESampler(seed=seed)` và mặc định `MedianPruner`. Với `study_name` có giá trị, study được tạo bằng `load_if_exists=True`, nên các lần chạy dùng lại study và thêm trials vào storage. Không có trial hoàn thành thì raise `RuntimeError`.

### `model_factory.py` (`utils/ml_utils/model/model_factory.py`)

- **Vai trò:** Định nghĩa regression estimators, search space Optuna và wrapper API fit/predict/save/load.
- **Import chuẩn:**
  ```python
  from utils.ml_utils.model.model_factory import BaseModelWrapper, ModelFactory
  ```
- **Public Interface (Stub):**
  ```python
  class BaseModelWrapper:
      def __init__(
          self,
          estimator: Any,
          model_name: str,
          pruning_metric: str = "rmse",
      ) -> None: ...

      def fit(
          self,
          X: Any,
          y: Any,
          X_val: Optional[Any] = None,
          y_val: Optional[Any] = None,
          trial: Optional[Trial] = None,
          **fit_params: Any,
      ) -> BaseModelWrapper: ...

      def predict(self, X: Any) -> Any: ...
      def predict_proba(self, X: Any) -> Any: ...
      def save(self, path: str | Path) -> None: ...

      @classmethod
      def load(cls, path: str | Path) -> BaseModelWrapper: ...

  class ModelFactory:
      @staticmethod
      def suggest_hyperparameters(
          trial: BaseTrial,
          model_name: Optional[str] = None,
      ) -> Dict[str, Any]: ...

      @staticmethod
      def create_model(
          model_name: str,
          params: Optional[Dict[str, Any]] = None,
      ) -> BaseModelWrapper: ...

      @staticmethod
      def create_model_from_trial(
          trial: BaseTrial,
          model_name: Optional[str] = None,
      ) -> Tuple[BaseModelWrapper, str]: ...
  ```
- **Lưu ý:** Model types hiện gồm Ridge, Random Forest, Gradient Boosting và XGBoost; alias không hỗ trợ sẽ raise `ValueError`. Với XGBoost, pruning callback báo metric `rmse` theo từng iteration dù study có thể tối ưu metric khác; đặc biệt khi maximize R², metric pruning có hướng trái ngược với objective.

### `search_space.py` (`src/pipelines/ml_pipelines/calories_pred/search_space.py`)

- **Vai trò:** Chứa một search space Optuna khác cho model type/batch size và một số hyperparameters.
- **Import chuẩn:**
  ```python
  from src.pipelines.ml_pipelines.calories_pred.search_space import get_search_space
  ```
- **Public Interface (Stub):**
  ```python
  def get_search_space(trial) -> Dict[str, object]: ...
  ```
- **Lưu ý:** File này không được `model_train.py`, `ModelTrainer` hoặc `ModelFactory` gọi; `hydra_config.yaml` hiện không khai báo `custom_search_space`. Search space đang chạy thực tế nằm trong `ModelFactory.suggest_hyperparameters()`. File này cũng không được khai báo trong `calories_train.deps`.

### `mlflow_tracker.py` (`src/nutrition_core/logging/mlflow_tracker.py`)

- **Vai trò:** Cấu hình MLflow và log model với signature, input example cùng dependencies.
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

      def log_model(
          self,
          model: Any,
          artifact_path: str = "model",
          framework: str = "sklearn",
          signature: Any = None,
          input_example: Any = None,
          model_name: Optional[str] = None,
      ): ...
  ```
- **Lưu ý:** `model_train.py` gọi `log_model()` cho từng metric, truyền sklearn `Pipeline`, input example/signature và tên `calories_<metric>`. `mlflow_tracker.py` được import trực tiếp nhưng hiện thiếu trong `dvc.yaml` dependencies; script `setup_dvc_stages.sh` có khai báo.

### `logger.py` (`src/nutrition_core/logging/logger.py`)

- **Vai trò:** Cung cấp logger chung cho entrypoint training.
- **Import chuẩn:**
  ```python
  from src.nutrition_core.logging.logger import logger
  ```
- **Public Interface (Stub):**
  ```python
  logger: logging.Logger
  ```
- **Lưu ý:** Import module khởi tạo log handlers và thư mục log theo ngày dưới `logs/`; Hydra cũng cấu hình console/file logging riêng cho job.

## Các điểm cần cải thiện / xác minh

1. **Đồng bộ DVC stage:** thêm `src/nutrition_core/logging/mlflow_tracker.py` vào `dvc.yaml` vì training import trực tiếp; thống nhất dependencies giữa `dvc.yaml` và `setup_dvc_stages.sh`. Loại `dvc_handler.py`/`exception.py` khỏi script nếu không có dependency gián tiếp cần theo dõi.
2. **Dọn hoặc nối các tham số chưa dùng:** `random_state`, `batch_size`, `learning_rate`, `n_estimators`, `max_depth`, `training_output_dir`, `mlflow.run_name`, `log_params`, `log_metrics`, `register_model` hiện không điều khiển phần tương ứng trong code. Một số tham số dường như thuộc search space cũ; chọn một implementation chuẩn và xóa phần thừa.
3. **Làm rõ seed:** `task.seed` chỉ seed Optuna TPE; estimators trong `ModelFactory` dùng `random_state=42` cố định. Truyền seed nhất quán xuống model factory nếu cần tái lập theo cấu hình.
4. **Sửa pruning theo objective:** XGBoost callback luôn báo RMSE, trong khi study có thể maximize R² hoặc minimize metric khác. Truyền metric/direction đúng vào callback hoặc chỉ bật iterative pruning khi metric tương thích.
5. **Quản lý vòng đời Optuna study:** SQLite storage nằm dưới `Artifacts/optuna` nhưng không phải DVC input/output; `load_if_exists=True` khiến kết quả phụ thuộc trials từ các lần chạy trước. Quy định rõ resume hay tạo study mới, và cân nhắc giới hạn song song (`training.n_jobs: -1`) với SQLite storage.
6. **Làm rõ MLflow registration:** `mlflow.register_model` trong YAML chưa được đọc; code log MLflow model thông qua `MLOpsTracker.log_model()`. Xác định yêu cầu là log artifact/logged model hay đăng ký Model Registry thật, rồi nối config/API tương ứng.
7. **Đồng bộ report với consumer:** training report lưu score/params/model paths/MLflow URI và trial counts; `trials.total` là tổng số trials trong persistent study, không chỉ số mới của lần chạy. Ghi rõ semantics này cho dashboard/monitoring.
8. **Theo dõi module search space:** nếu `search_space.py` được giữ làm logic chính, tích hợp nó vào `ModelTrainer`/Hydra và khai báo DVC dependency; nếu không, loại bỏ module để tránh hai search space khác nhau.
