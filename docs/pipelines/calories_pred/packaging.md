# Calories Prediction — BentoML Packaging

Tài liệu mô tả stage `calories_package` theo khung YAML/Python trong `docs/prompt_md.md`, dựa trên code và cấu hình hiện tại. Stage lấy training report và artifacts từ workspace, kiểm tra/đăng ký pipeline vào BentoML Model Store, rồi build Bento service bundle.

## Tổng quan pipeline

```text
calories_train
  ├── training_report.json
  ├── best_model_<metric>.pkl
  └── best_model_<metric>_pipeline.pkl
       |
       v
model_register.py
  ├── đọc report + kiểm tra model/pipeline và feature contract
  └── bentoml.sklearn.save_model("calories_predictor_<metric>")
       |
       v
model_package.py -> bentoml build
       |
       v
Artifacts/data/ml_calories/bentoml/
  ├── BentoML Model Store
  └── Bento bundle
       |
       v
service.py: calories_predictor_r2_score:latest
```

- **Entrypoint:** `python src/pipelines/ml_pipelines/calories_pred/model_package.py`.
- **DVC stage:** `calories_package` trong `dvc.yaml`; output là `Artifacts/data/ml_calories/bentoml`.
- **Đầu vào:** training report, ba inference pipeline `.pkl`, `service.py`, `bentofile.yaml`, `requirements/base.txt` và `requirements/ml.txt`.
- **Model registration:** `model_register.py` đọc `metric_results` trong report, nạp model wrapper và sklearn pipeline từ đường dẫn artifact, kiểm tra schema/feature count, smoke-test một dự đoán, rồi đăng ký mỗi metric bằng BentoML.
- **Build:** `model_package.py` đặt `BENTOML_HOME`, gọi đăng ký model, sau đó chạy BentoML CLI `build --name calories-prediction` với `bentofile.yaml`.
- **Serving:** service hiện cố định tag `calories_predictor_r2_score:latest`; các model metric khác cũng được đăng ký nhưng không được endpoint hiện tại chọn.
- **MLflow:** package stage không truy vấn MLflow để tải model; run ID trong training report chỉ được lưu làm metadata BentoML.

Mặc định có thể chạy:

```bash
bash src/scripts/setup_dvc_stages.sh
dvc repro calories_package
```

Trên PowerShell sau khi build, có thể chạy service với BentoML store của project:

```powershell
$env:BENTOML_HOME = (Resolve-Path "Artifacts/data/ml_calories/bentoml").Path
bentoml serve calories-prediction:latest --port 3000
```

Tạo container từ Bento đã build bằng `bentoml containerize calories-prediction:latest` với cùng `BENTOML_HOME` và Docker daemon hoạt động. Các lệnh `serve`/`containerize` là thao tác sau stage; `model_package.py` hiện chỉ build bundle.

## YAML

### `dvc.yaml` (`dvc.yaml`)

- **Vai trò:** Khai báo lệnh, dependencies và output DVC của packaging stage.
- **Cách gọi trong code:** DVC thực thi `stages.calories_package.cmd` khi gọi `dvc repro calories_package`.
- **Cây cấu trúc (Schema rút gọn):**
  ```yaml
  stages:
    calories_package:
      cmd: python src/pipelines/ml_pipelines/calories_pred/model_package.py
      deps:
        - Artifacts/data/ml_calories/models/best_model_mean_squared_error_pipeline.pkl
        - Artifacts/data/ml_calories/models/best_model_r2_score_pipeline.pkl
        - Artifacts/data/ml_calories/models/best_model_root_mean_squared_error_pipeline.pkl
        - Artifacts/reports/ml_calories/training/training_report.json
        - config/pipelines/ml_calories/bentofile.yaml
        - requirements/base.txt
        - requirements/ml.txt
        - service.py
        - src/pipelines/ml_pipelines/calories_pred/model_package.py
        - src/pipelines/ml_pipelines/calories_pred/model_register.py
      outs:
        - Artifacts/data/ml_calories/bentoml
  ```
- **Lưu ý:** Stage hiện liệt kê inference pipelines và report, nhưng `model_register.py` còn nạp `model_path` (wrapper `.pkl`) từ report; các wrapper này không được liệt kê tường minh trong `deps`. Ngoài ra, code import `model_train.py` và `model_factory.py` để tạo input example/nạp wrapper nhưng hai module đó không có trong dependencies của stage. Xác minh cách DVC resolve dependency trong thư mục output và khai báo đầy đủ để tránh cache không hợp lệ.

### `bentofile.yaml` (`config/pipelines/ml_calories/bentofile.yaml`)

- **Vai trò:** Chọn Bento service entrypoint và file source đưa vào Bento bundle.
- **Cách gọi trong code:** `model_package.py` truyền file này cho `bentoml build --bentofile`.
- **Cây cấu trúc (Schema rút gọn):**
  ```yaml
  service: "service:CaloriesPredictionService"
  include:
    - "service.py"
  ```
- **Lưu ý:** Python packages/runtime image được khai báo trong `service.py`, không khai báo ở bentofile hiện tại. `requirements/base.txt` và `requirements/ml.txt` là DVC dependencies; chúng không tự động cài package vào runtime image.

## Python modules

### `model_train.py` (`src/pipelines/ml_pipelines/calories_pred/model_train.py`)

- **Vai trò:** Upstream producer của training report, model wrappers và inference pipelines được packaging tiêu thụ.
- **Import chuẩn:**
  ```python
  from src.pipelines.ml_pipelines.calories_pred.model_train import run_training
  ```
- **Public Interface (Stub):**
  ```python
  def run_training(cfg: DictConfig) -> Dict[str, Any]: ...
  def main(cfg: DictConfig) -> None: ...
  ```
- **Lưu ý:** Report chứa `run_id`, `data.feature_count`, và `metric_results` với `model_path`, `inference_pipeline_path`, `mlflow_model_uri` cùng trial results. Khi kiểm tra pipeline để đăng ký, `model_register.py` import private helper `_build_raw_input_example()` từ module này; đây là coupling package-to-training và chưa được thể hiện trong DVC dependencies của package stage.

### `model_register.py` (`src/pipelines/ml_pipelines/calories_pred/model_register.py`)

- **Vai trò:** Đọc training report, kiểm tra/load các artifacts và đăng ký inference pipeline vào BentoML Model Store.
- **Import chuẩn:**
  ```python
  from src.pipelines.ml_pipelines.calories_pred.model_register import (
      register_models_from_report,
      load_inference_pipeline,
      validate_inference_pipeline,
  )
  ```
- **Public Interface (Stub):**
  ```python
  PROJECT_ROOT: Path
  DEFAULT_REPORT_PATH: Path

  def resolve_report_artifact_path(path_value: str | Path) -> Path: ...

  def load_inference_pipeline(
      path_value: str | Path,
      expected_feature_count: int | None = None,
  ) -> tuple[Path, Pipeline]: ...

  def validate_inference_pipeline(
      pipeline: Any,
      expected_feature_count: int | None = None,
  ) -> Pipeline: ...

  def load_report_model_artifacts(
      metric_result: Dict[str, Any],
      expected_feature_count: int,
  ) -> tuple[Path, Path, Any, Pipeline]: ...

  def register_models_from_report(
      report_path: str | Path = DEFAULT_REPORT_PATH,
      model_name_prefix: str = "calories_predictor",
  ) -> Dict[str, Any]: ...

  def main() -> None: ...
  ```
- **Lưu ý:** Kiểm tra report có `run_id`, `metric_results`, `data.feature_count`; nạp `BaseModelWrapper` từ `model_path` và sklearn `Pipeline` từ `inference_pipeline_path`; xác nhận fitted input schema, feature count giữa preprocessor/estimator/report và smoke-test prediction hữu hạn. Mỗi metric được đăng ký thành `calories_predictor_<metric>` với metadata gồm run ID và artifact paths. Report path CLI tương đối được mở theo working directory hiện tại; còn artifact paths trong report được resolve tương đối từ `PROJECT_ROOT`.

### `model_package.py` (`src/pipelines/ml_pipelines/calories_pred/model_package.py`)

- **Vai trò:** Đặt BentoML store, gọi đăng ký model rồi build service bundle bằng BentoML CLI.
- **Import chuẩn:**
  ```python
  from src.pipelines.ml_pipelines.calories_pred.model_package import build_calories_service
  ```
- **Public Interface (Stub):**
  ```python
  PROJECT_ROOT: Path
  DEFAULT_BENTOML_HOME: Path
  BENTOFILE_PATH: Path

  def build_calories_service(
      report_path: str | Path = DEFAULT_REPORT_PATH,
      bentoml_home: str | Path = DEFAULT_BENTOML_HOME,
  ) -> None: ...

  def main() -> None: ...
  ```
- **Lưu ý:** Mặc định store là `Artifacts/data/ml_calories/bentoml`. Hàm tìm CLI qua `PATH` hoặc cạnh Python executable, đặt `BENTOML_HOME` khi đăng ký, khôi phục environment trước khi build và truyền environment riêng cho subprocess. `subprocess.run(..., check=True)` làm stage fail nếu Bento build lỗi. Không có bước serve/API smoke test sau build trong module này.

### `service.py` (`service.py`)

- **Vai trò:** Khai báo Bento HTTP inference service nhận raw features, kiểm tra request và trả dự đoán Calories.
- **Import chuẩn:**
  ```python
  from service import (
      CaloriesPredictionRequest,
      CaloriesPredictionResponse,
      CaloriesPredictionService,
  )
  ```
- **Public Interface (Stub):**
  ```python
  MODEL_TAG: str
  runtime_image: bentoml.images.Image
  NUMERICAL_FEATURES: tuple[str, ...]
  FEATURES: tuple[str, ...]

  class CaloriesPredictionRequest(BaseModel):
      model_config = ConfigDict(extra="forbid")
      Gender: Literal["male", "female", "other"]
      Age: int
      Weight: float
      Height: float
      Duration: float
      Heart_Rate: float
      Body_Temp: float

  class CaloriesPredictionResponse(BaseModel):
      Calories: float

  class CaloriesPredictionService:
      def __init__(self) -> None: ...
      def predict(
          self,
          request: CaloriesPredictionRequest,
      ) -> CaloriesPredictionResponse: ...
  ```
- **Lưu ý:** Request bounds khớp schema Calories validation; extra fields bị cấm. Service nạp `calories_predictor_r2_score:latest` khi khởi tạo và trả lỗi BentoML nếu inference lỗi hoặc output không phải một giá trị hữu hạn. Runtime image khai báo Python 3.12 cùng phiên bản package cố định: NumPy 1.26.4, pandas 2.3.3, Pydantic 2.13.4, scikit-learn 1.9.0; cần đồng bộ với môi trường training để tránh lỗi khi load pickle.

## Các điểm cần cải thiện / xác minh

1. **Khai báo DVC dependencies đầy đủ:** `model_register.py` nạp wrapper model từ report và import `BaseModelWrapper`; đồng thời import `_build_raw_input_example` từ `model_train.py`. Đảm bảo wrapper `.pkl`, `model_factory.py` và helper training được theo dõi như dependencies hoặc tách helper vào module dùng chung.
2. **Đồng bộ metric được serve:** `model_register.py` đăng ký mọi metric có trong report, nhưng `service.py` hard-code tag R². Fail sớm nếu report không có `r2_score`, hoặc cấu hình model tag/metric được chọn một cách tường minh.
3. **Kiểm tra report status:** `register_models_from_report()` hiện xác nhận `run_id`, `metric_results`, `feature_count` và artifact paths nhưng không yêu cầu `report.status == "SUCCESS"`. Thêm status gate trước khi đăng ký.
4. **Đồng bộ dependencies runtime:** Bento image pin các package trực tiếp trong `service.py`, còn `requirements/ml.txt` dùng version ranges và không được bentofile cài tự động. Chốt phiên bản training/serving tương thích và có một nguồn quản lý rõ ràng.
5. **Thêm package/service smoke test:** registration smoke-test pipeline bằng `predict`, nhưng stage không khởi động Bento service hoặc gọi API sau build. Bổ sung kiểm tra bundle/model tag/endpoint để phát hiện lỗi wiring/runtime trước khi deploy.
6. **Chuẩn hóa đường dẫn report:** `DEFAULT_REPORT_PATH` là absolute từ project root, nhưng `--report` tùy chỉnh dạng relative được hiểu theo current working directory; resolve nhất quán từ `PROJECT_ROOT` hoặc quy định rõ CLI path.
7. **Làm rõ report artifact paths:** report có cả wrapper model path và inference pipeline path; xác minh tất cả file được materialize bởi DVC khi package stage chạy, không chỉ các pipeline `.pkl` đang được liệt kê tường minh.
8. **Theo dõi đổi runtime image:** requirements files hiện khiến DVC chạy lại khi thay đổi, nhưng runtime image dùng pins trong `service.py`; đảm bảo thay đổi manifests được phản ánh vào pins nếu chúng được kỳ vọng là nguồn dependency cho service.
