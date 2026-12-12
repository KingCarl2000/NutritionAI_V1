# DagsHub và DVC Remote

## Cấu hình repository

- **Remote DVC:** `.dvc/config` dùng remote mặc định `origin`, trỏ tới `https://dagshub.com/KingCarl2000/NutritionAI_V1.dvc`.
- **Database:** Chuỗi kết nối PostgreSQL được lưu trong `.env` qua `DATABASE_URL`; `.dvc/config` không còn chứa thông tin đăng nhập database.
- **Bảo mật:** `.env` đã được `.gitignore` loại khỏi Git. Credentials DagsHub/DVC không được ghi trực tiếp trong `.dvc/config`; cấu hình xác thực cục bộ nên dùng biến môi trường hoặc DVC credential helpers.
- **MLflow:** `MLFLOW_TRACKING_URI` trỏ tới `https://dagshub.com/KingCarl2000/NutritionAI_V1.mlflow`. `MLOpsTracker` nạp `.env`, dùng DagsHub làm mặc định và chuyển sang SQLite chỉ nếu gọi `tracking_uri="sqlite:///..."` trực tiếp.
- **Xác thực MLflow:** Đặt `DAGSHUB_USER_TOKEN` trong `.env` hoặc secret CI. `MLOpsTracker` ánh xạ token sang `MLFLOW_TRACKING_PASSWORD` và dùng `DAGSHUB_USER` làm username; không ghi token hoặc mật khẩu vào source.
- **Khởi tạo training:** Entry-point `model_train.py` gọi `dagshub.init(repo_name="NutritionAI_V1", repo_owner="KingCarl2000", mlflow=True, patch_mlflow=True)` trước `run_training()` và trước mọi `mlflow.set_experiment` hoặc `mlflow.start_run`.

## Ghi chú vận hành

- Chạy `dvc remote list` để xác nhận remote `origin`.
- Chạy `dvc push` để đẩy dữ liệu đã theo dõi lên DagsHub; cần cấu hình quyền truy cập DagsHub hợp lệ trước khi chạy.
- Chuỗi PostgreSQL từng xuất hiện trong repository công khai phải được xem là đã lộ: thay đổi mật khẩu PostgreSQL và thu hồi/revoke token hoặc credential DagsHub liên quan trước khi dùng lại.