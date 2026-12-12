# Prompt chuẩn: Bổ sung đặc tả `.yaml` và `.py` vào `NutritionAI_V1\docs\dagshub.md`

Bạn có thể sao chép toàn bộ nội dung trong khối dưới đây (từ dòng `Hãy đọc các file...` đến hết) để gửi kèm các file `.yaml` và `.py` đính kèm.

````markdown
Hãy đọc các file `.yaml` và `.py` mà tôi đính kèm, sau đó viết bổ sung bản tóm tắt kỹ thuật vào tài liệu **`NutritionAI_V1\docs\dagshub.md`** theo đúng quy ước và cấu trúc dưới đây.

### Nguyên tắc bắt buộc:
1. **Vị trí chèn trong `docs/dagshub.md`:**
   - Các file `.yaml` đặt trong mục **`## YAML`**.
   - Các file `.py` đặt trong mục **`## Python modules`**.
   - Nếu tên file đã tồn tại trong `dagshub.md`, hãy **cập nhật/bổ sung** vào mục hiện có, tuyệt đối không tạo mục trùng lặp.
2. **Bám sát code thực tế:** Chỉ mô tả hành vi, key cấu hình và public API thực sự tồn tại trong file đính kèm (không suy diễn tính năng chưa triển khai). Nếu phát hiện sự sai lệch giữa config YAML và code Python, ghi rõ vào mục **Lưu ý**.
3. **Ngắn gọn & Bảo mật:** Viết bằng tiếng Việt kỹ thuật súc tích. Không đưa credentials/secrets thật (mật khẩu DB, SMTP, API key) vào ví dụ YAML.

---

### 1. Mẫu chuẩn cho từng file `.yaml` (đặt trong `## YAML`)

### `ten_file.yaml` (`duong/dan/tuong/doi/ten_file.yaml`)

- **Vai trò:** [1 câu ngắn mô tả file này cấu hình cho tính năng/stage/module nào].
- **Cách gọi trong code:** `[tên hàm/class đọc file này và biến config tương ứng, ví dụ: yaml.safe_load trong calories_ingest]`
- **Cây cấu trúc (Schema rút gọn):**
  ```yaml
  section_a:
    key_1: <string>           # mô tả ngắn (chỉ ghi nếu tên key chưa tự giải thích)
    key_2: <int>              # mặc định: 30
  section_b: [<object>]       # danh sách gồm: { name: string, enabled: bool }
  ```
- **Lưu ý:** [Biến môi trường `${ENV}`, đường dẫn artifact, hoặc ràng buộc giữa các key; xóa dòng này nếu không có].

---

### 2. Mẫu chuẩn cho từng file `.py` (đặt trong `## Python modules`)

### `ten_file.py` (`duong/dan/tuong/doi/ten_file.py`)

- **Vai trò:** [1 câu ngắn mô tả trách nhiệm chính của module này].
- **Import chuẩn:** `from duong.dan.tuong.doi.ten_file import ClassA, func_b, CustomError`
- **Public Interface (Stub):**
  ```python
  # 1. Constants / Enums / Exceptions (nếu module khác cần dùng)
  DEFAULT_PATH: Path
  class CustomError(Exception): ...

  # 2. Data Models (Pydantic / Dataclass / TypedDict - nếu có)
  class InputSchema(BaseModel):
      field_a: str
      field_b: int = 10

  # 3. Functions & Classes (chỉ giữ chữ ký public kèm type hints, dùng ... cho thân hàm)
  def func_b(data: InputSchema, timeout: float = 5.0) -> dict[str, Any]:
      """Mô tả 1 dòng. Raises: CustomError khi thất bại."""
      ...

  class ClassA:
      def __init__(self, client: ClientType) -> None: ...
      def process(self, items: list[str]) -> list[str]:
          """Mô tả ngắn kết quả trả về."""
          ...
  ```
- **Lưu ý:** [Yêu cầu đặc biệt như biến môi trường, DB/MLflow/DVC/BentoML side-effects, hoặc giới hạn hiện tại; xóa dòng này nếu không có].
````
