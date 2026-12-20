# ADR 0006 — Hành vi file kiểu Chrome & hoàn tất tức thì (Spec 1.2)

- **Trạng thái:** Chấp nhận (18/12/2026). **Chủ dự án quyết định** (đổi R16, R17). *(Phần fsync/BLAKE3 cũ đã thay bằng ADR 0008.)*

## Quyết định
1. **Finalize không đọc lại file:** Chỉ tính SHA-256 khi có `expected_sha256` (CLI). Tải bình thường đủ byte + đúng độ dài là đổi tên `MoveFileExW` sang file đích ngay lập tức.
2. **File hoàn thành bị di chuyển/xóa (R16):** Lưu `final_path`; khi mở kiểm tra tồn tại, không có thì báo *"File không tồn tại"* (giống Chrome), không tự tải lại. **Bỏ `LocateCompleted`.**
3. **File `.part` bị mất/dời/sửa (R17):** Khi đang tải Windows khóa handle. Nếu `.part` bị mất/dời/thay/cắt ngắn thì dừng tải, báo lỗi rõ ràng để người dùng chọn *Restart* hoặc *Hủy*. **Bỏ `LocatePartial`.**
