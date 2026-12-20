# ADR 0008 — An toàn dữ liệu kiểu Chrome, không làm chậm tải (Spec 1.3)

- **Trạng thái:** Chấp nhận (20/12/2026). **Chủ dự án quyết định**, thay thế phần fsync & BLAKE3 của ADR 0003, 0004, 0006, 0007.

## Quyết định
1. **Không fsync (`FlushFileBuffers`):** Checkpoint nền (5 s / 16 MiB và khi pause/exit) ghi nhận byte đã giao cho OS. Finalize kiểm tra độ phủ + độ dài rồi đổi tên ngay.
2. **Không hash nội dung:** Gỡ crate `blake3` khỏi workspace (cột `extents.digest` để trống, không cần migration).
3. **Resume không đọc lại `.part`:** Chỉ kiểm tra tồn tại, không phải reparse point, đúng file (`volume serial + file index`) và đủ dài tới `max_durable_end`; cắt phần dư sau checkpoint.
4. **T13 (crash giữa rename và ghi DB):** Đối chiếu theo đúng tên mẫu + đúng kích thước (chỉ dùng SHA-256 khi có `expected_sha256`).
5. **Giữ các kiểm tra miễn phí:** Strong validator + `If-Range`, `Content-Range`, dung lượng trống, khóa `.part` khi đang tải, đổi tên không ghi đè.

## Đánh đổi đã chấp nhận (giống Chrome)
- Crash / kill app / bấm `X`: không mất dữ liệu (OS cache vẫn ghi xuống đĩa).
- Mất điện / BSOD ngay lúc tải hoặc `.part` bị sửa nội dung tại chỗ (cùng file, cùng độ dài) khi tạm dừng: có thể không phát hiện được nếu không có `expected_sha256`.
