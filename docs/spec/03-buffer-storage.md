# Đặc tả Tầng 3 — Bộ đệm & Ghi đĩa (Buffer Pool & Storage)

**Tài liệu gốc:** tách từ [fast-download-engine-spec.md](../../fast-download-engine-spec.md) (bản 1.5) · **Liên quan:** [ADR 0003](../adr/0003-phase1-engine-decisions.md), [ADR 0004](../adr/0004-phase2-adaptive-and-ui.md), [ADR 0006](../adr/0006-chrome-like-fast-finalize-and-file-handling.md), [ADR 0007](../adr/0007-max-throughput-multi-connection.md), [ADR 0008](../adr/0008-chrome-like-data-safety.md), [ADR 0010](../adr/0010-real-world-throughput-optimizations.md)  
**Mã nguồn:** `app/application/src/writer.rs`, `app/application/src/partial.rs`, `app/storage/`, `app/persistence/`

---

## 1. Bộ đệm giới hạn & Backpressure

- **Bounded Memory Pool toàn app: `128 MiB`** (cho transfer buffers, không phải giới hạn tổng RSS), quản lý qua `Semaphore` theo quantum `16 KiB`.
- Mỗi worker phải lấy `BufferPermit` trước khi đẩy dữ liệu vào hàng đợi ghi và chỉ giải phóng sau khi `write_all_at` hoàn tất.
- Khi ổ đĩa ghi chậm hơn tốc độ mạng, pool đầy sẽ tạo **backpressure trực tiếp ngược về socket** (TCP/H2/QUIC receive window), giữ RAM ổn định ngay cả với file 10 GiB+ (T25).
- Khi mức sử dụng pool `≥ 80%` hoặc hàng đợi ghi đầy, tầng ghi báo tín hiệu áp lực để `ConcurrencyController` chủ động giảm số luồng.

---

## 2. Đường ghi song song & File tạm `.part`

- **File tạm:** đặt cùng thư mục đích với tên `<name>.<job-id>.part`; file đích chỉ xuất hiện sau khi hoàn tất.
- **Dedicated Writer Thread:** mỗi job có 1 thread ghi riêng, không dùng blocking I/O trong Tokio runtime.
- **Gộp gói ghi (ADR 0010):** gom các gói mạng đã sẵn có thành lệnh ghi tối đa **`1 MiB`** (nâng từ 512 KiB) cùng hàng đợi `writer_queue = 64` (nâng từ 32) và kênh sự kiện worker `ev_tx = 256` (nâng từ 128) để ở tốc độ cao (32 luồng đổ về đồng thời) không bị đầy hàng đợi giả làm `ConcurrencyController` giảm oan số luồng.
- **Positional Writes & NTFS Sparse:** dùng `std::os::windows::fs::FileExt` (64-bit offset, không shared seek); bật **NTFS sparse (`FSCTL_SET_SPARSE`)** khi tải song song để tránh Windows zero-fill stall khi ghi out-of-order. Tải single-stream ghi tuần tự không bật sparse.
- **Khóa file khi đang tải:** mở với `FILE_SHARE_READ` để Windows chặn đổi tên/xóa ngoài ý muốn trong lúc đang ghi.

---

## 3. Checkpoint & An toàn dữ liệu kiểu Chrome (ADR 0006, 0008)

- **Không `fsync` (`FlushFileBuffers`):** không ép flush xuống đĩa trong quá trình tải hoặc trước khi đổi tên, tránh khựng luồng ghi (đặc biệt trên HDD/USB).
- **Không hash nội dung (BLAKE3):** đã gỡ crate `blake3` khỏi workspace (cột `extents.digest` giữ lại nhưng để trống).
- **Checkpoint nền:** chạy định kỳ mỗi **`5 s`** hoặc **`16 MiB`** mới ghi (và khi pause/exit/interrupt), không chặn vòng nhận dữ liệu. Lưu vào SQLite WAL (`PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;`) gồm `extents` đã ghi, generation và `FileIdentity` (`volume serial`, `file index`, `last_write`, `len`).
- **Tách 3 bộ đếm:** `received` / `written` / `durable`. Không suy ra tiến độ từ kích thước file sparse.
- **Đánh đổi giống Chrome:** crash/kill/bấm `X` không mất dữ liệu (OS cache vẫn ghi xuống đĩa); chỉ mất điện/BSOD đột ngột mới có thể làm hỏng phần vừa ghi gần nhất.

---

## 4. Resume, Verify & Finalize tức thì

- **Resume không đọc lại `.part`:** kiểm tra `.part` còn tồn tại, không phải symlink/junction/reparse point, vẫn là **cùng một file** (`volume serial + file index` khớp) và đủ dài tới `max_durable_end`. Phần ghi thừa sau checkpoint bị cắt bỏ (không cắt theo tổng `durable_bytes` khi file sparse có gap).
- **Verify:** kiểm tra độ phủ interval (`done.covers(total)`) + đúng kích thước; **chỉ đọc lại file tính SHA-256 khi có `expected_sha256`** (CLI). Tải thường tốn `0 ms` đọc lại đĩa.
- **Finalize:** dừng writer → verify → ghi trạng thái `FINALIZING` → đổi tên trên cùng volume bằng `MoveFileExW` **không** bật `MOVEFILE_REPLACE_EXISTING` (tự thử suffix `file (1).ext`, `(2)`... chống trùng tên & race condition) → ghi `COMPLETED`.
- **Reconcile sau crash (T13):** nếu crash giữa rename và DB commit, đối soát file đích theo đúng tên mẫu + đúng kích thước (và SHA-256 nếu có `expected_sha256`); không xóa/ghi đè file không chắc thuộc job.

---

## 5. An toàn file & Xử lý lỗi đĩa

| Tình huống | Hành vi |
|---|---|
| Hết disk / quota (`GetDiskFreeSpaceExW`, `ERROR_DISK_FULL`) | Dừng job, `FAILED` (`DISK_FULL`), giữ `.part`; manual Resume sau khi giải phóng |
| Ổ rời bị tháo / không truy cập được | `STORAGE_ERROR`, giữ metadata; manual Resume khi vị trí khả dụng |
| Permission denied / sharing violation (antivirus) | Retry ngắn có giới hạn với sharing violation; dừng và báo đường dẫn/lý do |
| `.part` bị xóa / đổi tên / thay file khác / cắt ngắn (R17) | Dừng tải, `ACTION_REQUIRED`, báo lỗi rõ ràng cho Restart hoặc Hủy (bỏ Locate) |
| File đã xong bị di chuyển / xóa (R16) | History báo *"File không tồn tại"* tại `final_path`, không tự tải lại (bỏ Locate) |
| Trùng tên / concurrent finalize (R10) | Tự đổi tên suffix `(1)`, `(2)`...; reserve trong app + `MoveFileExW` no-replace |
| Tên file nguy hiểm (T27) | Chặn path traversal (`..`), ADS (`:`), ký tự/tên reserved Windows (`CON`, `NUL`, `COM1`...), trailing dot/space, path length và symlink/junction/reparse point |
| `Cancel(Delete)` | Chỉ xóa khi xác minh đúng ownership (`staging_path` trong `target_dir`, tên `<name>.<job-id>.part`, không phải reparse point) |

---

## 6. Tham số mặc định tầng Bộ đệm & Lưu trữ

| Tham số | Mặc định (D) |
|---|---|
| `memory_budget_bytes` | `128 MiB` (toàn app, quantum `16 KiB`) |
| `writer_queue` / kênh `ev_tx` | `64` lệnh ghi / `256` sự kiện (ADR 0010) |
| Kích thước gộp lệnh ghi | `≤ 1 MiB` (ADR 0010) |
| `checkpoint_interval` / `checkpoint_bytes` | `5 s` / `16 MiB` (chạy nền, không fsync) |
| `max_extent_len` | `64 MiB` |
| SQLite mode | `WAL` + `synchronous=NORMAL` + `foreign_keys=ON` |
