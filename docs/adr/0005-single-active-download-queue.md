# ADR 0005 — Chỉ tải 1 file tại một thời điểm, hàng đợi FIFO (Spec 1.1)

- **Trạng thái:** Chấp nhận (17/12/2026). **Chủ dự án quyết định** (đổi R12/R13). Thay thế phần fair-sharing của ADR 0004.

## Bối cảnh
Chia băng thông công bằng giữa nhiều file chạy song song (Spec 1.0) khó ổn định do bộ đệm TCP phía nhận và làm phức tạp limiter không cần thiết.

## Quyết định
- **R12:** Chỉ **1** file tải cùng lúc (`hg_core::queue::MAX_ACTIVE = 1`, cố định, không cấu hình). Các file khác vào hàng đợi FIFO (đổi được thứ tự) và tự chạy lần lượt.
- **R13:** File đang tải dùng **toàn bộ băng thông** (đa luồng chỉ diễn ra bên trong file đó).
- Giới hạn tốc độ toàn cục (R21, tùy chọn) áp cho job đang chạy bằng pacer virtual-time reservation.
- Job `PAUSED`/`FAILED`/`INTERRUPTED`/`ACTION_REQUIRED` và `Retry-After > 30 s` nhường slot; `VERIFYING`/`FINALIZING` giữ slot; mất mạng hoặc mở lại app giữ `dispatch_hold` tới khi người dùng bấm Resume.
