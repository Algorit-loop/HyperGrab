# ADR 0004 — Các quyết định kỹ thuật lõi Phase 2

- **Trạng thái:** Chấp nhận (17/12/2026). *(Các mục cũ về hill-climbing, fsync/BLAKE3, H2/H3 multiplexing và fair-sharing đã thay bằng ADR 0005, 0007, 0008.)*

| # | Quyết định còn hiệu lực | Tham chiếu |
|---|---|---|
| 1 | **Extent Scheduler & Work Stealing:** Quản lý khoảng chưa tải bằng `IntervalSet` `[start, end)`. Khi chia đôi phần dư của worker đang chạy (căn lề 64 KiB), chỉ giảm `limit` nội bộ của victim để dừng đúng biên — không đổi request đang chạy, không ghi chồng. | §4.2 bước 4 |
| 2 | **Sparse Positional Writer:** Mỗi job có 1 writer thread chuyên trách, mở `.part` ở chế độ NTFS sparse khi parallel. Khi cắt đuôi lúc resume file sparse có gap, chỉ cắt vượt `max_durable_end`, không cắt theo tổng `durable_bytes`. | §4.4 |
| 3 | **Bounded Memory Pool (`128 MiB`):** Cấp phát qua `Semaphore` (quantum `16 KiB`), giữ `BufferPermit` tới khi `write_all_at` xong để tạo backpressure ngược về socket. Dùng ≥ 80% pool thì giảm concurrency. | §4.2, §7 |
| 4 | **Per-job `HttpSession` & `Alt-Svc` HTTP/3:** Mỗi job dùng connection pool riêng (không chia sẻ giữa các job). HTTP/3 chỉ thử khi origin quảng bá `Alt-Svc: h3` cùng host; lỗi thì fallback ngay về TCP không trừ retry budget. | §4.2 bước 5 |
| 5 | **Long `Retry-After > 30 s`:** Flush checkpoint và trả `LongRetryWait` để `Supervisor` nhường slot queue cho job kế tiếp, tự đưa lại `QUEUED` khi hết hạn. | §4.3 |
| 6 | **Desktop UI (Tauri v2 + React/TS) & R24:** UI đọc `GetSnapshot` + nhận stream `hg://event` có `seq` (resync nếu hụt), gộp render ở 4 Hz (250 ms). Nút `X` gọi `Engine::shutdown()` (grace 10 s) rồi thoát hẳn. Cả UI và backend chặn chạy trực tiếp file thực thi (`.exe`, `.msi`, `.bat`, `.ps1`, ...). | §8, §9, R07, R24 |
