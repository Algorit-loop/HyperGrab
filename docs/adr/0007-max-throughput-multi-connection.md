# ADR 0007 — Tối đa hóa tốc độ: nhiều kết nối, mở rộng ngay (Spec 1.3)

- **Trạng thái:** Chấp nhận (19–20/12/2026). **Chủ dự án quyết định**, ưu tiên số 1 là tốc độ (mục tiêu K1–K7 trong spec §11.2). *(Phần fsync nền đã bỏ theo ADR 0008.)*

## Quyết định
1. **Mỗi luồng một kết nối vật lý riêng trên mọi giao thức:** `HttpConfig::max_streams_per_connection = 1` cho cả HTTP/2 và HTTP/3 (mỗi kết nối QUIC có UDP endpoint riêng), vẫn tái sử dụng kết nối rảnh.
2. **Controller "mở rộng ngay, rồi tăng nhanh hoặc cắt bớt":**
   - File song song được và ≥ 8 MiB: mở ngay **8 luồng** (`initial_streams`); file nhỏ: 1 luồng.
   - Lấy mẫu mỗi 250 ms; đo goodput theo **cửa sổ 0.5 s** sau 200 ms ổn định (không dùng EWMA để quyết định).
   - Lần thử đầu nhảy thẳng **×4** (8 → 32), các lần sau ×2; giữ nếu tăng ≥ 10%, không thì lùi và thử lại sau 10 s.
   - Giảm 1 luồng khi goodput tụt > 30%, lỗi 5xx hoặc áp lực đĩa/bộ nhớ; 429 chia đôi và giữ 30 s. **Reset/timeout đơn lẻ không giảm số luồng.**
3. **Trần:** 32 request/origin, 32/job, 64 toàn app.
4. **Chia việc & cắt luồng chậm:** Chia ngay khi còn ≥ 2 chunk khởi tạo; ngưỡng chia đoạn cuối 300 ms; luồng bị chia dừng đúng biên mới (không tải trùng/hedging). Khi có ≥ 3 luồng: cắt luồng treo 5 s hoặc chậm < 15% trung vị sau 3 s (tối đa 1 luồng/500 ms). Lỗi reset đơn lẻ giao lại ngay, backoff toàn job chỉ dùng cho 5xx/429 hoặc khi mọi luồng đều lỗi.
5. **Đường ghi & DB:** Gộp gói mạng thành lệnh ghi ≤ 512 KiB; checkpoint nền mỗi 5 s / 16 MiB; SQLite `synchronous=NORMAL` (WAL).
6. **Giao diện tối giản (20/12):** Bỏ khối "tùy chọn nâng cao" khi thêm tải (tên file, SHA-256, Authorization, Cookie); auth chỉ hỏi qua dialog khi gặp 401/403 (`--sha256` vẫn giữ ở CLI).
7. **Benchmark `hg-bench`:** Chạy cấu hình mặc định sản phẩm trên `127.0.0.1`, giới hạn theo kết nối, đo hoàn tất theo `JobCompleted`, đối chiếu `curl` và `aria2c -x16 -s16` theo K1–K7.
