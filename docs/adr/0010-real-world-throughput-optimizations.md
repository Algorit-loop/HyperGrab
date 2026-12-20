# ADR 0010 — Tối ưu hóa tốc độ tải trên mạng Internet thực tế (High-BDP, DNS/TLS, Upfront Split)

- **Trạng thái:** Chấp nhận (21/12/2026). **Chủ dự án quyết định**, tập trung giải quyết các nút thắt khiến tốc độ tải thực tế chưa đạt kỳ vọng so với Chrome/`curl`.
- **Ảnh hưởng:** [01-network-transport.md](../spec/01-network-transport.md), [02-scheduler-adaptive.md](../spec/02-scheduler-adaptive.md), [03-buffer-storage.md](../spec/03-buffer-storage.md).

## Bối cảnh (nút thắt tìm thấy trong code hiện tại)
1. **HTTP/2 dùng cửa sổ mặc định RFC 64 KiB** (`http2::handshake` mặc định): trên server Internet có RTT 100 ms, mỗi kết nối H2 bị bóp cứng ở `~640 KiB/s` (chậm hơn Chrome 10–20 lần/kết nối). Tương tự, HTTP/3 (`quinn`) chưa nâng cửa sổ nhận cho high-BDP, HTTP/1.1 dùng buffer mặc định nhỏ.
2. **Không cache DNS & họ địa chỉ thắng (IPv4/IPv6):** mở 32 kết nối = 32 lần `lookup_host` + lặp lại độ trễ `250 ms` Happy Eyeballs trên từng kết nối khi IPv6 chậm/bị chặn.
3. **Chia việc ban đầu bị cắt vụn `4 MiB`:** worker 0 ôm cả file còn worker 1..7 chỉ lấy `4 MiB` rồi phải gửi request Range mới liên tục (mất RTT + làm đứt luồng).
4. **Steal sớm (`300 ms`) trên link đã bão hòa** tạo ~1.35 MiB byte tải thừa (K3 `S2` tụt xuống 94.4% `curl`).
5. **Hàng đợi ghi `32` + gộp `512 KiB` + kênh `ev_tx 128`** dễ bị đầy giả ở tốc độ cao khi 32 luồng đổ về đồng thời.

## Quyết định
1. **Tầng 1 (Transport):**
   - `http2::Builder`: bật `adaptive_window(true)`, `initial_stream_window_size(4 MiB)`, `initial_connection_window_size(16 MiB)`, `max_frame_size(64 KiB)`.
   - `quinn::TransportConfig` (H3): đặt `stream_receive_window(8 MiB)`, `receive_window(16 MiB)`.
   - `http1::Builder`: đặt `max_buf_size(2 MiB)`.
   - `HttpSession`: cache DNS `(host, port) -> Vec<SocketAddr>` (TTL `60 s`, xóa ngay khi lỗi) + ghi nhớ họ địa chỉ (IPv4/IPv6) kết nối thành công gần nhất để ưu tiên thử trước.
   - Đảm bảo `rustls::ClientConfig` dùng `ClientSessionMemoryCache` (≥ 256) cho TLS 1-RTT resumption.
2. **Tầng 2 (Scheduler & Adaptive):**
   - **Upfront split kiểu IDM:** file `≥ 8 MiB` và parallel-safe → chia đều phần còn lại thành `initial_streams` (8) dải liên tục lớn (căn lề `64 KiB`) ngay khi mở parallel, thay vì chỉ cấp `4 MiB`/worker.
   - **Giảm tải thừa trên link bão hòa (fix K3):** nâng ngưỡng steal lên `500 ms` và không steal khi tổng thời gian ước tính còn lại của cả file `< 500 ms`.
   - Khi scale nhảy mạnh (`8 → 32`), có thể stagger mở kết nối rất nhẹ (`10–15 ms`) để tránh bị CDN/WAF trả `429` vì burst đồng thời.
3. **Tầng 3 (Buffer & Writer):**
   - Tăng kích thước gộp ghi lên `≤ 1 MiB`, `writer_queue` lên `64`, kênh `ev_tx` lên `256`.

## Ghi chú triển khai (21/12/2026)
- **HTTP/2 window:** trong hyper 1.13 `adaptive_window(true)` và `initial_*_window_size` loại trừ nhau (bật adaptive đặt lại cả hai window về 64 KiB và tăng dần theo BDP ping; đặt window thì tắt adaptive). Đã chọn **window cố định 4 MiB / 16 MiB** (đạt tốc độ ngay từ RTT đầu, mỗi luồng một kết nối nên 4 MiB/kết nối ≈ 40 MiB/s ở RTT 100 ms). **Chủ dự án xác nhận giữ cố định 4/16 MiB (21/12/2026).**
- **Steal "chế độ nhiều luồng chậm":** hiện thực là victim có tốc độ đo được `< 4 MiB/s` thì dùng ngưỡng 300 ms, còn lại 500 ms.
- **Stagger:** một lần cấp việc mở `≥ 8` kết nối mới thì kết nối thứ `k` trễ `k × 10 ms`.
- **Winning family cho HTTP/3:** dùng thứ tự địa chỉ từ cache DNS (họ thắng của TCP đứng trước); kết nối QUIC lỗi cũng xóa cache.
