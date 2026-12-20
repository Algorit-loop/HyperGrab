# Đặc tả Tầng 1 — Mạng & Giao thức HTTP (Network & Transport)

**Tài liệu gốc:** tách từ [fast-download-engine-spec.md](../../fast-download-engine-spec.md) (bản 1.5) · **Liên quan:** [ADR 0002](../adr/0002-rustls-ring-provider.md), [ADR 0003](../adr/0003-phase1-engine-decisions.md), [ADR 0004](../adr/0004-phase2-adaptive-and-ui.md), [ADR 0007](../adr/0007-max-throughput-multi-connection.md), [ADR 0009](../adr/0009-http-only-scope-drop-phase4.md), [ADR 0010](../adr/0010-real-world-throughput-optimizations.md)  
**Mã nguồn:** `app/transport/http/` (`lib.rs`, `net.rs`, `h3client.rs`, `alt_svc.rs`, `parse.rs`), `app/transport/contract/`

---

## 1. Phạm vi giao thức & Adapter Contract

- Chỉ hỗ trợ **HTTP/HTTPS** (HTTP/1.1, HTTP/2 qua ALPN, HTTP/3 QUIC qua `Alt-Svc`).
- Mọi scheme/URL khác (FTP, SFTP, magnet, DRM, v.v.) trả `UnsupportedProtocol` rõ ràng, không giả vờ tải (ADR 0009, T29).
- Stack thuần Rust: `hyper` + `h2` + `quinn` + `h3` + `rustls` (crypto provider `ring`) + `rustls-platform-verifier` (Windows certificate store) chạy trên Tokio.
- `app/transport/contract/` định nghĩa `TransportAdapter` (`resolve`, `probe`, `open`, `validate_identity`, `verify`, `finalize`, `classify_error`) và `Capabilities` (`known_size`, `random_access`, `resumable`, `parallelizable`, `stable_identity`, `expected_hashes`, `multi_file`, `live`) để tách lõi khỏi tầng HTTP và phục vụ `FakeTransport` cho test.

---

## 2. Cơ chế kết nối & Tối ưu tốc độ

- **Mỗi luồng tải một kết nối vật lý riêng trên mọi giao thức (ADR 0007):**
  - `HttpConfig::max_streams_per_connection = 1` cho cả HTTP/2 và HTTP/3 (HTTP/1.1 vốn mỗi request một kết nối).
  - Với HTTP/3, mỗi kết nối QUIC dùng một **UDP endpoint riêng** (tránh nghẽn một task endpoint `quinn`).
  - Mục đích: server giới hạn theo kết nối hoặc mất gói chỉ ảnh hưởng từng kết nối riêng lẻ, không bóp chung một cửa sổ nghẽn TCP/QUIC.
- **Per-job `HttpSession`:** mỗi phiên chạy job tạo một `HttpSession` độc lập, tái sử dụng kết nối rảnh (keep-alive) trong nội bộ job và đóng khi job kết thúc; tuyệt đối không chia sẻ kết nối giữa các job khác nhau.
- **Cửa sổ nhận lớn cho đường truyền High-BDP (ADR 0010 — ưu tiên số 1 trên Internet thật):**
  - **HTTP/2 (`hyper::client::conn::http2::Builder`):** KHÔNG dùng cửa sổ mặc định 64 KiB của RFC (bị bóp cứng ~640 KiB/s ở RTT 100 ms). Đặt `initial_stream_window_size(4 MiB)`, `initial_connection_window_size(16 MiB)`, `max_frame_size(64 KiB)`. *Ghi chú triển khai (21/12/2026):* trong hyper 1.x `adaptive_window(true)` loại trừ hai window trên (bật nó sẽ đưa window về 64 KiB rồi tăng dần theo BDP ping; đặt window lại tắt adaptive) — code dùng window cố định 4/16 MiB để có tốc độ ngay từ RTT đầu, không bật `adaptive_window`.
  - **HTTP/3 (`quinn::TransportConfig`):** đặt `stream_receive_window(8 MiB)` và `receive_window(16 MiB)` để không bị nghẽn flow-control trên mạng RTT cao.
  - **HTTP/1.1 (`hyper::client::conn::http1::Builder`):** tăng `max_buf_size(2 MiB)` để đọc được nhiều byte hơn mỗi lần gọi hệ thống.
- **Cache DNS & Họ địa chỉ thắng (IPv4/IPv6) theo session (ADR 0010):**
  - `HttpSession` cache danh sách `SocketAddr` đã phân giải theo `(host, port)` với TTL `60 s` và ghi nhớ họ địa chỉ (IPv4 hay IPv6) vừa kết nối thành công gần nhất để ưu tiên thử trước cho các kết nối 2..32.
  - Tránh 31 lần `lookup_host` dư thừa và tránh lặp lại độ trễ `250 ms` Happy Eyeballs trên mọi kết nối mới khi một họ địa chỉ (thường là IPv6) chậm/bị chặn. Tự xóa cache khi kết nối thất bại.
- **TLS Session Resumption & TCP (ADR 0010):**
  - Bật `TCP_NODELAY = true`; dùng `rustls::ClientConfig` chia sẻ `ClientSessionMemoryCache` (≥ 256 entry) để các kết nối song song 2..32 tới cùng host HTTPS bắt tay **1-RTT resumption** thay vì full handshake.
- **Happy Eyeballs (RFC 8305):** xen kẽ IPv4/IPv6 (stagger `250 ms`) ở lần kết nối đầu khi chưa có họ địa chỉ thắng trong cache.
- **Lựa chọn giao thức:** H2 và H3 là lựa chọn tương thích, không mặc định nhanh hơn. Chỉ thử HTTP/3 khi origin quảng bá `Alt-Svc: h3` cùng host; probe lỗi fallback ngay về TCP không trừ retry budget. Giữ protocol tốt trong session, không lặp probe.

---

## 3. Discovery, Probe & Validator

- **Không dùng HEAD làm nguồn sự thật:** request tải đầu tiên (`GET` + `Range: bytes=<offset>-` + `Accept-Encoding: identity`) đồng thời là probe và luồng dữ liệu đầu tiên.
- **Xử lý mã trạng thái:**
  - `206 Partial Content`: chỉ chấp nhận khi `Content-Range`, độ dài và encoding hợp lệ.
  - `200 OK`: tận dụng luôn response làm single stream (không hủy để tải lại vô ích).
  - `416 Range Not Satisfiable`: kiểm tra kích thước thực tế và trường hợp file rỗng (`*/0`); không coi 416 là hoàn thành.
  - Không rõ độ dài (unknown length): tải đến EOF hợp lệ, progress indeterminate.
- **Điều kiện tải song song & Resume an toàn:**
  - Bắt buộc có **strong validator**: strong `ETag` (kèm `If-Range`) hoặc `Last-Modified` mạnh theo RFC 9110 §8.8.2.2 (`Date - Last-Modified >= 60 s`).
  - Không coi weak ETag, tên file hay size đơn lẻ là bằng chứng. Thiếu bằng chứng → single stream, không ghép mù quáng.
  - Nếu giữa chừng Range trả `200`, sai `Content-Range`, trả gzip bất ngờ hoặc đổi validator → dừng ghép, giữ `.part`, yêu cầu người dùng quyết định (Restart).

---

## 4. Bảo mật & Xử lý lỗi mạng/server

### Bảo mật bắt buộc
- Bắt buộc xác minh chứng chỉ TLS và hostname qua Windows certificate store; không bỏ qua TLS (R24).
- Chuẩn hóa scheme/host nhưng giữ nguyên query/path có chữ ký; che credential/token/query nhạy cảm trong log.
- Redirect tối đa **10 lần**, phát hiện vòng lặp.
- Không gửi `Authorization`/`Cookie` sang origin khác; chặn downgrade HTTPS → HTTP có credential; chặn redirect bất ngờ từ public origin sang loopback/private/link-local/CGNAT.

### Bảng xử lý lỗi mạng & server

| Tình huống | Hành vi |
|---|---|
| DNS/connect timeout, reset, 408, 500/502/503/504 | Retry có giới hạn từ offset an toàn; nếu OS offline → chính sách mất mạng 20 s |
| 429 / `Retry-After` | Tôn trọng thời gian server; giảm concurrency toàn origin; không né quota |
| 401 / 403 | `ACTION_REQUIRED` hỏi auth/URL mới; không retry mù |
| 404 / 410 | `FAILED` (`RESOURCE_UNAVAILABLE`), giữ `.part` |
| 416 | Revalidate size/identity; chỉ verify nếu đã đủ byte |
| Lỗi TLS / certificate | Dừng, báo lỗi; không tắt xác minh |
| Range bị bỏ qua / identity đổi | Không ghi tiếp vào `.part`; hỏi Restart |
| URL hết hạn / đổi IP | Giữ `.part`, cho `UpdateUrl`; chỉ resume khi xác minh cùng resource |
| Server đóng sớm / thiếu byte | Retry phần thiếu nếu resumable; nếu không hỏi Restart |
| Redirect loop / unsupported scheme | `FAILED` hoặc `ACTION_REQUIRED`, không lặp vô hạn |

---

## 5. Tham số mặc định tầng Mạng & Giao thức

| Tham số | Mặc định (D) |
|---|---|
| `connect_timeout` | `10 s` |
| `response_timeout` (headers) | `30 s` |
| `max_redirects` | `10` |
| `max_streams_per_connection` (H2/H3) | `1` (mỗi luồng 1 kết nối vật lý) |
| HTTP/2 window (stream / conn / max frame) | `4 MiB` / `16 MiB` / `64 KiB` cố định (không `adaptive_window` — loại trừ nhau trong hyper, ADR 0010) |
| HTTP/3 window (stream / conn) | `8 MiB` / `16 MiB` (ADR 0010) |
| HTTP/1.1 `max_buf_size` | `2 MiB` (ADR 0010) |
| Session DNS & winning-family cache TTL | `60 s` (xóa ngay khi connect lỗi, ADR 0010) |
| TLS session resumption cache | `≥ 256` entries (dùng chung trong `HttpTransport`, ADR 0010) |
| Happy Eyeballs stagger | `250 ms` (chỉ lần đầu chưa có cache) |
