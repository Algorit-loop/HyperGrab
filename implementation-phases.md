# HyperGrab — Kế hoạch triển khai 3 Phase

**Tài liệu nguồn (Source of Truth):** [fast-download-engine-spec.md](file:///e:/MyProject/HyperGrab/fast-download-engine-spec.md) (bản 1.4, ADR 0009)  
**Mục tiêu:** Chia toàn bộ đặc tả sản phẩm HTTP/HTTPS gọn nhẹ thành **3 Phase** nối tiếp nhau, tối ưu cho cả **lập trình viên** và **AI coding agent** thực thi theo từng bước có kiểm chứng. **Hoàn thành Phase 3 = Hoàn thiện bản v1.0 HTTP/HTTPS sẵn sàng dùng cá nhân/nội bộ.** *(Phase 4 Multi-Protocol & Proxy đã bỏ theo ADR 0009 để giữ dự án nhỏ/vừa, dễ kiểm soát.)*

---

## Quy tắc làm việc cho Người & AI

1. **Đọc trước khi code:** Trước mỗi phiên làm việc, đọc [fast-download-engine-spec.md](file:///e:/MyProject/HyperGrab/fast-download-engine-spec.md) và đúng Phase đang làm.
2. **Không tự ý sửa yêu cầu `C` (R01–R15):** Mọi hành vi cốt lõi (Windows 10/11, chờ mất mạng 20s, chỉ Resume thủ công, nút X thoát hẳn, giữ file `.part` vô hạn, v.v.) là bất biến. Nếu cần đổi mặc định `D`, phải ghi nhận rõ lý do (ADR).
3. **Không nhảy cóc Phase:** Chỉ sang Phase tiếp theo khi **toàn bộ tiêu chí hoàn thành (Exit Gate)** và test bắt buộc của Phase hiện tại đã pass.
4. **Cập nhật tiến độ trực tiếp:** Đánh dấu `[x]` vào từng mục khi code xong và đã chạy test xác minh.
5. **Môi trường tự chứa:** coi thư mục dự án như một VM, không cài gì ra ngoài (toolchain ở `.toolchain/`, kích hoạt bằng `env.sh`/`env.ps1`). Xem [docs/DEV_ENVIRONMENT.md](docs/DEV_ENVIRONMENT.md).
6. **Tách biệt ranh giới kiến trúc:** `ui/` không giữ transfer state; `core/` là source of truth; không dùng blocking I/O trong Tokio runtime; không log secret/token/signed URL.

---

## Tổng quan 3 Phase

| Phase | Tên | Phạm vi (theo §12 Spec) | Kết quả bàn giao (Deliverable) |
|---|---|---|---|
| **Phase 1** | **Core Foundation & Safe Single-Stream HTTP** | Roadmap 1 + 2 | Lõi Rust chạy độc lập (CLI/test harness): State Machine, SQLite WAL, Storage NTFS sparse + atomic finalize, HTTP/HTTPS single-stream an toàn, recovery 20s & crash-safe. |
| **Phase 2** | **Adaptive Parallel Engine & Desktop UI (P0 Complete)** | Roadmap 3 + 4 + 5 | Động cơ tải song song tốc độ cao (Range, dynamic chunk, adaptive controller, H1/H2/H3, hàng đợi 1 file) + **App Desktop Windows hoàn chỉnh** (Tauri + React + TS), đạt toàn bộ T01–T30 & Benchmark K1–K7. |
| **Phase 3** | **HTTP/HTTPS v1.0 Hardening, Diagnostics & Windows Packaging** | Roadmap 6 (v1.0) | Hoàn thiện sản phẩm v1.0 HTTP/HTTPS dùng cá nhân/nội bộ: Windows Toast Notification, log rotation + Export Sanitized Diagnostics, security audit & fuzz test, bộ cài MSI/NSIS Windows 10/11 & Release Gate v1.0. |

---

# PHASE 1: Core Foundation & Safe Single-Stream HTTP

**Mục tiêu:** Xây dựng nền móng vững chắc, bảo toàn dữ liệu 100% trước khi tối ưu tốc độ. Kết thúc Phase 1, engine có thể tải file HTTP/HTTPS single-stream qua CLI/API, chịu được mất mạng 20s, pause/resume/cancel, tắt app đột ngột (kill process) và tự đối soát an toàn khi khởi động lại.

## 1.1 Khởi tạo Workspace & Kiến trúc lõi
- [x] Khởi tạo Cargo workspace tại gốc dự án với các crate/module theo §8:
  - `app/core/` (`job`, `queue`, `scheduler`, `adaptive`, `recovery`, `resource`)
  - `app/transport/contract/` & `app/transport/http/`
  - `app/storage/`
  - `app/persistence/`
  - `app/platform/windows/`
  - `app/application/` (Command/Query/Event bus)
  - `app/tests/` (unit, integration, fault injection)
- [x] Định nghĩa `TransportAdapter` trait, `ResourceDescriptor`, `Capabilities` flags (`known_size`, `random_access`, `resumable`, `parallelizable`, `stable_identity`, `expected_hashes`, `multi_file`, `live`), `ErrorClass`.
- [x] Tạo `FakeTransport` (mock server/stream có thể tiêm lỗi: disconnect, timeout, 429, đổi ETag, short body) để test độc lập.

## 1.2 State Machine & Serialized Command Bus
- [x] Cài đặt State Machine đầy đủ theo §5: `QUEUED`, `ANALYZING`, `DOWNLOADING`, `RETRYING`, `WAITING_FOR_NETWORK`, `PAUSED`, `INTERRUPTED`, `ACTION_REQUIRED`, `FAILED`, `VERIFYING`, `FINALIZING`, `COMPLETED`, `CANCELLED_KEEP`, `CANCELLED_DELETE`.
- [x] Tách riêng `state` và `reason_code`; mọi command (`CreateJob`, `Start`, `Pause`, `Resume`, `Cancel(Keep|Delete)`, `Restart`, `UpdateUrl`, `ReorderQueue`, `PauseAll`, `ResumeAll`, `RemoveHistory`, `SetPreferences`, `GetSnapshot`, `Shutdown`) được tuần tự hóa theo từng job.
- [x] Gắn `generation` + `lease_id` + `CancellationToken` cho mọi transfer để loại bỏ callback cũ/ghost transfer (T24).
- [x] Event bus có `sequence_number` (`JobStateChanged`, `ProgressUpdated`, `NetworkStateChanged`, `RetryScheduled`, `UserActionRequired`, `StorageError`, `JobCompleted`).

## 1.3 Persistence (SQLite WAL) & Data Model
- [x] Khởi tạo SQLite tại `%LOCALAPPDATA%\HyperGrab\hypergrab.db` với `PRAGMA journal_mode=WAL;`, `PRAGMA foreign_keys=ON;`, hỗ trợ migration có backup.
- [x] Tạo schema theo §8.1:
  - `jobs` (UUID, generation, adapter, state, reason, queue_order, target_path, staging_path, bytes_total nullable, timestamps)
  - `resources` (original/final URL được bảo vệ, size nullable, `etag` nullable, `last_modified` nullable, `content_encoding` nullable, checksum, `auth_ref`, capabilities)
  - `extents` (job_id, generation, `[start, end)`, durable_offset, `digest` (bỏ trống từ ADR 0008), status)
  - `checkpoints`, `preferences`, `history_events` (bounded, sanitized)
- [x] Dùng 64-bit offset/size xuyên suốt (hỗ trợ file >4 GB / 10 GB+).
- [x] Tách bạch 3 bộ đếm `received` / `written` / `durable`; chỉ cập nhật DB `durable` **sau khi** dữ liệu đã được ghi vào file. *(ADR 0008: không còn `flush/sync` — kiểu Chrome.)*

## 1.4 Windows Storage, File Safety & Finalize
- [x] Tạo file tạm cùng thư mục đích: `<name>.<job-id>.part`.
- [x] Cài đặt positional writes trên Windows (`std::os::windows::fs::FileExt`), bật NTFS sparse (`FSCTL_SET_SPARSE`) khi cần, giữ share mode hạn chế rename/delete ngoài ý muốn trong lúc đang ghi.
- [x] Kiểm tra dung lượng trống (`GetDiskFreeSpaceExW`) trước khi tải; bắt `ERROR_DISK_FULL`, `ERROR_ACCESS_DENIED`, ổ rời bị tháo → `FAILED`/`STORAGE_ERROR`, giữ nguyên `.part`.
- [x] Sanitize tên file server trả về: chặn path traversal (`..`), ADS (`:`), ký tự/tên reserved Windows (`CON`, `PRN`, `AUX`, `NUL`, `COM1..9`, `LPT1..9`), trailing dot/space, kiểm tra path length và symlink/junction/reparse point.
- [x] Chống trùng tên (R10): reserve tên trong app + publish bằng `MoveFileExW` **không** bật `MOVEFILE_REPLACE_EXISTING`, tự thử suffix `file (1).ext`, `(2)`...
- [x] ~~Tính fast hash BLAKE3 cho mỗi durable chunk~~ — **bỏ theo ADR 0008 (20/12/2026)**: Resume chỉ kiểm tra `.part` tồn tại / đúng file / đủ dài; T13 đối soát theo tên + kích thước. Spec 1.2 / ADR 0006: bỏ `LocatePartial`/`LocateCompleted`; `.part` mất/sửa → dừng & báo lỗi (Restart/Hủy).
- [x] Startup reconciliation: đối soát file/DB khi mở lại app (kể cả crash giữa rename và DB commit); **không bao giờ tự Resume** job cũ khi mở lại (R06).

## 1.5 Windows Platform & Chính sách mất mạng 20 giây
- [x] Single-instance OS mutex (tránh 2 instance ghi đè DB).
- [x] Lưu/đọc secret (credential, signed URL) bằng Windows Credential Manager / DPAPI; tuyệt đối không lưu plaintext vào DB hay log.
- [x] Lắng nghe Windows network event (debounce 1s + fallback check 2–5s) để phân biệt mất mạng OS với server stall.
- [x] Cài đặt quy tắc **20 giây** (R02, R03, §6.1):
  - `t=0`: dừng transfer, flush & lưu checkpoint ngay, vào `WAITING_FOR_NETWORK` đếm ngược 20s.
  - Mạng lại trong 20s → `PAUSED` (`NETWORK_RECOVERED`), **không tự Resume**.
  - Hết 20s → `INTERRUPTED` (`NETWORK_TIMEOUT`), giữ `.part` vô hạn.
  - Các job `QUEUED` giữ nguyên trạng thái nhưng khóa auto-dispatch cho tới khi người dùng bấm Resume/Resume All.
- [x] Xử lý `Shutdown` (nút X): ngừng nhận job, dừng transfer, flush/checkpoint trong grace 10s, đóng DB sạch, thoát tiến trình hoàn toàn (R05, R07).

## 1.6 Pure-Rust HTTP/HTTPS Single-Stream Transport
- [x] Dùng `hyper` + `rustls` + `rustls-platform-verifier` (Windows cert store) trên Tokio.
- [x] Bắt buộc verify TLS & hostname; không bỏ qua TLS (R24); chặn downgrade HTTPS → HTTP có credential; chặn redirect bất ngờ từ public sang loopback/private/link-local.
- [x] Xử lý redirect (tối đa 10, phát hiện vòng lặp), không gửi `Authorization`/`Cookie` sang origin khác.
- [x] Probe nhẹ (`Accept-Encoding: identity`, thử `Range: bytes=0-0` hoặc GET trực tiếp với file nhỏ); xử lý đúng 200, 206, 416, unknown length (EOF hợp lệ), file rỗng.
- [x] Xử lý lỗi HTTP chuẩn (§6.2): 401/403 (`ACTION_REQUIRED`), 404/410 (`FAILED`), 429/503 (`Retry-After`), timeout/5xx (backoff 1/2/4/8/16s + jitter, giới hạn 5 lần/unit và 20 lần/job).
- [x] Kiểm tra validator khi Resume: nếu server không hỗ trợ Resume hoặc validator thay đổi → giữ `.part`, chuyển `ACTION_REQUIRED` hỏi người dùng trước khi tải lại (R08).
- [x] Trả lỗi `UnsupportedProtocol` rõ ràng cho URL ngoài HTTP/HTTPS (chuẩn bị cho Phase 3).

## 1.7 Exit Gate — Phase 1
- [x] Viết và chạy pass bộ test đơn vị cho State Machine, interval map, filename sanitizer, SQLite migration.
- [x] Viết và chạy pass các bài fault-injection test liên quan: **T02, T03, T06, T07, T09, T10, T11, T12, T13, T14, T15, T16, T17, T21, T22, T23, T24, T26, T27, T28, T29, T30**.
- [x] Test chạy thực tế bằng CLI harness: tải file 100 MiB+, kill process giữa chừng, mở lại, manual resume, verify SHA-256 khớp 100%.

> **Trạng thái Phase 1: HOÀN THÀNH (16/12/2026).** `cargo test --workspace`: 107 pass / 0 fail. Chi tiết đối chiếu T-ID, quyết định kỹ thuật và giới hạn đã biết: [docs/PHASE1_REPORT.md](docs/PHASE1_REPORT.md), [docs/adr/](docs/adr/). Môi trường tự chứa: [docs/DEV_ENVIRONMENT.md](docs/DEV_ENVIRONMENT.md).
>
> **Gợi ý prompt cho AI khi bắt đầu Phase 1:**  
> *"Đọc `fast-download-engine-spec.md` và `implementation-phases.md`. Hãy thực hiện lần lượt mục 1.1 đến 1.3 của Phase 1, kèm unit test và chạy `cargo test` xác nhận pass trước khi báo cáo."*

---

# PHASE 2: Adaptive Parallel Engine & Desktop UI (P0 Complete)

**Mục tiêu:** Đạt tốc độ tối đa theo chuẩn kỹ thuật (tải song song thông minh trong từng file, hàng đợi tải lần lượt 1 file, HTTP/1.1–2–3) và hoàn thiện **ứng dụng Desktop Windows dùng được ngay** với Tauri + React + TypeScript. Kết thúc Phase 2, toàn bộ P0 hoàn chỉnh và đạt chuẩn benchmark.

## 2.1 Parallel HTTP Range & Extent Scheduler
- [x] Xác minh điều kiện parallel an toàn (§4.1): strong `ETag` / `If-Range` hoặc `Last-Modified` đạt chuẩn RFC 9110 §8.8.2.2 (`Date - Last-Modified >= 60s`). Thiếu bằng chứng → tự động fallback single-stream.
- [x] Shared interval queue quản lý khoảng `[start, end)` nửa mở, chuyển đổi chính xác sang HTTP `Range: bytes=start-(end-1)`.
- [x] Dynamic chunk sizing: `size = clamp(worker_goodput * target_duration, 512 KiB, 64 MiB)` với `initial = 4 MiB`, `target_duration = 2–5s` (D: 3 s).
- [x] Worker stealing / tail handling: worker nhanh nhận thêm vùng chưa cấp; gần cuối file giảm concurrency, ưu tiên vùng thiếu, không tạo request dư; không sửa range request đang chạy (chỉ cắt có kiểm soát tại offset đã commit nếu đáng lợi).
- [x] Phát hiện và từ chối ghép dữ liệu nếu giữa chừng server trả 200, sai `Content-Range`, trả gzip bất ngờ, hoặc đổi validator (T04, T05).

## 2.2 Adaptive Controller, Protocol Selection & Buffer Pool
- [x] Bộ đo metrics: goodput thực (unique accepted bytes/s, không tính byte retry), TTFB, RTT, stall, tỷ lệ lỗi, writer queue depth, disk throughput, memory pressure; EWMA cho hiển thị. *(Spec 1.3: quyết định số luồng dùng cửa sổ đo 0.5 s, lấy mẫu 250 ms — xem 2.5.1.)*
- [x] Probing / hill climbing với hysteresis và cooldown; trần per-job 32, global 64. *(Spec 1.3: mở ngay 8 luồng, lần thử đầu ×4, sau đó ×2, ngưỡng lợi 10%; per-origin 32 — xem 2.5.1.)*
- [x] Giảm concurrency ngay khi goodput giảm, gặp 429/503, lỗi tăng hoặc disk backpressure.
- [x] Hỗ trợ đầy đủ HTTP/1.1, HTTP/2 (`h2`) và HTTP/3 (`quinn` + `h3`) trong `transport/http/`; cache lựa chọn protocol tốt theo origin & network context trong session, không lặp probe.
- [x] Bounded memory buffer pool toàn app (**128 MiB**): áp dụng backpressure ngược về socket reader khi đĩa ghi chậm; xác minh chạy ổn với file **10 GB+** không tăng RAM hay tràn số 32-bit (T25).

## 2.3 Global Queue (1 file tại một thời điểm — R12/R13 sửa 17/12/2026)
- [x] Global queue FIFO (cho phép đổi thứ tự), **chỉ 1 job active** (cố định, không cấu hình); các job khác `QUEUED` và tự chạy lần lượt; job `PAUSED`/`FAILED`/`INTERRUPTED` nhường slot; `VERIFYING`/`FINALIZING` giữ slot để bảo vệ disk I/O.
- [x] **Per-job connection pool**: mỗi job dùng pool riêng, không chia sẻ kết nối TCP/H2/H3 giữa các job khác nhau để tránh head-of-line blocking khi điều tiết tốc độ.
- [x] File đang tải dùng **toàn bộ băng thông** (không chia giữa các download); hỗ trợ tùy chọn giới hạn tốc độ toàn cục (R21) bằng receive-side token bucket áp cho job đang chạy.
- [x] Quản lý chung `per-origin concurrent request` (mặc định 32 từ Spec 1.3; trước: 16) và `Retry-After` toàn app; chờ `Retry-After > 30s` nhường slot queue.

## 2.4 Desktop UI (Tauri + React + TypeScript)
- [x] Khởi tạo ứng dụng Tauri gắn với Rust core qua Tauri commands & events; UI đọc `GetSnapshot` khi khởi động/reconnect rồi nhận stream event có sequence number; throttle cập nhật progress UI ở **2–4 lần/giây**.
- [x] **Màn hình chính:**
  - Ô dán URL đơn / batch paste (nhiều dòng), chọn thư mục lưu (mặc định `Downloads`), nút Download. *(20/12/2026: bỏ khối tùy chọn nâng cao — tên file / SHA-256 / Authorization / Cookie; auth chỉ hỏi khi gặp 401/403.)*
  - Danh sách Active / Queued / History hiển thị: tên file, kích thước (hoặc indeterminate), thanh tiến độ (byte unique/durable, không bao giờ hiện 100% trước verify/finalize), tốc độ goodput, ETA theo EWMA (`--` khi chưa biết), trạng thái & reason code.
  - Điều khiển: `Pause`, `Resume`, `Cancel`, `Restart`, `Pause All`, `Resume All`, sắp xếp thứ tự queue (nút `↑`/`↓`, không dùng drag & drop), `Open File` / `Open Folder` (chỉ khi file tồn tại; không tự chạy executable), `Remove History` (không xóa file đã tải).
  - Hiển thị nhãn phân biệt rõ `Verified checksum` vs `Transfer complete (no external checksum)`.
- [x] **Đầy đủ hộp thoại bắt buộc (§9, Spec 1.2):**
  1. Cancel: `Giữ dữ liệu / Xóa dữ liệu / Quay lại` (R04).
  2. Restart: xác nhận mất tiến trình cũ.
  3. Resume không khả dụng / Resource changed: hỏi Restart hay giữ partial (R08).
  4. Auth / Update URL (401/403 hoặc URL hết hạn).
  5. Disk full / Storage error (R09).
  6. File integrity / Checksum mismatch / Partial bị mất hoặc sửa (hành vi giống Chrome: báo lỗi + Restart/Hủy, đã bỏ Locate theo ADR 0006).
  7. Force Exit warning khi bấm X mà checkpoint chưa flush xong quá 10s.
- [x] **Settings & Diagnostics:**
  - Settings tối giản: thư mục lưu mặc định, giới hạn tốc độ toàn cục, bật/tắt Windows notification (lưu preference; toast thật triển khai ở Phase 3), tùy chọn không tự khởi động cùng Windows (mặc định tắt).
  - Bảng Advanced Diagnostics: hiển thị protocol đang dùng (H1/H2/H3), số stream, goodput, retry count, reason code.

## 2.5 Benchmark Harness & Nghiệm thu P0
- [x] Dựng local test server kiểm soát được (chỉ dùng cho test): hỗ trợ fixture có SHA-256, shaping bandwidth/RTT/loss, per-connection cap, rate limit 429, H1/H2/H3.
- [x] Chạy benchmark theo §11.2 (≥ 5 lần/case, thứ tự ngẫu nhiên, median/p95) so với `curl` và `aria2c`. Lần đo 18/12/2026 (trước Spec 1.3): 86.4% aria2c khi link ổn định, x2.37 curl khi server giới hạn mỗi kết nối → dẫn tới Spec 1.3 (mục 2.5.1). Số liệu mới: [docs/PHASE2_BENCHMARK.md](docs/PHASE2_BENCHMARK.md).

## 2.5.1 Tối đa hóa tốc độ (Spec 1.3, ADR 0007 — 19/12/2026)
Code đã xong; đánh dấu `[x]` sau khi chạy `run-checks.ps1` (test pass + `hg-bench` đạt mục tiêu).
- [ ] P1 — Mỗi luồng một kết nối vật lý riêng cả với HTTP/2 và HTTP/3 (`max_streams_per_connection = 1`, mỗi kết nối QUIC một UDP endpoint).
- [ ] P2 — Controller "mở rộng ngay": 8 luồng với file ≥ 8 MiB, lần thử đầu ×4 rồi ×2, cửa sổ đo 0.5 s (mẫu 250 ms), ngưỡng lợi 10%, giữ 10 s; reset/timeout không giảm số luồng.
- [ ] P3 — Trần 32 request/origin (trước 16), 32/job, 64 toàn app.
- [ ] P4 — Chia việc ngay lúc bắt đầu (không chờ đo tốc độ khi còn ≥ 2 chunk), ngưỡng chia đoạn cuối 300 ms; luồng bị chia dừng đúng giới hạn mới (không tính băng thông byte thừa).
- [ ] P5 — Cắt luồng treo tương đối (5 s không có byte khi luồng khác vẫn nhận) hoặc chậm < 15% trung vị sau 3 s; lỗi reset đơn lẻ giao lại ngay cho kết nối mới, backoff toàn job chỉ cho 5xx/429 hoặc khi mọi luồng lỗi.
- [ ] P6 — Gộp gói thành lệnh ghi ≤ 512 KiB; checkpoint nền mỗi 5 s / 16 MiB (cả tải một luồng); SQLite `synchronous=NORMAL`.
- [ ] P8 — An toàn dữ liệu kiểu Chrome (ADR 0008): bỏ fsync, bỏ BLAKE3 (crate `blake3` gỡ khỏi workspace), Resume không đọc lại `.part`.
- [ ] P9 — UI bỏ khối tùy chọn nâng cao khi thêm tải (tên file / SHA-256 / Authorization / Cookie).
- [ ] P7 — Benchmark K1–K7 (`hg-bench`, cấu hình mặc định sản phẩm, server giới hạn theo kết nối, URL `127.0.0.1`, đo hoàn tất bằng sự kiện `JobCompleted`).
- [ ] Nghiệm thu: K1 ≥ x10 curl · K2 ≥ x5 · K3 ≥ 98% curl · K4 ≤ +10 ms · K5 ≤ 1 s · K6 H2/H3 ≥ 80% H1 · K7 hàng đợi ≥ 85% giới hạn.
  - Kết quả `run-checks` 20/12/2026 (5 vòng): K1 x20.7 ✔ · K2 x15.1 ✔ · **K3 94.4% ✘ (chưa đạt; lần đo trước 102.8% → dao động lớn, S2 HyperGrab mở 25 request/peak 10 stream và retx 1356 KiB trong khi curl 1 kết nối đã bão hòa link)** · K4 −29.9 ms ✔ · K5 0.82 s ✔ · K6 H2 55.4 / H3 52.2 vs H1 54.3 MiB/s ✔ · K7 97% giới hạn, 0 overlap ✔. Còn lại: giảm tải thừa/số luồng khi link đã bão hòa (K3) rồi đo lại, nên tăng `--runs` để giảm nhiễu.

## 2.5.2 Tối ưu tốc độ thực tế 3 tầng (Spec 1.5, ADR 0010 — 21/12/2026)
Code đã xong 21/12/2026 (build sạch, unit test `hg-core`/`hg-transport-http`/`hg-application` pass); đánh dấu `[x]` sau khi chủ dự án chạy `run-checks.ps1`.
- [ ] T1 — Transport ([docs/spec/01](docs/spec/01-network-transport.md)): H2 `adaptive_window` + window 4/16 MiB + frame 64 KiB; H3 window 8/16 MiB; H1 `max_buf_size` 2 MiB; cache DNS + họ địa chỉ thắng 60 s trong `HttpSession` (xóa khi connect lỗi); TLS resumption cache 256 (`app/transport/http/src/{lib,net,h3client}.rs`).
- [ ] T2 — Scheduler ([docs/spec/02](docs/spec/02-scheduler-adaptive.md)): upfront split đều 8 dải lớn (`ExtentScheduler::split_upfront`); steal ≥ 500 ms (300 ms nếu victim < 4 MiB/s), không steal khi cả file còn < 500 ms; stagger 10 ms khi mở ≥ 8 kết nối một lúc (`app/core/src/scheduler/{chunk,extent}.rs`, `app/application/src/transfer.rs`).
- [ ] T3 — Buffer ([docs/spec/03](docs/spec/03-buffer-storage.md)): gộp ghi ≤ 1 MiB, `writer_queue = 64`, `ev_tx = 256`.
- [ ] Nghiệm thu: `cargo test --workspace` pass + K1–K7 đạt (đặc biệt K3 ≥ 98% curl sau fix steal).

## 2.6 Exit Gate — Phase 2
- [x] **Toàn bộ 30 bài test T01–T30 pass 100%** (bao gồm T01, T04, T05, T08, T18, T19, T20, T25) — `cargo test --workspace`: 143 pass / 0 fail / 1 ignored (chạy lại `run-checks` 20/12/2026 sau ADR 0008: UI build, Rust build, test, benchmark, build app GUI đều OK; riêng K3 chưa đạt, xem 2.5.1).
- [x] Báo cáo benchmark đạt ngưỡng mục tiêu (hoặc ghi rõ nguyên nhân + tuning) — K3 94.4% < 98% đã ghi nguyên nhân (mở 8 luồng ngay theo ADR 0007) và chờ quyết định chủ dự án, xem [docs/PHASE2_BENCHMARK.md](docs/PHASE2_BENCHMARK.md) và [docs/PHASE2_REPORT.md](docs/PHASE2_REPORT.md).
- [x] Build được app Windows Tauri chạy thực tế, không deadlock khi Pause/Cancel/Exit, không giữ tiến trình ngầm sau khi bấm X. *(17/12/2026: chạy `target/debug/hypergrab.exe` thật, điều khiển UI qua WebView2 DevTools + server HTTP cục bộ giới hạn ~1–3 MiB/s. Reorder ↑/↓, Pause/Resume, Cancel giữ/xóa .part, Khôi phục, và đóng cửa sổ (WM_CLOSE như nút X) khi đang tải: thoát sau ~0,57 s, không còn tiến trình `hypergrab`/`msedgewebview2` nào. Đã sửa lỗi build: bật feature `custom-protocol` mặc định ở `app/desktop/Cargo.toml` để exe nhúng `ui/dist` thay vì trỏ `localhost:1420`.)*

> **Gợi ý prompt cho AI khi bắt đầu Phase 2:**  
> *"Phase 1 đã hoàn tất. Đọc `fast-download-engine-spec.md` và mục 2.1–2.3 của `implementation-phases.md`. Hãy triển khai Parallel HTTP Range, Dynamic Chunk Scheduler, Adaptive Controller và Queue 1 file, đảm bảo pass T01, T04, T05, T18, T19, T20, T25."*

---

# PHASE 3: HTTP/HTTPS v1.0 Hardening, Diagnostics & Windows Packaging

**Mục tiêu:** Hoàn thiện bản **v1.0 HTTP/HTTPS** dùng cá nhân/nội bộ ổn định hằng ngày: Windows Toast Notifications, log rotation & Export Diagnostics, siết chặt bảo mật/độ tin cậy và đóng gói bộ cài Windows 10/11. *(Phase 4 Multi-Protocol & Proxy đã bỏ theo ADR 0009.)*

## 3.1 Security Hardening, Notifications, Diagnostics & Logging
- [ ] Windows Toast Notifications thật khi hoàn tất (`JobCompleted`) hoặc cần xử lý (`UserActionRequired`), tuân theo cấu hình `notifications` trong Settings.
- [ ] Local log rotation tại `%LOCALAPPDATA%\HyperGrab\logs\` (mặc định **5 × 10 MiB**), kiểm tra bộ lọc redaction (không bao giờ lọt `Authorization`, `Cookie`, mật khẩu, token, query có chữ ký).
- [ ] Tính năng **Export Sanitized Diagnostics** trong UI để hỗ trợ debug không lộ bí mật.
- [ ] Security audit & fuzz test:
  - Tên file độc hại (Unicode tricks, case-insensitive collision, reserved names, ADS, junction/reparse point, path traversal).
  - Redirect loop & SSRF/redirect từ public sang private/loopback network.
  - Destructive operation (`Cancel Delete`, `Restart`) luôn xác minh ownership của job trước khi xóa.
- [ ] Đảm bảo app không yêu cầu quyền Administrator mặc định và không gửi telemetry ra ngoài (R18).

## 3.2 Windows Packaging & Release Gate (v1.0 HTTP/HTTPS)
- [ ] Đóng gói installer Windows 10/11 (MSI / NSIS qua Tauri bundler):
  - Installer/Uninstaller **không xóa** file người dùng đã tải.
  - Uninstaller giữ nguyên hoặc hỏi rõ trước khi xóa `%LOCALAPPDATA%\HyperGrab\`.
  - Mục tiêu v1.0 dùng cá nhân/nội bộ (chưa bắt buộc code signing công khai).
- [ ] Kiểm tra tương thích thực tế trên máy thật **Windows 10 / Windows 11** (cả ổ HDD/SATA và NVMe, test rút mạng/đổi Wi-Fi thật). *(Không tạo ngoại lệ riêng cho Sleep/Wake; quy chung về cơ chế timeout/mất mạng hiện tại.)*
- [ ] Rà soát toàn bộ dependency, license (Rust crates + npm packages) và cập nhật tài liệu danh sách giao thức được hỗ trợ đúng với thực tế build.

## 3.3 Exit Gate — Phase 3 (Release v1.0 HTTP/HTTPS)
- [ ] Toàn bộ regression test **T01–T30** đều **PASS**.
- [ ] Báo cáo benchmark đầy đủ, không có lỗi mất dữ liệu hay corrupt file trong mọi kịch bản fault injection.
- [ ] Security checklist, license review và cài đặt/gỡ bỏ trên Windows 10/11 hoàn tất không lỗi.
- [ ] **Bản v1.0 HTTP/HTTPS sẵn sàng sử dụng (Release Ready).**
