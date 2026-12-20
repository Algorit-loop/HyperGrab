# Báo cáo hoàn thành Phase 2 — Adaptive Parallel Engine & Desktop UI (P0 Complete)

**Ngày:** 20/12/2026 · **Spec:** bản 1.3 (ADR 0004–0008 — hàng đợi 1 file, file kiểu Chrome, tối đa tốc độ đa kết nối, an toàn dữ liệu kiểu Chrome) · **Toolchain:** Rust `x86_64-pc-windows-gnu` + Node/Vite + `aria2c 1.37.0` (tự chứa trong `.toolchain/`)  
**Kết quả kiểm thử:** `cargo test --workspace` → **143 test pass, 0 fail, 1 ignored** (test Credential Manager `#[ignore]` chạy opt-in).  
**UI Build:** `npm run build` (`tsc --noEmit && vite build`) → pass sạch.  
**Benchmark:** [docs/PHASE2_BENCHMARK.md](PHASE2_BENCHMARK.md) (`hg-bench --runs 5 --report docs/PHASE2_BENCHMARK.md`).

> **Cập nhật 19/12/2026 (Spec 1.3, ADR 0007 — tối đa hóa tốc độ):** phần mô tả 2.1–2.3 bên dưới là trạng thái lúc báo cáo 18/12.
> Nay: mỗi luồng một kết nối riêng cả với HTTP/2/HTTP/3; controller mở ngay 8 luồng, lần thử đầu ×4 (→ 32), sau đó ×2, đo theo cửa sổ 0.5 s
> (không còn hill-climbing 3 s / 5%); trần 32/origin; chia việc ngay lúc bắt đầu, ngưỡng chia đoạn cuối 300 ms; cắt luồng treo/chậm tương đối;
> lỗi reset đơn lẻ được giao lại ngay; gộp gói ghi 512 KiB; checkpoint nền 5 s / 16 MiB; SQLite `synchronous=NORMAL`. Benchmark mới (K1–K7) thay
> cho bảng cũ trong [PHASE2_BENCHMARK.md](PHASE2_BENCHMARK.md). `cargo test --workspace`: 143 pass / 0 fail / 1 ignored.
> **20/12/2026:** UI bỏ khối "tùy chọn nâng cao" khi thêm tải (tên file / SHA-256 / Authorization / Cookie); auth chỉ hỏi qua dialog khi gặp 401/403.
> **20/12/2026 (ADR 0008):** an toàn dữ liệu kiểu Chrome — bỏ fsync, bỏ BLAKE3, Resume không đọc lại `.part` (chỉ kiểm tra tồn tại / đúng file / đủ dài).
> **Kết quả `run-checks` 20/12/2026 (11.8 phút):** UI build, Rust build, `cargo test --workspace` (143 pass / 0 fail / 1 ignored), benchmark và build app GUI đều OK.
> Benchmark K1–K7: K1 x20.7, K2 x15.1, K4 −29.9 ms, K5 0.82 s, K6 và K7 (97%, 0 overlap) đạt; **K3 = 94.4% (< 98%) chưa đạt** (lần đo trước 102.8%, dao động lớn; HyperGrab mở thừa luồng/retx 1356 KiB khi link đã bão hòa bởi 1 kết nối). Chi tiết: [PHASE2_BENCHMARK.md](PHASE2_BENCHMARK.md).
> Mục 1–3 đã cập nhật theo Spec 1.3 / ADR 0008 và số liệu 20/12.
> **21/12/2026 (Spec 1.5, ADR 0010):** đã code tối ưu 3 tầng — H2/H3 window lớn, H1 buffer 2 MiB, cache DNS + họ địa chỉ thắng, TLS resumption 256; upfront split 8 dải đều, steal ≥ 500 ms + không steal khi cả file còn < 500 ms (fix K3), stagger 10 ms khi mở ≥ 8 kết nối; gộp ghi 1 MiB, `writer_queue` 64, `ev_tx` 256. Chờ `run-checks` để có số liệu mới (bảng mục 3 vẫn là số 20/12).

---

## 1. Kiến trúc & tính năng đã triển khai trong Phase 2

| Mục | Module / File chính | Nội dung |
|---|---|---|
| **2.1 Parallel HTTP Range & Extent Scheduler** | `app/core/src/scheduler/{interval,chunk,extent}.rs`, `app/application/src/transfer.rs` | Hàng đợi khoảng nửa mở `[start, end)` chuyển sang `Range: bytes=start-(end-1)`; dynamic chunk `clamp(goodput × 3 s, 512 KiB, 64 MiB)` khởi đầu `4 MiB`; work stealing căn lề 64 KiB chỉ cắt khi đã đo tốc độ (`>= 200 ms`) và phần còn lại `>= 1 s` (tránh tải thừa khi resume/mạng nhanh); tail handling không tạo request dư; kiểm tra ETag/validator & `Content-Range` cho mọi worker song song (T04, T05). |
| **2.2 Adaptive Controller, Protocol Selection & Buffer Pool** | `app/core/src/adaptive/{controller,metrics}.rs`, `app/transport/http/src/{lib,net,alt_svc,h3client}.rs`, `app/application/src/{limiter,writer}.rs` | Controller Spec 1.3 (ADR 0007): file lớn mở ngay 8 luồng, lần thử đầu ×4 (→ 32) rồi ×2, đo theo cửa sổ 0.5 s sau `settle` 200 ms, giữ mức mới nếu goodput tăng ≥ 10%, nếu không lùi và giữ (cooldown 2 s, thử lại sau 10 s), trần 32/origin; giảm khi gặp 429 (giữ 30 s), 5xx, lỗi worker, áp lực bộ nhớ/đĩa (>= 80%), hoặc goodput tụt sâu (> 30%) trong pha Holding; Happy Eyeballs (RFC 8305) cho cả TCP và QUIC/HTTP/3; hỗ trợ HTTP/1.1 keep-alive, HTTP/2 (ALPN), HTTP/3 (`quinn` + `h3` qua `Alt-Svc`); bounded memory pool toàn app **128 MiB** (`BufferPermit`) tạo backpressure ngược về socket; writer thread chuyên trách với NTFS sparse, gộp gói ghi ≤ 512 KiB, không `FlushFileBuffers` trên đường tải (ADR 0008); kiểm chứng file 10 GiB+ không tràn 32-bit hay tăng RAM (T25). |
| **2.3 Global Queue (1 file active — R12/R13 Spec 1.1)** | `app/core/src/queue/mod.rs`, `app/application/src/{supervisor,limiter}.rs` | `MAX_ACTIVE = 1` cố định (ADR 0005), hàng đợi FIFO cho phép đổi thứ tự; job `PAUSED`/`FAILED`/`INTERRUPTED`/`ACTION_REQUIRED` và `Retry-After > 30 s` nhường slot; `VERIFYING`/`FINALIZING` giữ slot bảo vệ disk I/O; per-job `HttpSession` (không chia sẻ kết nối giữa các job); pacer tốc độ toàn cục (R21) dùng virtual-time reservation giữ đúng trần với nhiều worker song song; giới hạn global 64 / per-origin 32 (Spec 1.3) và khóa `Retry-After` theo origin. |
| **2.4 Desktop UI (Tauri v2 + React + TS)** | `app/desktop/src/main.rs`, `app/ui/src/{App,dialogs,api,format,types}.tsx` | UI chỉ đọc `GetSnapshot` + nhận stream `hg://event` có `seq` (tự resync nếu hụt `seq`), gộp cập nhật tiến độ ở 4 Hz (250 ms), không bao giờ hiện 100% trước `COMPLETED`; đầy đủ 8 hộp thoại bắt buộc (§9) + Settings + Advanced Diagnostics; chặn chạy trực tiếp file thực thi ở cả UI và Rust backend (R24); nút `X` gọi `Engine::shutdown()` (grace 10 s) rồi thoát hẳn tiến trình, quá 10 s hiện hộp thoại Force Exit. |
| **2.5 Benchmark Harness** | `app/tests/src/{bench_server.rs,bin/bench.rs}` | `BenchServer` hỗ trợ H1/H2/H3, chứng chỉ CA nội bộ ký leaf `localhost`, shaping per-stream/global/RTT/drop/429; `hg-bench` chạy ngẫu nhiên >= 5 vòng/case so với `curl.exe` (và tự phát hiện `aria2c` nếu có sẵn). |

---

## 2. Kết quả kiểm thử (T01–T30)

Toàn bộ **143 test** trong workspace đều **PASS** (0 fail, 1 test `credman::tests::roundtrip` opt-in; số theo nhóm bên dưới là số liệu 18/12, tổng đã tăng sau Spec 1.3):

| Nhóm test | Số test | Bài test Phase 2 tiêu biểu |
|---|---:|---|
| `hg-core` (unit) | 35 | `ExtentScheduler` (gồm randomized test không overlap/không hole), `ChunkConfig`, `ConcurrencyController`, `IntervalSet`, `queue`, `recovery` |
| `hg-application` (unit) | 5 | `speed_limit_holds_with_many_workers`, `buffer_pool_enforces_backpressure`, `origin_limit_and_rate_limit_halving`, `sparse_non_contiguous_partial_verifies_without_truncating_upper_extent` |
| `hg-transport-http` (unit) | 6 | `refused_ipv6_does_not_delay_ipv4` (Happy Eyeballs), `interleaves_address_families`, `parses_h3_entries` |
| `hg-tests/fake_transport` | 8 | **T01/T08** (stealing + fault + sparse gap resume), **T05** (ETag đổi giữa các worker), **T18/T20** (`Retry-After > 30 s` nhường slot), **T19** (1 job dùng toàn bộ giới hạn tốc độ), **T25** (10 GiB+ 64-bit offset, bounded RAM, SHA-256 khớp) |
| `hg-tests/parallel_http` | 7 | **T01** (HTTP/1.1 tăng tốc khi per-conn cap), **HTTP/2** TLS multiplexed, **HTTP/3** QUIC `Alt-Svc`, **T08** (đổi mạng + manual resume chỉ tải phần thiếu), **T18** (5 job → 1 active FIFO + nhường slot), **T19** (real HTTP speed limit), **T20** (429 rate-limit backoff) |
| `hg-tests/http_single_stream`, `lifecycle`, `network_policy`, `resume_and_crash`, `kill_resume`, storage/persistence/platform/contract | 78 | Đầy đủ bộ regression Phase 1 (**T02, T03, T04, T05, T06, T07, T09–T17, T21–T24, T26–T30**) |

---

## 3. Tóm tắt kết quả Benchmark & Phân tích (run-checks 20/12/2026)

Bảng đầy đủ: [docs/PHASE2_BENCHMARK.md](PHASE2_BENCHMARK.md) (`--runs 5 --slow-runs 2`, thứ tự ngẫu nhiên, đối chiếu `curl.exe` và `aria2c -x16 -s16`, cấu hình mặc định sản phẩm).

| Mục tiêu | Kết quả | |
|---|---|---|
| K1 server giới hạn mỗi kết nối (S3) ≥ x10 curl | x20.7 (142% aria2c) | PASS |
| K2 server xa/mất gói (S4) ≥ x5 curl | x15.1 (114% aria2c) | PASS |
| **K3 link đã bão hòa (S2) ≥ 98% curl** | **94.4%** (107.46 vs 113.84 MiB/s; 116% aria2c) | **CHƯA ĐẠT** |
| K4 file 1 MiB ≤ +10 ms so với curl | −29.9 ms | PASS |
| K5 đạt 90% tốc độ ổn định ≤ 1 s (S3) | 0.82 s | PASS |
| K6 H2/H3 ≥ 80% H1 (S5) | H1 54.3 · H2 55.4 · H3 52.2 MiB/s | PASS |
| K7 hàng đợi 1 file ≥ 85% giới hạn | 97%, 0 chồng lấn, nghỉ giữa job 0 ms | PASS |

**Phân tích K3.** Link 120 MiB/s đã bị 1 kết nối của curl làm đầy. Theo Spec 1.3/ADR 0007 HyperGrab luôn mở 8 luồng ngay từ đầu cho file lớn (S2: 25 request, peak 10 stream, tải thừa 1356 KiB do chia/cắt đoạn), nên mất khoảng 5–6% so với curl; lần đo trước đạt 102.8% nên có dao động đáng kể giữa các lần chạy. Đây là hệ quả của lựa chọn "khởi động rộng để thắng ở server giới hạn mỗi kết nối" (K1, K2 vượt xa mục tiêu). Chưa đổi code: giảm `initial_streams` hay hoãn mở luồng sẽ làm K1/K5 xấu đi và là quyết định đổi mặc định `D` cần ADR. Hướng xử lý chờ chủ dự án chọn: (a) chấp nhận K3 ≈ 94–103% (ghi ADR hạ ngưỡng hoặc coi là nhiễu), (b) tinh chỉnh ngưỡng chia đoạn/tải thừa, rồi đo lại với `--runs` lớn hơn.

---

## 4. Các bản sửa lỗi bổ sung trong đợt review cuối Phase 2

- Bỏ qua các `WorkerEv::Opened`/`Eof`/`Error` trễ từ worker đã bị cắt/xóa trong `app/application/src/transfer.rs` (tránh phạt nhầm retry budget/concurrency).
- Thêm `cancel.cancelled()` vào nhánh HTTP/3 connect & send (`app/transport/http/src/h3client.rs`, `app/transport/http/src/lib.rs`) và tránh timer stagger rỗng khi hết địa chỉ.
- Khóa `retry_after_until` theo origin trong `GlobalController::acquire_request` (`app/application/src/limiter.rs`) để job kế tiếp cùng origin không bỏ qua `Retry-After`.
- Bổ sung giảm concurrency trong `ConcurrencyController` (`Phase::Holding`) khi goodput tụt sâu (> 30%).
- Bọc `ShellExecuteW` trong `tokio::task::spawn_blocking` và thay `explorer.exe /select,` bằng Win32 `SHOpenFolderAndSelectItems` ở `app/desktop/src/main.rs` (xử lý an toàn tên file có dấu phẩy `,` / khoảng trắng / Unicode).
- Sửa `moveJobInQueue` trên UI chỉ hoán đổi trong các job `QUEUED`, và sửa anti-pattern `setState` trong `App.tsx` / `dialogs.tsx`.

---

## 5. Giới hạn đã biết & việc còn lại trước khi đóng hẳn Phase 2

- **Nghiệm thu sau ADR 0008 (20/12/2026):** `run-checks` đã chạy: build/test/GUI OK, K1–K2, K4–K7 đạt. **K3 (94.4% < 98%) còn mở** — chờ chủ dự án chọn hướng (chấp nhận/ghi ADR hạ ngưỡng, hoặc tinh chỉnh rồi đo lại); mục nghiệm thu `2.5.1` trong `implementation-phases.md` chưa tick.
- **Test GUI Tauri thủ công (mục 2.6):** Đã hoàn tất ngày 17/12/2026 (xác nhận Pause/Resume/Cancel, đổi thứ tự queue, bấm `X` thoát hẳn không giữ tiến trình ngầm).
- **Windows Toast Notification, Log Rotation / Export Diagnostics & Windows Packaging:** Thuộc Phase 3 (hoàn thiện v1.0 HTTP/HTTPS). *(Phase 4 Multi-Protocol đã bỏ theo ADR 0009.)*
