# Đặc tả Tầng 2 — Điều phối luồng & Lập lịch (Scheduler & Adaptive Controller)

**Tài liệu gốc:** tách từ [fast-download-engine-spec.md](../../fast-download-engine-spec.md) (bản 1.5) · **Liên quan:** [ADR 0004](../adr/0004-phase2-adaptive-and-ui.md), [ADR 0005](../adr/0005-single-active-download-queue.md), [ADR 0007](../adr/0007-max-throughput-multi-connection.md), [ADR 0010](../adr/0010-real-world-throughput-optimizations.md)  
**Mã nguồn:** `app/core/src/adaptive/` (`controller.rs`, `metrics.rs`), `app/core/src/scheduler/` (`extent.rs`, `chunk.rs`, `interval.rs`), `app/application/src/transfer.rs`, `app/application/src/limiter.rs`

---

## 1. Chiến lược điều khiển số luồng (Adaptive Concurrency)

Triết lý: **mở rộng ngay, tăng nhanh hoặc cắt bớt** (ADR 0007), không chạy speedtest riêng.

1. **Khởi động:**
   - File song song được và `size >= 8 MiB` (`parallel_min_size`): mở ngay **8 luồng** (`initial_streams`).
   - File `< 8 MiB` hoặc không đủ điều kiện parallel: **1 luồng**.
2. **Đo lường:**
   - Đo goodput thực (chỉ tính byte unique được chấp nhận, không tính byte retry/trùng), TTFB, stall, lỗi, hàng đợi ghi, áp lực bộ nhớ/đĩa.
   - EWMA chỉ dùng làm mượt hiển thị tốc độ & ETA trên UI.
   - Quyết định số luồng dùng goodput theo **cửa sổ đo `0.5 s`**, bắt đầu sau **`200 ms`** ổn định kể từ lần thay đổi trước; lấy mẫu mỗi **`250 ms`**.
3. **Tăng luồng:**
   - Lần thử đầu nhảy thẳng **×4** (`8 → 32`), các lần sau **×2** (không vượt trần).
   - Giữ mức mới nếu goodput tăng **≥ 10%**; nếu không đạt thì lùi về mức trước, giữ **`10 s`** rồi thử lại. Mỗi cửa sổ chỉ đổi 1 tham số.
4. **Giảm luồng & Phản ứng lỗi:**
   - Goodput tụt mạnh (`> 30%`), lỗi `5xx`, hoặc áp lực đĩa/bộ nhớ (`≥ 80%`): giảm **1 luồng** (cooldown `2 s`).
   - `429` / `503`: **chia đôi** số luồng, không tăng trong **`30 s`**; khóa `Retry-After` toàn origin.
   - **Lỗi reset/timeout đơn lẻ** của 1 luồng khi các luồng khác vẫn khỏe: giao lại phần việc ngay cho kết nối mới, **không giảm số luồng**, không backoff cả job (vẫn trừ ngân sách retry). Backoff toàn job chỉ áp dụng cho `5xx`/`429` hoặc khi mọi luồng đều lỗi.

---

## 2. Lập lịch khoảng, Chia đều ban đầu & Work Stealing

- **Quản lý khoảng (`IntervalSet`):** dùng khoảng nửa mở `[start, end)` chuyển chính xác sang HTTP `Range: bytes=start-(end-1)`. Không chồng lấn, không để lỗ hổng.
- **Chia đều dải lớn ngay lúc khởi đầu (IDM-style upfront split, ADR 0010):**
  - Ngay khi request đầu tiên xác nhận `206` + strong validator trên file `≥ 8 MiB`, chia đều phần còn lại thành **`initial_streams` (8) dải liên tục lớn** (căn lề `64 KiB`, ví dụ file 128 MiB → mỗi luồng ~16 MiB) thay vì để worker 0 ôm cả file rồi các worker khác chỉ lấy chunk `4 MiB`.
  - Lợi ích: mỗi kết nối TCP/TLS chạy dài liên tục giữ nguyên congestion window đã mở rộng, tránh mất RTT lặp lại sau mỗi 4 MiB và giảm cắt kết nối sớm.
- **Dynamic Chunk Sizing (khi lấy thêm việc sau đó):**
  `size = clamp(worker_goodput × target_duration, 512 KiB, 64 MiB)` với `initial = 4 MiB`, `target_duration = 3 s`. Khi worker hoàn thành đúng `Range: bytes=start-end` đã xin, tái sử dụng ngay kết nối keep-alive cho đoạn kế tiếp.
- **Work Stealing & Đoạn cuối (Tail Handling, ADR 0010):**
  - Không sửa range của request đã gửi.
  - Khi tăng luồng (`8 → 32`) hoặc có worker rảnh mà `unassigned` đã trống: chia đôi phần dư của luồng có ETA lâu nhất (căn lề `64 KiB`), hạ `limit` nội bộ của victim để dừng đúng biên mới — **không tải trùng (không hedging)**, không ghi chồng.
  - **Tránh tải thừa trên link đã bão hòa (fix K3):** chỉ steal khi phần dư của victim cần **`≥ 500 ms`** (nâng từ 300 ms, hoặc `≥ 300 ms` khi victim là luồng chậm — tốc độ đo được `< 4 MiB/s`, tức server giới hạn mỗi kết nối) và **không steal** nếu tổng thời gian ước tính còn lại của cả file `< 500 ms`.
  - Gần cuối file tự giảm concurrency, không tạo request dư.
- **Cắt luồng treo / chậm tương đối:**
  - Khi có `≥ 3` luồng: luồng không nhận byte trong **`5 s`** (trong khi luồng khác vẫn nhận) hoặc chậm **`< 15%` trung vị** sau `3 s` sẽ bị cắt (tối đa 1 luồng mỗi `500 ms`), phần còn lại cấp ngay cho kết nối mới.
  - Timeout tuyệt đối `30 s` vẫn giữ cho tải 1 luồng.
- **Mở kết nối êm khi scale lớn (ADR 0010):** khi nhảy mạnh `8 → 32` (+24 kết nối), cho phép stagger rất nhẹ (`10–15 ms` giữa các lần spawn hoặc theo batch nhỏ) để giảm nguy cơ WAF/CDN trả `429` do burst đồng thời mà vẫn mở đủ 32 kết nối trong `< 300 ms`. Code: một lần cấp việc mở `≥ 8` kết nối mới thì kết nối thứ `k` trễ `k × 10 ms` (24 × 10 ms = 240 ms).
- **Lease & Generation ID:** mọi worker mang `generation` + `lease_id` + `CancellationToken` để bỏ qua callback trễ/ghost transfer (T24).

---

## 3. Giới hạn toàn cục, Pacer tốc độ & Retry

- **Trần kết nối:** `32` luồng/job, `32` request/origin (toàn app), `64` request toàn app.
- **Global Speed Limit (R21):** mặc định không giới hạn; khi bật, áp cho job đang chạy bằng receive-side pacer dùng **virtual-time reservation** để nhiều worker song song chia sẻ đúng trần tốc độ.
- **`Retry-After` dài:** nếu `Retry-After > 30 s`, flush checkpoint và nhường slot queue cho job kế tiếp, tự vào lại hàng đợi khi hết hạn (trừ khi user Pause hoặc mất mạng).
- **Ngân sách Retry:** tối đa `5` lần liên tiếp mỗi unit/phase và `20` lần liên tiếp toàn job (reset khi có tiến triển hữu ích bền vững); backoff `1, 2, 4, 8, 16 s + jitter`.

---

## 4. Tham số mặc định tầng Điều phối & Lập lịch

| Tham số | Mặc định (D) |
|---|---|
| `parallel_min_size` / `initial_streams` | `8 MiB` / `8` luồng |
| Trần concurrency (job / origin / global) | `32` / `32` / `64` |
| Sampling / cửa sổ đo / settle | `250 ms` / `0.5 s` / `200 ms` |
| Hệ số tăng (lần đầu / sau đó) / ngưỡng lợi | `×4` / `×2` / `≥ 10%` |
| Reprobe hold / cooldown / rate-limit hold | `10 s` / `2 s` / `30 s` |
| Chia đều ban đầu (`≥ 8 MiB`) | Chia đều phần còn lại cho `8` luồng (căn lề `64 KiB`, ADR 0010) |
| Chunk động (initial / min / max / target) | `4 MiB` / `512 KiB` / `64 MiB` / `3 s` |
| Ngưỡng steal đoạn cuối | `≥ 500 ms`; `≥ 300 ms` nếu victim `< 4 MiB/s`; không steal khi cả file còn `< 500 ms` (ADR 0010) |
| Stagger khi mở `≥ 8` kết nối một lúc | `10 ms` giữa các kết nối (ADR 0010) |
| Stall tuyệt đối / stall tương đối / luồng chậm | `30 s` / `5 s` / `< 15%` trung vị sau `3 s` |
| Retry budget / Backoff | `5`/unit, `20`/job / `1, 2, 4, 8, 16 s + jitter` |
| `long_retry_threshold` (nhường slot) | `30 s` |

---

## 5. Mục tiêu Benchmark hiệu năng (`hg-bench`, K1–K7)

Đo bằng server test cục bộ (`BenchServer`, giới hạn theo **kết nối** trên `127.0.0.1`), cấu hình mặc định sản phẩm, ≥ 5 vòng ngẫu nhiên/case, đối chiếu `curl.exe` và `aria2c -x16 -s16` (báo cáo mới nhất: [PHASE2_BENCHMARK.md](../PHASE2_BENCHMARK.md)):

| ID | Kịch bản (`hg-bench`) | Mục tiêu |
|---|---|---|
| K1 | Server giới hạn `2 MiB/s`/kết nối, link `120 MiB/s`, RTT `20 ms`, `128 MiB` | **≥ ×10 `curl`** |
| K2 | Server xa: RTT `150 ms`, `1 MiB/s`/kết nối, reset `1/16`, `48 MiB` | **≥ ×5 `curl`** |
| K3 | Link `120 MiB/s`, 1 kết nối đã bão hòa, `128 MiB` | **≥ 98% `curl`** |
| K4 | File `1 MiB`, không giới hạn | Chậm hơn `curl` **≤ 10 ms** |
| K5 | Như K1 | Đạt 90% tốc độ ổn định trong **≤ 1 s** |
| K6 | HTTPS `8 MiB/s`/kết nối (H1, H2, H3) | H2 & H3 **≥ 80%** H1; H1 ≥ ×5 một kết nối |
| K7 | Hàng đợi `3 × 24 MiB`, giới hạn `24 MiB/s` | Không chồng lấn; chuyển job ngay; dùng ≥ 85% giới hạn |
