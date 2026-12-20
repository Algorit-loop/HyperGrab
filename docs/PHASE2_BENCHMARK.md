# Báo cáo Benchmark hiệu năng (Spec 1.3, ADR 0007)

- **Lệnh:** `cargo run -p hg-tests --release --bin hg-bench -- --runs 5 --slow-runs 2`; thứ tự ngẫu nhiên giữa các đối tượng đo; SHA-256 kiểm tra ngoài thời gian đo.
- **HyperGrab:** cấu hình mặc định của sản phẩm (không chỉnh tham số riêng cho benchmark).
- **Baseline:** `curl.exe` (1 kết nối) và `aria2c -x16 -s16 -k1M` (16 kết nối, mức tối đa của aria2). Ở S3/S4 curl chỉ chạy `2` lần vì bị giới hạn cố định và rất chậm (kết quả gần như không dao động).
- **Mô hình:** server test cục bộ (`BenchServer`): giới hạn theo *kết nối* (TCP/QUIC), link chung 120 MiB/s (~1 Gbit/s), RTT giả lập trước header, reset kết nối giữa body. S4 mô hình hóa server xa/mất gói bằng giới hạn mỗi kết nối + RTT + reset, không phải mất gói TCP thật.

## Kết quả

| Kịch bản | Công cụ | Median (ms) | p95 (ms) | Goodput median (MiB/s) | Requests | Retx (KiB) | Peak streams | SHA-256 |
|---|---|---:|---:|---:|---:|---:|---:|---|
| S1 · 1 MiB, HTTP/1.1, không giới hạn | HyperGrab | 8.8 | 26.3 | **114.20** | 1 | 0 | 1 | 100% PASS |
| S1 · 1 MiB, HTTP/1.1, không giới hạn | curl.exe | 38.6 | 57.1 | **25.88** | 1 | 0 | 1 | 100% PASS |
| S2 · 128 MiB, link 120 MiB/s, 1 kết nối đã bão hòa | HyperGrab | 1191.1 | 1304.3 | **107.46** | 25 | 1356 | 10 | 100% PASS |
| S2 · 128 MiB, link 120 MiB/s, 1 kết nối đã bão hòa | curl.exe | 1124.4 | 1153.7 | **113.84** | 1 | 0 | 1 | 100% PASS |
| S2 · 128 MiB, link 120 MiB/s, 1 kết nối đã bão hòa | aria2c -x16 | 1384.6 | 1552.6 | **92.45** | 27 | 1568 | 16 | 100% PASS |
| S3 · 128 MiB, 2 MiB/s mỗi kết nối, link 120 MiB/s, RTT 20 ms | HyperGrab | 3107.3 | 3143.7 | **41.19** | 47 | 25 | 33 | 100% PASS |
| S3 · 128 MiB, 2 MiB/s mỗi kết nối, link 120 MiB/s, RTT 20 ms | curl.exe | 64325.7 | 64341.4 | **1.99** | 1 | 0 | 1 | 100% PASS |
| S3 · 128 MiB, 2 MiB/s mỗi kết nối, link 120 MiB/s, RTT 20 ms | aria2c -x16 | 4427.4 | 4573.5 | **28.91** | 16 | 0 | 16 | 100% PASS |
| S4 · 48 MiB, server xa: RTT 150 ms, 1 MiB/s mỗi kết nối, reset 1/16 request | HyperGrab | 3207.2 | 3225.3 | **14.97** | 39 | 64 | 32 | 100% PASS |
| S4 · 48 MiB, server xa: RTT 150 ms, 1 MiB/s mỗi kết nối, reset 1/16 request | curl.exe | 48344.8 | 48382.5 | **0.99** | 1 | 0 | 1 | 100% PASS |
| S4 · 48 MiB, server xa: RTT 150 ms, 1 MiB/s mỗi kết nối, reset 1/16 request | aria2c -x16 | 3657.0 | 3672.4 | **13.13** | 17 | 32 | 16 | 100% PASS |
| S5 · 64 MiB HTTPS, 8 MiB/s mỗi kết nối, link 120 MiB/s | HyperGrab HTTP/1.1 (TLS) | 1178.9 | 1244.3 | **54.29** | 19 | 160 | 11 | 100% PASS |
| S5 · 64 MiB HTTPS, 8 MiB/s mỗi kết nối, link 120 MiB/s | HyperGrab HTTP/2 (TLS ALPN) | 1155.5 | 1172.7 | **55.39** | 17 | 192 | 10 | 100% PASS |
| S5 · 64 MiB HTTPS, 8 MiB/s mỗi kết nối, link 120 MiB/s | HyperGrab HTTP/3 (QUIC Alt-Svc) | 1225.2 | 1240.5 | **52.23** | 20 | 512 | 11 | 100% PASS |
| S6 · 32 MiB, reset 1/4 request, 12 MiB/s mỗi kết nối, RTT 15 ms | HyperGrab | 445.0 | 449.5 | **71.91** | 10 | 268 | 8 | 100% PASS |

## Đối chiếu mục tiêu (Spec 1.3 §11.2)

1. **K1 — server giới hạn mỗi kết nối (S3): `>= x10` curl.** Đạt **x20.7**, bằng `142%` aria2c — **PASS**
2. **K2 — server xa / mất gói (S4): `>= x5` curl.** Đạt **x15.1**, bằng `114%` aria2c — **PASS**
3. **K3 — link đã bão hòa (S2): `>= 98%` curl.** Đạt **94.4%**, bằng `116%` aria2c — **CHƯA ĐẠT**
4. **K4 — file 1 MiB (S1): chậm hơn curl `<= 10 ms`.** Chênh **-29.9 ms** — **PASS**
5. **K5 — đạt 90% tốc độ ổn định trong `<= 1 s` (S3).** Median **0.82 s** — **PASS**
6. **Mỗi luồng một kết nối trên mọi giao thức (S5):** H1 54.3, H2 55.4, H3 52.2 MiB/s (1 kết nối chỉ được 8 MiB/s) — **PASS**
7. **Hàng đợi 1 file (R12/R13, 3 x 24 MiB, giới hạn 24 MiB/s):** chạy chồng lấn = `không`; khoảng nghỉ giữa 2 job median `0 ms`, p95 `0 ms`; mỗi job dùng median `97%` giới hạn — **PASS**
