# ADR 0009 — Giới hạn phạm vi ở HTTP/HTTPS, bỏ Phase 4 (Spec 1.4)

- **Trạng thái:** Chấp nhận (20/12/2026). **Chủ dự án quyết định:** giữ dự án ở quy mô nhỏ/vừa để dễ kiểm soát, hành vi mặc định giống Chrome, tập trung tối ưu tốc độ tải cho nhu cầu cá nhân/nội bộ.
- **Ảnh hưởng:** R11, §3, §8, §12, §13 (O01–O04), `implementation-phases.md`.

## Bối cảnh

Bản spec 1.0–1.3 liệt kê Phase 4 gồm Proxy và 7 nhóm adapter mở rộng (FTP/FTPS, SFTP/SCP, SMB/UNC, BitTorrent/magnet, HLS/DASH VOD, Cloud Provider, HTML Page Extractor). Triển khai các adapter này sẽ làm codebase phình to gấp 3–5 lần, tăng mạnh bề mặt bảo mật/phụ thuộc và đi ngược mục tiêu giữ dự án gọn nhẹ, dễ kiểm soát.

## Quyết định

1. **Bỏ Phase 4 khỏi lộ trình sản phẩm.** HyperGrab chỉ hỗ trợ **HTTP/HTTPS** (HTTP/1.1, HTTP/2, HTTP/3 qua `Alt-Svc`).
2. Các URL ngoài HTTP/HTTPS (FTP, SFTP, magnet, v.v.) tiếp tục trả lỗi `UnsupportedProtocol` rõ ràng (T29), không giả vờ tải.
3. Không đập bỏ kiến trúc `transport/contract` đã ổn định (đang phục vụ `HttpTransport` và `FakeTransport` cho bộ test), nhưng không mở rộng thêm adapter giao thức khác.
4. Kế hoạch triển khai chốt ở **3 Phase**: Phase 1 (Core & Single-Stream) → Phase 2 (Adaptive Parallel & Desktop UI) → Phase 3 (Hardening nhẹ & Đóng gói v1.0 HTTP/HTTPS).

## Hệ quả

- Quy mô dự án được giữ ổn định (~15–18k dòng code), dễ bảo trì và tập trung hoàn toàn vào tốc độ tải HTTP/HTTPS.
- Các mục mở O01–O04 trong spec §13 đóng lại (không còn áp dụng).
