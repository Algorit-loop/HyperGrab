# Architecture Decision Records (ADR)

Danh sách các quyết định kiến trúc & mặc định (`D`) / thay đổi yêu cầu (`C`) đang có hiệu lực:

| ADR | Nội dung | Trạng thái |
|---|---|---|
| [0001](0001-self-contained-toolchain.md) | Toolchain tự chứa trong `.toolchain/`, target `x86_64-pc-windows-gnu` | Hiệu lực |
| [0002](0002-rustls-ring-provider.md) | Dùng crypto provider `ring` cho `rustls` (tránh CMake/NASM) | Hiệu lực |
| [0003](0003-phase1-engine-decisions.md) | Các quyết định lõi Phase 1 còn hiệu lực (probe, validator, state, DPAPI) | Hiệu lực (đã lọc phần cũ) |
| [0004](0004-phase2-adaptive-and-ui.md) | Các quyết định lõi Phase 2 còn hiệu lực (stealing, buffer pool, UI/R24) | Hiệu lực (đã lọc phần cũ) |
| [0005](0005-single-active-download-queue.md) | Chỉ 1 file tải cùng lúc (FIFO), dồn toàn bộ băng thông (R12/R13) | Hiệu lực |
| [0006](0006-chrome-like-fast-finalize-and-file-handling.md) | Hành vi file kiểu Chrome: bỏ Locate, SHA-256 chỉ khi có `expected_sha256` | Hiệu lực |
| [0007](0007-max-throughput-multi-connection.md) | Tối đa tốc độ: mỗi luồng 1 kết nối, mở 8→32 luồng, trần 32/origin, UI tối giản | Hiệu lực |
| [0008](0008-chrome-like-data-safety.md) | An toàn dữ liệu kiểu Chrome: bỏ fsync & BLAKE3, Resume không đọc lại `.part` | Hiệu lực |
| [0009](0009-http-only-scope-drop-phase4.md) | Chốt phạm vi chỉ HTTP/HTTPS (H1/H2/H3), bỏ Phase 4 | Hiệu lực |
| [0010](0010-real-world-throughput-optimizations.md) | Tối ưu tốc độ thực tế: H2/H3 window lớn, DNS/TLS cache, upfront split, writer 1 MiB | Hiệu lực |
