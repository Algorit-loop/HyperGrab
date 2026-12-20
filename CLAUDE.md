# HyperGrab — ghi chú cho AI agent

- **Self-contained (bắt buộc):** coi thư mục này như một VM. KHÔNG cài toolchain/package/lib ra ngoài
  thư mục, không sửa PATH/registry. Toolchain ở `.toolchain/`; kích hoạt bằng `source ./env.sh`
  (Git Bash) hoặc `. .\env.ps1` (PowerShell) trước khi chạy `cargo`. Xem `docs/DEV_ENVIRONMENT.md`.
- Nguồn sự thật: `fast-download-engine-spec.md` (tổng quan, Requirements, Queue, State Machine, UI, Tests) cùng
  3 đặc tả tầng tốc độ trong `docs/spec/` (`01-network-transport.md`, `02-scheduler-adaptive.md`, `03-buffer-storage.md`);
  kế hoạch: `implementation-phases.md`.
  Không đổi yêu cầu `C` (R01–R15); đổi mặc định `D` phải ghi ADR trong `docs/adr/`. Quyết định chủ dự án đã chốt:
  - Spec 1.1 (ADR 0005): chỉ 1 file tải một lúc (FIFO), file đang tải dùng toàn bộ băng thông. Không thêm lại tải đồng thời.
  - Spec 1.2 (ADR 0006): hành vi file kiểu Chrome, không Locate; SHA-256 chỉ khi có `expected_sha256`.
  - Spec 1.3 (ADR 0007, 0008): ưu tiên số 1 là **tốc độ**, giữ nguyên hành vi hiện có. Mỗi luồng một kết nối riêng
    (cả H2/H3), 8 luồng rồi ×4/×2, trần 32/origin; an toàn dữ liệu kiểu Chrome (không fsync, không hash, Resume không
    đọc lại `.part`); UI không có tùy chọn nâng cao. Mục tiêu benchmark K1–K7 (spec §11.2); `hg-bench` dùng cấu hình
    mặc định sản phẩm.
  - Spec 1.4 (ADR 0009): chốt phạm vi **chỉ HTTP/HTTPS** (H1/H2/H3), **bỏ Phase 4** (không làm FTP/SFTP/SMB/Torrent/Media/Cloud/Extractor) để giữ dự án gọn, dễ kiểm soát.
  - Spec 1.5 (ADR 0010): tối ưu tốc độ thực tế trên 3 tầng (`docs/spec/01..03`): H2 window cố định 4/16 MiB (không `adaptive_window`, chủ dự án chốt 21/12), H3 window 8/16 MiB, H1 `max_buf_size` 2 MiB, cache DNS + winning IP family 60 s trong `HttpSession`, TLS resumption cache ≥ 256, upfront split đều 8 dải lớn khi khởi đầu, ngưỡng steal 500 ms, gộp ghi 1 MiB / `writer_queue=64` / `ev_tx=256`.
- Sửa code thì sửa luôn spec/ADR/kế hoạch/docs. `TONG_QUAN_DU_AN.html` chỉ làm mới khi chủ dự án nói "làm mới".
- Kiến trúc: `app/core` (logic thuần), `app/transport/*`, `app/storage`, `app/persistence`,
  `app/platform/windows`, `app/application` (supervisor = nguồn sự thật duy nhất của state), `app/cli`, `app/tests`.
- Kiểm chứng: `run-checks.cmd` (build + test + benchmark, log ở `target\hg-logs\`). `cargo test --workspace` phải pass
  trước khi đánh dấu `[x]` trong `implementation-phases.md`. Chủ dự án tự chạy script rồi gọi AI đọc kết quả —
  AI không chạy test/benchmark dài trừ khi được yêu cầu.
