# ADR 0001 — Toolchain cục bộ trong dự án, target `x86_64-pc-windows-gnu`

- **Trạng thái:** Chấp nhận (16/12/2026)
- **Bối cảnh:** Máy phát triển chưa có Rust và không có Visual Studio Build Tools. Chủ dự án yêu cầu
  coi thư mục dự án như một VM: không cài gì ra ngoài thư mục.
- **Quyết định:** Cài rustup với `RUSTUP_HOME`/`CARGO_HOME` trỏ vào `.toolchain/`, `--no-modify-path`.
  Chọn target GNU vì dùng được MinGW-w64 gcc có sẵn; MSVC sẽ đòi cài Build Tools (vài GB) ra ngoài.
  Ghim phiên bản bằng `rust-toolchain.toml` (1.100.1). Test dùng `TMP` nằm trong `.tmp/`.
- **Hệ quả:** Build tái lập được trong thư mục. Bản phát hành (Phase 3) có thể cân nhắc lại MSVC cho
  installer/code signing; nếu đổi phải ghi ADR mới. Binary GNU chạy trên Windows 10/11 không cần runtime
  ngoài (rust-mingw tự chứa linker và CRT).
