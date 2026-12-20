# ADR 0002 — Dùng crypto provider `ring` cho rustls

- **Trạng thái:** Chấp nhận (16/12/2026)
- **Bối cảnh:** rustls 0.23 khuyến nghị `aws-lc-rs` (đánh dấu `ring::default_provider` là deprecated vì
  thiếu thuật toán post-quantum). `aws-lc-rs` cần CMake + NASM khi build trên Windows GNU, không có sẵn
  và vi phạm ADR 0001.
- **Quyết định:** Dùng `ring` (chỉ cần gcc). Việc xác minh chứng chỉ vẫn do `rustls-platform-verifier`
  dùng Windows certificate store; TLS/hostname verification luôn bật (R24). Chỗ gọi có `#[allow(deprecated)]`
  kèm chú thích trỏ về ADR này.
- **Hệ quả:** Chưa có key exchange post-quantum (X25519MLKEM768). Xem xét lại ở Phase 3 (hardening) nếu
  có cách build `aws-lc-rs` tự chứa trong dự án.
