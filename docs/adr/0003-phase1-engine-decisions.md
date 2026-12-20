# ADR 0003 — Các quyết định kỹ thuật lõi Phase 1

- **Trạng thái:** Chấp nhận (16/12/2026). *(Các mục cũ về checkpoint fsync/BLAKE3/Locate đã thay bằng ADR 0006, 0007, 0008.)*

| # | Quyết định còn hiệu lực | Tham chiếu |
|---|---|---|
| 1 | Probe HTTP = chính request tải: `GET` + `Range: bytes=<offset>-` + `Accept-Encoding: identity` (206 = Range, 200 = single stream, 416 `*/0` = file rỗng). | §4.1 |
| 2 | Resume/parallel chỉ khi có **strong validator** (strong ETag hoặc `Last-Modified` mạnh theo RFC 9110 §8.8.2.2) kèm `If-Range`; thiếu → `ACTION_REQUIRED/RESUME_NOT_SUPPORTED`. | R08, §4.1 |
| 3 | Checksum mismatch (khi có `expected_sha256`) → `ACTION_REQUIRED/CHECKSUM_MISMATCH`, không publish, giữ `.part`. | T23, §5 |
| 4 | Restart / "Pause rồi Resume" khi đang chạy luôn qua `PAUSED` trước khi về `QUEUED`. | §5 |
| 5 | `QUEUED` từ phiên trước hoặc khi mất mạng có `dispatch_hold=1` (lưu DB); chỉ Start/Resume/Resume All gỡ hold. | R06, §6.1 |
| 6 | Dispatch yêu cầu OS báo online (có route mặc định). | §6.1 |
| 7 | Pause/Cancel trong `FINALIZING` trả `Busy`; trong `VERIFYING` thì dừng trước điểm commit. | §5 |
| 8 | `Cancel(Delete)` chỉ xóa đúng `staging_path` trong `target_dir`, tên `<name>.<job-id>.part`, không phải reparse point. | §6.3, T10 |
| 9 | URL thật mã hóa DPAPI; DB chỉ lưu URL đã che. Credential lưu Windows Credential Manager. | §8.1, §10 |
| 10 | `.part` single-stream ghi tuần tự (không bật sparse); parallel bật NTFS sparse (`FSCTL_SET_SPARSE`). | §4.4 |
