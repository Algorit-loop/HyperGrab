# Báo cáo hoàn thành Phase 1 — Core Foundation & Safe Single-Stream HTTP

**Ngày:** 16/12/2026 · **Toolchain:** Rust 1.100.1 `x86_64-pc-windows-gnu` (trong `.toolchain/`) ·
**Kết quả:** `cargo test --workspace` → **107 test pass, 0 fail** (1 test opt-in bị `#[ignore]`, xem bên dưới).
Đã chạy toàn bộ suite 3 lần liên tiếp, không có test flaky.

> **Cập nhật 18/12/2026 (Spec 1.2, ADR 0006):** `LocatePartial`/`LocateCompleted` (và lệnh CLI `locate-partial`/`locate-completed`)
> đã bị gỡ. T15 nay là: `.part` mất/bị dời/bị sửa → dừng `ACTION_REQUIRED` (`PARTIAL_MISSING`/`PARTIAL_MODIFIED`), người dùng chọn
> Restart hoặc Hủy (`t15_partial_modified_stops_and_allows_restart`, `t15_partial_moved_stops_and_allows_restart`, `t15_partial_deleted`).
> T16: chỉ báo "File không tồn tại", không có Locate Completed. Tải thường không đọc lại file tính SHA-256 (chỉ khi có `expected_sha256`);
> T13 đối soát bằng `fingerprint_sha256` nếu có, nếu không thì bằng BLAKE3 của các extent durable. Phần dưới giữ nguyên như lúc báo cáo.
>
> **Cập nhật 19/12/2026 (Spec 1.3, ADR 0007):** SQLite chuyển sang `synchronous=NORMAL` (WAL); checkpoint mỗi 5 s hoặc 16 MiB và chạy nền
> (thứ tự an toàn không đổi: fsync dữ liệu trước, commit checkpoint sau). T12 cố định 1 luồng để kiểm tra đúng offset tải tiếp; test CLI
> `kill_resume` dùng cờ ẩn `--checkpoint-ms 200`. Hành vi người dùng không đổi.
>
> **Cập nhật 20/12/2026 (ADR 0008):** bỏ fsync và BLAKE3 (kiểu Chrome). T13 đối soát theo tên + kích thước; T15 phát hiện `.part` bị xóa/đổi tên/thay
> bằng file khác/cắt ngắn, không còn phát hiện sửa nội dung tại chỗ.

## Cấu trúc đã triển khai (spec §8)

| Crate | Đường dẫn | Nội dung |
|---|---|---|
| `hg-core` | `app/core` | `job` (14 state, reason code tách riêng, bảng transition, `Lease`), `scheduler::interval` (interval map `[start,end)`), `recovery` (backoff 1/2/4/8/16 s + jitter, 5/unit, 20/job, Retry-After), `resource` (validator, RFC 9110 §8.8.2.2), `queue` (FIFO, giới hạn slot, dispatch hold), `adaptive` (EWMA goodput/ETA) |
| `hg-transport-contract` | `app/transport/contract` | `TransportAdapter` (resolve/probe/open/validate_identity/verify/finalize/classify_error), `Capabilities` (8 cờ), `ResourceDescriptor`, `ErrorClass`, `AdapterRegistry` + `UnsupportedProtocol`, che URL, `FakeTransport` (feature `fake`) |
| `hg-transport-http` | `app/transport/http` | hyper 1 + rustls 0.23 + `rustls-platform-verifier` (Windows cert store), redirect ≤10 + phát hiện vòng lặp, chặn credential khác origin, chặn HTTPS→HTTP có credential, chặn public→private, xử lý 200/206/416/không rõ độ dài/file rỗng |
| `hg-storage` | `app/storage` | `.part` ghi theo vị trí (`FileExt`), `FILE_SHARE_READ` (chặn rename/delete), NTFS sparse, `GetDiskFreeSpaceExW`, phân loại lỗi Win32, sanitize tên file, `MoveFileExW` không replace + suffix `(n)`, BLAKE3/SHA-256 |
| `hg-persistence` | `app/persistence` | SQLite WAL + `foreign_keys` + `synchronous=FULL`, migration theo `user_version` có backup `VACUUM INTO`, bảng `jobs/resources/extents/checkpoints/preferences/history_events` |
| `hg-platform-windows` | `app/platform/windows` | Mutex single-instance, DPAPI, Credential Manager, `NotifyRouteChange2`/`NotifyIpInterfaceChange` + `GetBestRoute2` (debounce 1 s, fallback 2–5 s), known folders |
| `hg-application` | `app/application` | `Engine` (command bus tuần tự, snapshot, event có `seq`), supervisor, transfer task, writer thread (backpressure), chính sách 20 s, reconcile khi khởi động, shutdown 10 s |
| `hypergrab-cli` | `app/cli` | CLI harness: `add/list/show/resume/resume-all/pause/cancel/restart/update-url/locate-partial/locate-completed/remove` |
| `hg-tests` | `app/tests` | HTTP/TLS test server có fault injection, harness engine, `hg-testserver`, các bài fault-injection |

## Exit gate 1.7 — đối chiếu bài test

| ID | Test (file → tên) | Ghi chú |
|---|---|---|
| T02 | `http_single_stream` → `t02_server_returns_200_for_range_single_stream_ok` | Không dùng HEAD; 200 cho Range → single stream |
| T03 | `t03_unknown_length_and_empty_file`, `t03_416_on_resume_with_wrong_size_requires_action` | EOF hợp lệ, `416 */0` = file rỗng, 416 sai size → ACTION_REQUIRED |
| T06 | `network_policy` → `t06_…` | Cửa sổ **20 s thật**, mạng lại ở t=7 s → PAUSED/NETWORK_RECOVERED, không tự chạy |
| T07 | `t07_…` | INTERRUPTED/NETWORK_TIMEOUT trong khoảng 19,9–21 s; giữ `.part` |
| T09 | `resume_and_crash` → `t09_resume_not_supported_…`, `t09_no_strong_validator_…`; `fake_transport` → `fake_ignore_range_…` | Restart cần xác nhận; từ chối không xoá dữ liệu |
| T10 | `lifecycle` → `t10_cancel_keep_delete_and_completed` | Keep / Delete / file final không bị đụng; “Quay lại” = không gửi lệnh |
| T11 | `t11_close_while_downloading_…` | Thoát sạch < 10 s, mở lại không tự chạy |
| T12 | `t12_kill_mid_download_then_manual_resume` + **`hypergrab-cli` → `kill_resume`** | Kill tiến trình thật (TerminateProcess), resume từ đúng offset durable, SHA-256 khớp |
| T13 | `t13_crash_between_rename_and_db_commit` | 3 kịch bản: đã rename / chưa rename / file lạ trùng tên |
| T14 | `t14_disk_full_before_start`, `t14_disk_full_permission_denied_device_removed_during_write` | Mô phỏng bằng mã lỗi Win32 thật (112, 5, 21) qua test hook |
| T15 | `t15_partial_modified_…`, `t15_partial_moved_then_located`, `t15_partial_deleted`, `partial_is_locked_…` | Locate kiểm tra toàn bộ digest |
| T16 | `t16_completed_file_moved` | `final_exists=false`, không tải lại, Locate Completed theo size + SHA-256 |
| T17 | `t17_duplicate_names_…` + `hg-storage` `concurrent_publish_unique_names` | 8 luồng publish đồng thời → 8 tên khác nhau |
| T21 | `t21_expired_url_then_update_url` | 403 → ACTION_REQUIRED; URL mới khác nội dung bị từ chối; mirror cùng nội dung → resume |
| T22 | `t22_bad_tls_…`, `t22_redirect_loop_and_limit`, `t22_credentials_never_cross_origin`, `t22_public_to_private_redirect_blocked` | Secret không có trong DB/WAL |
| T23 | `t23_checksum_mismatch_is_not_published` | Nhãn `Verified checksum` vs `Transfer complete (no external checksum)` |
| T24 | `t24_command_storm_has_no_ghost_transfers` | 15 vòng Pause/Resume song song + Cancel, không request/progress ma |
| T26 | `t26_queue_survives_restart_without_autostart` | |
| T27 | `t27_malicious_server_filenames_…`, `t27_junction_in_place_of_partial_is_refused`, `t27_existing_junction_name_…` + unit test sanitizer | Junction tạo bằng `mklink /J` |
| T28 | `t28_pending_retry_then_pause_or_exit_does_not_revive` | |
| T29 | `t29_unsupported_protocols_are_reported` | ftp/sftp/magnet/gopher |
| T30 | `t30_network_loss_with_queued_and_retrying_jobs`, `fake_auth_and_offline` | Resume khi offline → `NetworkOffline` |

Có sẵn trước cho Phase 2: T04 (gzip / Content-Range sai bị từ chối), T05 (ETag đổi khi resume), T20 (Retry-After, hết retry), một phần T18 (giới hạn 3 job, FIFO).

**Unit test** (59): state machine, interval map (gồm test ngẫu nhiên so với bitmap), filename sanitizer, SQLite migration và backup, retry/backoff, Content-Range, phân loại IP, DPAPI, mutex, positional write qua offset 5 GiB trên file sparse.

**E2E bằng CLI:** `app/cli/tests/kill_resume.rs` tải 128 MiB, kill khi > 40 MiB durable, `list` xác nhận INTERRUPTED/CRASH_RECOVERED và không có request mới, `resume` hoàn tất, SHA-256 khớp 100%, request resume bắt đầu từ offset durable.

**Smoke test thật:** tải HTTPS thật từ `static.rust-lang.org` thành công; `expired.badssl.com` bị từ chối với `TLS_ERROR`.

## Giới hạn đã biết (chưa kiểm chứng trên phần cứng thật)

- Rút ổ USB thật, rút cáp mạng hoặc đổi Wi-Fi thật chưa được thử. Test dùng mã lỗi Win32 mô phỏng và `ManualNetworkMonitor`. `WindowsNetworkMonitor` chỉ có smoke test. Việc này nằm trong kế hoạch Phase 3 (mục 3.4).
- Test Credential Manager là opt-in (`cargo test -p hg-platform-windows -- --ignored`) để không ghi vào Credential Manager của người dùng.
- Chưa xử lý riêng sự kiện Sleep/Wake. Hiện tại nó được xử lý như mất mạng hoặc tiến trình dừng.
- Dispatch cần OS báo online (ADR 0003 #8).
- Giới hạn tốc độ chỉ mới lưu preference; việc áp dụng thuộc Phase 2. Log rotation và export diagnostics thuộc Phase 3.
