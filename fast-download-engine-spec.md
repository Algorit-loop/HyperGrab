# Fast Download Engine — Đặc tả triển khai

**Phiên bản:** 1.5 | **Ngày:** 21/12/2026

| Bản | Ngày | Thay đổi (chủ dự án xác nhận) | ADR / Tài liệu |
|---|---|---|---|
| 1.5 | 21/12/2026 | Tách đặc tả 3 tầng quyết định tốc độ tải ra 3 file riêng: [01-network-transport.md](docs/spec/01-network-transport.md), [02-scheduler-adaptive.md](docs/spec/02-scheduler-adaptive.md), [03-buffer-storage.md](docs/spec/03-buffer-storage.md); file này chỉ giữ Requirements, Queue, State Machine, Mất mạng 20s, UI, Data Model/API và Acceptance Tests | `docs/spec/` |
| 1.4 | 20/12/2026 | Chốt phạm vi **chỉ HTTP/HTTPS** (HTTP/1.1, HTTP/2, HTTP/3), **bỏ Phase 4** (FTP/SFTP/SMB/Torrent/Media/Cloud/Extractor & Proxy) để giữ dự án nhỏ/vừa, dễ kiểm soát cho mục đích cá nhân/nội bộ | 0009 |
| 1.3 | 19–20/12/2026 | Ưu tiên **tốc độ** (x10–x20 curl khi một kết nối bị giới hạn), giữ nguyên hành vi tải/mất mạng/file: mỗi luồng một kết nối riêng (kể cả H2/H3), mở ngay 8 luồng rồi ×4/×2, trần 32/origin, cắt luồng chậm, checkpoint nền; an toàn dữ liệu kiểu Chrome (không fsync, không hash, Resume không đọc lại `.part`); UI bỏ tùy chọn nâng cao khi thêm tải; mục tiêu benchmark K1–K7 | 0007, 0008 |
| 1.2 | 18/12/2026 | Hành vi file kiểu Chrome: bỏ Locate; SHA-256 chỉ khi có `expected_sha256`; `.part` mất/sửa → dừng, cho Restart/Hủy; file xong bị dời/xóa → "File không tồn tại" | 0006 |
| 1.1 | 17/12/2026 | R12: chỉ 1 file tải một lúc, còn lại xếp hàng FIFO. R13: file đang tải dùng toàn bộ băng thông | 0005 |
| 1.0 | 16/12/2026 | Bản đầu | — |

**Trạng thái:** Yêu cầu sản phẩm đã xác nhận; các mặc định kỹ thuật và phạm vi giao thức chi tiết bên dưới là đề xuất cần nghiệm thu. Không phải kết quả benchmark.

## 1. Mục tiêu và ràng buộc

Ứng dụng desktop local-first trên Windows 10/11. Người dùng dán URL, chọn vị trí lưu nếu cần và Download. Engine tự lựa chọn chiến lược để tối đa hóa goodput (byte hữu ích, không trùng lặp trên giây), giảm thời gian hoàn thành, bảo toàn dữ liệu và thích nghi với server/mạng không biết trước. Không yêu cầu sửa server, proxy riêng hay cấu hình router. Không giả định băng thông ổn định, Range được hỗ trợ hoặc URL luôn còn hiệu lực. Không vượt giới hạn vật lý, quyền truy cập, quota hay chính sách server. Không cam kết nhanh hơn IDM trong mọi trường hợp.

Quy ước: **C** = người dùng đã xác nhận; **D** = mặc định đề xuất, có thể điều chỉnh; **O** = mục mở tại §13, cần xác nhận trước khi phát hành tính năng liên quan. MUST = bắt buộc; SHOULD = nên có.

## 2. Requirements sản phẩm

| ID | Yêu cầu | Quyết định | Nguồn |
|---|---|---|---|
| R01 | OS | Windows 10/11 | C |
| R02 | Mất mạng | Chờ tối đa 20 giây | C |
| R03 | Mạng phục hồi | Chỉ Resume thủ công | C |
| R04 | Cancel | Hỏi giữ hay xóa dữ liệu tải dở | C |
| R05 | Thoát app | Lưu trạng thái và dữ liệu an toàn | C |
| R06 | Mở lại app | Không tự Resume | C |
| R07 | Nút X | Thoát app, không chạy ngầm | C |
| R08 | Không hỗ trợ Resume | Hỏi trước khi tải lại | C |
| R09 | Hết dung lượng | Dừng và báo lỗi | C |
| R10 | Trùng tên | Tự đổi tên, không ghi đè | C |
| R11 | Giao thức | Chỉ HTTP/HTTPS (HTTP/1.1, HTTP/2, HTTP/3); bỏ các giao thức khác | C (đổi 20/12/2026, ADR 0009) |
| R12 | Tải đồng thời | Chỉ 1 file tại một thời điểm; các file khác vào hàng đợi (QUEUE) FIFO, tự chạy lần lượt | C (đổi 17/12/2026) |
| R13 | Băng thông | File đang tải dùng toàn bộ băng thông (không chia giữa nhiều download) | C (đổi 17/12/2026) |
| R14 | Hiệu năng | Ưu tiên tốc độ tối đa | C |
| R15 | Lưu file dở | Giữ vô hạn, không tự dọn | C |
| R16 | File hoàn thành bị di chuyển/xóa | History giữ `final_path`; khi mở kiểm tra tồn tại, không có thì báo "File không tồn tại", không tải lại (giống Chrome) | C (đổi 18/12/2026) |
| R17 | File dở bị đổi tên/di chuyển/xóa/sửa | Dừng tải và báo lỗi rõ ràng (giống Chrome); cho Restart hoặc Hủy, không dùng Locate | C (đổi 18/12/2026) |
| R18 | Local-first | Không tài khoản, telemetry hay server riêng mặc định | D |
| R19 | Thư mục lưu | Downloads mặc định, cho phép chọn khác | D |
| R20 | Điều khiển | Pause, Resume, Cancel, Restart, Queue, Pause All, Resume All | D |
| R21 | Tốc độ | Không giới hạn mặc định; tùy chọn giới hạn toàn cục | D |
| R22 | Tự khởi động/khôi phục | Không tự khởi động Windows mặc định; không tự tải khi mở lại | D |
| R23 | Lịch sử | Xóa lịch sử không xóa file đã hoàn thành; tác vụ dở cần lựa chọn giữ/xóa rõ ràng | D |
| R24 | An toàn | Không mở/chạy file vừa tải tự động; không bỏ qua TLS | D |

## 3. Phạm vi giao thức & 3 tầng tối ưu tốc độ (đã tách riêng)

Đặc tả chi tiết của 3 tầng quyết định tốc độ tải đã được tách sang 3 file độc lập:
1. **Tầng Mạng & Giao thức HTTP:** [docs/spec/01-network-transport.md](docs/spec/01-network-transport.md)
2. **Tầng Điều phối luồng & Lập lịch:** [docs/spec/02-scheduler-adaptive.md](docs/spec/02-scheduler-adaptive.md)
3. **Tầng Bộ đệm & Ghi đĩa:** [docs/spec/03-buffer-storage.md](docs/spec/03-buffer-storage.md)

## 4. Pipeline hoàn chỉnh

```mermaid
flowchart TD
 A[Paste URL / batch] --> B[Validate URL and choose adapter]
 B --> C[Create persistent job and reserve safe output name]
 C --> Q[Global queue FIFO: 1 active job]
 Q --> D[Resolve resource, redirects, auth, metadata]
 D --> E[Probe capabilities and validate identity]
 E --> F[Check storage and prepare partial file]
 F --> G{Strategy}
 G -->|No safe random access| H[Single stream]
 G -->|Safe random access| I[Adaptive parallel units]
 G -->|Media or torrent| J[Adapter-specific units]
 H --> K[Bounded buffer and positional/stream writer]
 I --> K
 J --> K
 K --> L[Durable checkpoints and progress]
 L --> M{All required bytes or units received?}
 M -->|No| N[Measure goodput, errors and disk]
 N --> G
 M -->|Yes| O[Verify coverage, length and available trusted hash]
 O --> P[Finalize: check size, atomic publish]
 P --> R[COMPLETED and history]
 D -. error .-> X[Failure policy / user action]
 E -. error .-> X
 K -. error .-> X
 O -. error .-> X
 X -->|Manual resume or permitted retry| Q
```

Đây là luồng logic: transport, writer, metrics và checkpoint chạy đồng thời. Vòng lặp không tạo lại kết nối/resolve tài nguyên sau mỗi chunk; chỉ đánh giá lại khi cần. Error handling áp dụng xuyên suốt tất cả stage.

### 4.1 Input và tạo tác vụ

- Nhận URL đơn hoặc nhiều dòng; tạo job UUID, lưu queue/state, chống trùng tên giữa file hiện có và các job đang giữ chỗ; không tự gộp hai URL giống nhau (cảnh báo duplicate).
- Chi tiết probe/discovery, redirect, validator và giao thức xem tại [01-network-transport.md](docs/spec/01-network-transport.md).

*(Mục **4.2 Adaptive download core** đã tách sang [02-scheduler-adaptive.md](docs/spec/02-scheduler-adaptive.md); mục **4.4 Storage, checkpoint và integrity** đã tách sang [03-buffer-storage.md](docs/spec/03-buffer-storage.md).)*

### 4.3 Hàng đợi (queue)

- **Chỉ 1 job hoạt động tại một thời điểm (R12).** Các job còn lại ở trạng thái QUEUED trong hàng đợi FIFO, có thể đổi thứ tự. Khi job đang chạy kết thúc hoặc nhường slot, job đầu hàng đợi tự chạy (trừ job bị khóa dispatch, xem dưới). Một job paused/failed/interrupted/action-required nhường slot; job verifying/finalizing vẫn giữ slot tới khi kết thúc để giới hạn áp lực disk.
- **File đang tải dùng toàn bộ băng thông (R13).** Không chia băng thông giữa nhiều download. Song song hóa chỉ diễn ra *bên trong* job đang chạy ([02-scheduler-adaptive.md](docs/spec/02-scheduler-adaptive.md)). Giới hạn tốc độ toàn cục (R21) nếu người dùng bật thì áp cho job đang chạy.
- Resume thủ công đưa job trở lại QUEUED tại vị trí `queue_order` của nó; nếu slot trống thì chạy ngay. Retry ngắn giữ slot; chờ Retry-After dài nhường slot cho job kế tiếp. Sau app restart, mọi job chưa hoàn tất cần thao tác thủ công. Sau mất mạng, tạm khóa auto-dispatch các job đã có trong queue; Resume All hoặc Resume từng job để chạy lại.

## 5. State machine

```mermaid
stateDiagram-v2
 [*] --> QUEUED
 QUEUED --> ANALYZING
 ANALYZING --> DOWNLOADING
 DOWNLOADING --> RETRYING
 RETRYING --> DOWNLOADING
 DOWNLOADING --> WAITING_FOR_NETWORK
 RETRYING --> WAITING_FOR_NETWORK
 WAITING_FOR_NETWORK --> PAUSED: network returns within 20s
 WAITING_FOR_NETWORK --> INTERRUPTED: deadline
 DOWNLOADING --> PAUSED: manual pause
 PAUSED --> QUEUED: manual resume
 INTERRUPTED --> QUEUED: manual resume
 DOWNLOADING --> VERIFYING
 VERIFYING --> FINALIZING
 FINALIZING --> COMPLETED
 DOWNLOADING --> FAILED: storage or terminal error
 FAILED --> QUEUED: manual retry
 ANALYZING --> ACTION_REQUIRED
 ACTION_REQUIRED --> QUEUED: user resolves
```

Sơ đồ trên chỉ biểu diễn luồng chính; bảng sau là quy tắc chuẩn, áp dụng cả khi đang analyzing/retrying/verifying/finalizing nếu thích hợp. Các command được tuần tự hóa theo job; COMPLETED là terminal đối với download, không bị Pause/Cancel làm mất file. Trạng thái và reason code tách riêng.

| State | Ý nghĩa / chuyển tiếp |
|---|---|
| QUEUED | Chờ slot; Pause/Cancel được; khi mất mạng giữ nguyên QUEUED nhưng khóa auto-dispatch cho đến khi online và có thao tác Resume/Resume All |
| ANALYZING | Resolve/probe/revalidate; lỗi -> RETRYING/FAILED/ACTION_REQUIRED; mất mạng -> WAITING_FOR_NETWORK |
| DOWNLOADING | Transfer đang chạy; Pause/Cancel/lỗi/mất mạng -> trạng thái tương ứng |
| RETRYING | Backoff có giới hạn; thành công quay lại analyze/transfer |
| WAITING_FOR_NETWORK | Deadline 20s; không tự mở transfer mới; mạng lại -> PAUSED, hết hạn -> INTERRUPTED |
| PAUSED | Lưu dữ liệu; chỉ manual Resume; Cancel/Restart được |
| INTERRUPTED | Mất mạng, crash, shutdown hoặc thoát app; chỉ manual Resume |
| ACTION_REQUIRED | Cần URL/auth mới, xác nhận restart, xử lý file dở bị mất/sửa hoặc validator/checksum |
| FAILED | Lỗi terminal hoặc hết retry; giữ dữ liệu nếu còn; manual retry/resume sau khi xử lý |
| VERIFYING | Kiểm tra độ phủ/kích thước (và SHA-256 nếu có `expected_sha256`); lỗi -> ACTION_REQUIRED/FAILED |
| FINALIZING | Commit file; khóa ngắn các command phá hủy; reconcile nếu lỗi/crash |
| COMPLETED | File hoàn thành; History/Open (kiểm tra tồn tại)/Remove record |
| CANCELLED_KEEP | Hủy nhưng giữ file + metadata; chỉ Resume nếu người dùng chọn restore job rõ ràng |
| CANCELLED_DELETE | Đã dừng writer và xóa partial thành công; không Resume; có thể tạo job mới |

Transitions chung: Pause dừng cấp việc, cancel transfer có kiểm soát, flush/checkpoint, giải phóng slot. Cancel mở hộp thoại `Giữ dữ liệu / Xóa dữ liệu / Quay lại`; chỉ đổi trạng thái sau lựa chọn. Nếu xóa thất bại, báo lỗi và giữ record/path để xử lý lại; không báo đã xóa. Restart phải xác nhận trước khi xóa partial, tạo generation mới và giữ job identity/history phù hợp. Nếu file final đã publish, Cancel không được xóa file đó. Pause/Cancel trong FINALIZING xử lý sau điểm commit an toàn; nếu đã hoàn thành, thông báo không còn tác vụ tải để hủy.

## 6. Edge cases và Recovery policies

### 6.1 Mất mạng: quy tắc 20 giây

- Phân biệt mất kết nối hệ điều hành/default route thực sự với origin stall, DNS lỗi hoặc server chậm. Không coi 5 giây không có byte là bằng chứng duy nhất mất Internet. Dùng Windows network event + lỗi transport; debounce ngắn (D: 1s) nếu cần.
- t=0 khi xác định mất mạng: ngừng cấp unit mới, dừng transfer bị ảnh hưởng, giữ/flush byte đã ghi, persist checkpoint ngay, hiển thị countdown 20s. Không đợi 20s mới lưu. Cửa sổ 20s đóng vai trò trạng thái phân loại mất mạng ngắn vs dài (`WAITING_FOR_NETWORK`) để tránh spam lỗi khi mạng chập chờn.
- Nếu mạng lại trong 20s (ví dụ t=7s): kết thúc chờ, PAUSED với reason `NETWORK_RECOVERED`. **Không tự Resume.** Nếu hết t=20s: INTERRUPTED với `NETWORK_TIMEOUT`. File `.part` và metadata được giữ vô hạn; không xóa, không chuyển thư mục, không retry vô hạn. Khi mạng trở lại sau đó, vẫn chờ người dùng.
- Nếu người dùng Resume trong lúc offline, báo chưa có mạng và không chạy. Khi Resume sau khi online: resolve lại nếu cần, validate resource, reset network-specific metrics/concurrency, tải vùng thiếu nếu an toàn; nếu không resume được, hỏi restart. Không tính thời gian offline vào retry budget của server.
- Nếu đổi Wi-Fi nhưng transfer vẫn hoạt động hợp lệ và không mất kết nối xác nhận: tiếp tục, reset profile và re-probe. Nếu thực sự mất mạng dù chỉ ngắn, áp dụng manual resume. Đây là mặc định diễn giải R02/R03.
- Pause/Cancel/Exit trong 20s luôn được phép. Sleep: checkpoint trước khi có thể; khi wake không tự Resume các job bị gián đoạn (D).

### 6.2 Vòng đời ứng dụng (App lifecycle)

*(Bảng lỗi mạng/server đã chuyển sang [01-network-transport.md](docs/spec/01-network-transport.md); bảng lỗi file/ổ cứng đã chuyển sang [03-buffer-storage.md](docs/spec/03-buffer-storage.md).)*

| Tình huống | Hành vi |
|---|---|
| Pause / Cancel keep | Giữ file + metadata vô hạn; không tự resume |
| Nút X / Exit | Ngừng nhận job, dừng transfer, lưu checkpoint, đóng DB và tiến trình; không tray/background |
| Crash / power loss / force kill | Startup reconcile file/DB; resume thủ công từ checkpoint gần nhất |
| App startup | Không tự dispatch bất kỳ job cũ nào; completed giữ lịch sử, các job chưa xong chờ thao tác |
| Hai instance app | D: single instance bằng OS mutex; tránh hai writer cùng DB/file |
| DB lỗi / metadata mất | Không xóa partial; báo lỗi, backup/recovery nếu có; không resume nếu thiếu extent/identity an toàn |

## 7. Mặc định vòng đời ứng dụng

*(Tham số mặc định của 3 tầng tốc độ nằm tại [01-network-transport.md](docs/spec/01-network-transport.md), [02-scheduler-adaptive.md](docs/spec/02-scheduler-adaptive.md) và [03-buffer-storage.md](docs/spec/03-buffer-storage.md).)*

| Tham số | Giá trị khởi đầu |
|---|---|
| Network loss wait | 20s (C) |
| Network event debounce / fallback check | 1s / 2–5s |
| Active jobs | 1 (C, cố định; không cấu hình) |
| Exit grace | 10s mục tiêu; nếu chưa xong, hiển thị đang lưu và cho force exit có cảnh báo |
| Partial retention | Vô hạn (C) |
| History retention | Vô hạn, xóa thủ công (D) |

## 8. System architecture và technology stack

Kiến trúc đề xuất (D): Desktop UI Tauri + React + TypeScript, Rust core độc lập UI chạy trên **Tokio**, **pure-Rust HTTP stack** (`hyper` + `h2` + `quinn` cho HTTP/1.1, HTTP/2, HTTP/3 và `rustls` + `rustls-platform-verifier` dùng Windows certificate store), và **SQLite (WAL mode)** cho persistence. Chọn pure-Rust thay vì libcurl C FFI giúp build Windows gọn, kiểm soát buffer pool/backpressure native async với Tokio và hỗ trợ HTTP/3 không phụ thuộc Schannel. Các adapter P1/P2 (FTP, SSH/SFTP, SMB, Torrent, Media) dùng crate/thư viện chuyên biệt khi triển khai. Chưa khóa phiên bản dependency; cần kiểm tra compatibility Windows 10/11, license và security trước khi chọn.

```text
app/
  ui/                   # views, dialogs, progress, history
  application/          # commands, queries, event subscriptions
  core/
    job/                # state machine, serialized commands, cancellation
    queue/              # FIFO queue (1 active job), global limits
    scheduler/          # unit leasing, interval map, dynamic chunks
    adaptive/           # controller, metrics, protocol preferences
    recovery/           # retry, network interruption, resume
    resource/           # descriptors, validators, auth boundaries
  transport/
    contract/           # adapter traits, capability flags, errors, FakeTransport
    http/               # HTTP/1.1, HTTP/2, HTTP/3 range + fallback
  storage/              # partial files, offset writes, finalize, quota
  persistence/          # SQLite, migrations, durable checkpoints
  platform/windows/     # network events, credential store, single instance
  tests/                # unit, integration, fault injection, benchmark
```

UI không sở hữu transfer state; core là source of truth. Dùng command/result và event có sequence number; UI reconnect đọc snapshot trước rồi nhận event mới. Worker chỉ trả kết quả có job generation/lease hợp lệ, không tự ghi DB state tùy ý. Không giữ mutex xuyên suốt network await; hủy phải có cancellation token và giới hạn tài nguyên.

### 8.1 Data model tối thiểu

| Entity | Fields chính |
|---|---|
| Job | UUID, generation, adapter, state, reason, created/updated_at, queue_order, user_intent, target_path, staging_path, bytes_total nullable |
| Resource | original/final URL (protected), size nullable, etag nullable, last_modified nullable, content_encoding nullable, checksum algorithm/value nullable, auth_ref, capabilities |
| Extent / Unit | job_id, generation, start/end hoặc unit_id, durable_offset, digest (cột giữ lại nhưng bỏ trống từ ADR 0008), status; khoảng byte nội bộ [start,end) |
| Checkpoint | job_id, generation, sequence, durable_bytes, timestamp, storage identity |
| Preferences | target directory, speed cap, memory budget, notification preferences |
| History / Errors | job_id, event/time, reason code, sanitized details; không log secret |

Dùng 64-bit offset/size, transaction, schema migration có backup, bounded event history. HTTP Range inclusive end chuyển đổi rõ từ interval half-open. Trạng thái progress không suy ra từ size file tạm. Không lưu raw credential/token trong telemetry hoặc log. Nếu URL có signed query cần lưu để resume, bảo vệ bằng DPAPI hoặc yêu cầu URL mới.

### 8.2 API/command tối thiểu

`CreateJob(url, targetDir?, preferredName?, authRef?)`, `Start(jobId)`, `Pause(jobId)`, `Resume(jobId)`, `Cancel(jobId, Keep|Delete)`, `Restart(jobId, confirmed)`, `UpdateUrl(jobId, url)`, `ReorderQueue`, `PauseAll`, `ResumeAll`, `RemoveHistory`, `SetPreferences`, `GetSnapshot`, `Shutdown`.

Events: `JobStateChanged`, `ProgressUpdated`, `NetworkStateChanged`, `RetryScheduled`, `UserActionRequired`, `StorageError`, `JobCompleted`. Idempotent commands khi có thể; command không hợp lệ cho state hiện tại trả lỗi rõ ràng. UI cập nhật tiến độ khoảng 2–4 lần/giây để không tăng CPU quá mức; metrics nội bộ riêng.

## 9. UI và hành vi người dùng

- Main: ô dán URL, Download, thư mục lưu mặc định/chooser; danh sách tên, size (nếu biết), progress, speed, ETA (nếu đủ dữ liệu), trạng thái/reason, Pause/Resume/Cancel; queue và history. Batch paste là tiện ích đề xuất. **Không có tùy chọn nâng cao khi thêm tải** (Spec 1.3, chủ dự án quyết định 20/12/2026): tên file lấy từ server, không nhập SHA-256, không nhập header Authorization/Cookie; thông tin đăng nhập chỉ được hỏi khi server trả 401/403 (dialog auth/URL). `expected_sha256` vẫn có ở engine/CLI.
- Progress: byte thực nhận duy nhất và byte durable khi cần, không dùng size preallocation. ETA dựa trên EWMA, hiển thị `--` khi chưa biết; không hiển thị 100% hoàn thành trước verify/finalize.
- Dialog bắt buộc: Cancel keep/delete/back; Restart xác nhận mất tiến trình; Resume không khả dụng; resource changed; auth/URL required; disk full; file integrity failure / partial missing; exit force nếu lưu chưa xong.
- Completed: Open file/Open folder theo yêu cầu, kiểm tra path tồn tại; không tự chạy executable. Windows notification khi hoàn thành/lỗi là D, có thể tắt.
- Settings: giới hạn tốc độ tùy chọn; đường dẫn mặc định; không cần người dùng chỉnh chunk/connections ở chế độ thường. Advanced diagnostics có thể hiển thị protocol, stream count, goodput, retry và reason code.

## 10. Security, reliability và non-functional requirements

- HTTPS certificate và hostname verification bắt buộc; SFTP/SCP kiểm tra host key, yêu cầu xác nhận tin cậy khi phù hợp. Không downgrade từ HTTPS sang HTTP có credential nếu chưa được xác nhận.
- Chỉ scheme được adapter allowlist; không thực thi URL/script/command shell. Bảo vệ redirect đến local/private network: mặc định chặn redirect bất ngờ từ public origin sang loopback/private/link-local; cho phép người dùng chủ động tải LAN/UNC theo adapter và quyền OS. Không yêu cầu quyền admin mặc định.
- Sanitize server-provided filenames; xử lý Unicode, case-insensitive collision, Windows reserved names, path traversal, symlink/junction/reparse-point và race trước ghi/xóa. Kiểm tra identity/ownership trước destructive operation. Không log Authorization, Cookie, signed URL hay mật khẩu.
- Rate limits áp dụng ở toàn app; tôn trọng server. Tải P2P có thể upload và lộ IP cho peer: cần UI thông báo/consent riêng trước khi kích hoạt, không tự seed vô hạn mặc định; D: dừng seeding khi job hoàn tất nếu adapter cho phép, cho phép người dùng cấu hình upload trong phạm vi giao thức.
- Không thu telemetry mặc định. Không dùng remote service để resolve URL nếu chưa có đồng ý. Logs local có rotation (D: 5 x 10 MiB); tùy chọn export sanitized diagnostics.
- Không deadlock khi pause/cancel/exit; bộ nhớ bounded; disk backpressure; UI responsive. Không claim throughput/CPU tuyệt đối trước benchmark. Không tự xóa file dở kể cả khi hết disk; chỉ báo và cho người dùng quản lý.
- Phân phối app: installer/uninstaller không xóa file người dùng tải; giữ metadata mặc định hoặc hỏi khi uninstall (D). Ký code/installer và update có xác minh nếu phát hành công khai; không cần auto-update trong P0.

## 11. Acceptance tests và benchmark

### 11.1 Functional / fault injection (bắt buộc trước release core)

| ID | Kịch bản | Pass criteria |
|---|---|---|
| T01 | HTTP 206 hợp lệ, file lớn | Tải đủ byte, hash khớp fixture, không overlap/hole |
| T02 | HEAD lỗi hoặc server trả 200 cho Range | Single stream an toàn, không ghép sai |
| T03 | Unknown length, file rỗng, 416 | Xử lý đúng EOF/size, không chia range sai |
| T04 | Range có Content-Range sai / gzip / short body | Reject hoặc fallback an toàn, không publish file hỏng |
| T05 | ETag thay đổi giữa worker hoặc Resume | Dừng ghép, giữ partial, hỏi restart |
| T06 | Mất mạng 7s rồi có lại (trong 20s) | PAUSED, file còn, không tự tải tiếp |
| T07 | Mất mạng >20s | INTERRUPTED tại deadline với sai số scheduling nhỏ; giữ partial; không tự resume khi mạng lại |
| T08 | Đổi Wi-Fi rồi manual Resume | Revalidate identity, tải đúng vùng thiếu, reset adaptive profile |
| T09 | Resume không hỗ trợ | Hỏi trước khi restart; từ chối không xóa dữ liệu |
| T10 | Cancel keep/delete/back | Đúng lựa chọn; không xóa file final hoặc file khác; restore keep khả dụng |
| T11 | Close X khi đang tải | Tiến trình thoát, checkpoint hợp lệ; reopen không tự chạy |
| T12 | Kill process/power-loss simulation tại write/checkpoint | Không tin vùng chưa durable; resume thủ công và hash khớp |
| T13 | Crash tại rename/DB commit | Reconcile, không duplicate/xóa file không thuộc job |
| T14 | Disk full, permission denied, removable disk removed | Dừng, thông báo rõ, giữ partial còn khả dụng |
| T15 | Partial rename/move/delete/thay bằng file khác/bị cắt ngắn | Không ghi nhầm; dừng tải và báo lỗi rõ ràng (giống Chrome), cho Restart/Cancel. Sửa nội dung tại chỗ (cùng file, đủ dài) không được kiểm tra (ADR 0008) |
| T16 | Completed file moved/deleted | History báo "File không tồn tại" tại path cũ; không tải lại |
| T17 | Trùng tên và concurrent finalize | Tên suffix khác nhau, không overwrite |
| T18 | 5 job cùng lúc | Đúng 1 active, 4 QUEUED; chạy lần lượt theo FIFO (kể cả khi đổi thứ tự); job terminal/paused nhường slot cho job kế tiếp |
| T19 | 3 job, có giới hạn tốc độ toàn cục | Chỉ job đang chạy nhận băng thông, dùng được toàn bộ giới hạn; job trong queue không mở kết nối nào |
| T20 | 429/503 Retry-After, retry exhaustion | Tuân thủ deadline, cap retry, không tăng concurrency chống lại server |
| T21 | URL/auth hết hạn, refresh URL khác nội dung | ACTION_REQUIRED, không resume dữ liệu khác identity |
| T22 | Bad TLS, redirect loop, cross-origin auth | Dừng an toàn, không rò secret |
| T23 | Checksum mismatch | Không publish COMPLETED, giữ partial và báo lỗi |
| T24 | Pause/Resume/Cancel đồng thời với callback cũ | Không race/ghost transfer; generation/lease guard hoạt động |
| T25 | 10 GB+ / offset >4 GB | Không overflow; hash đúng, bounded memory |
| T26 | Restart app với queue cũ | Không tự chạy job cũ |
| T27 | Path traversal, ADS, junction, filename reserved | Không ghi/xóa ngoài đích được phép |
| T28 | Retry đang chờ rồi Pause/Exit | Không tự hồi sinh job sau timer hết hạn |
| T29 | P0 nhận URL protocol chưa triển khai | Báo unsupported rõ ràng, không crash/giả thành công |
| T30 | Mất mạng trong resolving/queued/retrying | Policy áp dụng đúng; không tự dispatch job cũ sau khi online |

### 11.2 Performance benchmark

Mục tiêu nghiệm thu hiệu năng K1–K7 và phương pháp đo `hg-bench` đã chuyển sang [docs/spec/02-scheduler-adaptive.md](docs/spec/02-scheduler-adaptive.md) (kết quả đo mới nhất xem tại [docs/PHASE2_BENCHMARK.md](docs/PHASE2_BENCHMARK.md)).

## 12. Implementation roadmap

1. **Foundation:** Rust core, state machine, DB schema, adapter contract, fake transport, file storage/checkpoint; unit tests cho transition và interval map.
2. **P0 Single HTTP:** resolve, redirects, auth cơ bản, stream write, pause/cancel/exit, manual resume an toàn, history; test fault injection.
3. **P0 Parallel HTTP:** range verification, extent leasing, positional writes, worker retry, dynamic chunk scheduler; benchmark fixed concurrency trước.
4. **Adaptive controller:** metrics, probing, queue 1 job, network event/20s policy, protocol selection và bounded buffers; benchmark với baseline.
5. **Desktop UI:** Tauri UI, dialogs, queue/history/settings, Windows packaging, startup recovery, security hardening. Có thể làm UI tối giản song song sau command API ổn định.
6. **Release gate (v1.0 HTTP/HTTPS):** tất cả acceptance tests liên quan pass, benchmark có báo cáo, không lỗi mất dữ liệu, dependency/license review, Windows 10/11 test, đóng gói bộ cài/exe sạch. *(Đã bỏ các bước P1/P2 Adapters theo ADR 0009.)*

## 13. Các quyết định chưa được người dùng xác nhận riêng

Không còn câu hỏi bắt buộc để bắt đầu **core HTTP/HTTPS**. Tuy nhiên không thể coi phạm vi sản phẩm cuối đã hoàn toàn đóng: các vấn đề dưới đây dùng default để không chặn core và cần xác nhận trước module liên quan.

| ID | Vấn đề | Mặc định đề xuất / điểm cần chốt |
|---|---|---|
| O01–O04 | Phạm vi giao thức mở rộng (FTP, SSH, SMB, Torrent, Media, Provider, Extractor) | **Đã đóng 20/12/2026 (ADR 0009):** bỏ Phase 4, chốt chỉ HTTP/HTTPS. |
| O05 | Tải đồng thời / chia băng thông | **Đã chốt 17/12/2026:** chỉ 1 file tải tại một thời điểm, còn lại xếp hàng FIFO; file đang tải dùng toàn bộ băng thông. |
| O06 | Cancel giữ dữ liệu | Tác vụ CANCELLED_KEEP có thể restore thủ công; không chạy lại tự động. |
| O07 | Mạng phục hồi trong 20s và sau 20s | Trong 20s PAUSED, sau 20s INTERRUPTED; cả hai đều manual Resume. |
| O08 | Đổi Wi-Fi không gián đoạn | Tiếp tục nếu transport vẫn hợp lệ; re-probe. Nếu mất mạng xác nhận thì manual Resume. |
| O09 | Không có strong identity | Ưu tiên an toàn: single stream, không resume/parallel không thể xác minh. Có thể giảm tốc độ ở server thiếu validator. |
| O10 | File dở/hoàn thành bị di chuyển/xóa | **Đã chốt 18/12/2026:** hành vi giống Chrome (dừng & báo lỗi cho `.part`; báo "File không tồn tại" cho file đã xong; bỏ Locate, chỉ băm SHA-256 khi có `expected_sha256`). Xem ADR 0006. |
| O11 | Stack / license / kiến trúc | Rust + Tokio + pure-Rust HTTP (hyper/h2/quinn/rustls) + SQLite (WAL) + Tauri; kiểm tra license và dependency trước khi khóa. |
| O12 | UI, branding, installer, notification | UI chức năng tối giản, không yêu cầu account; branding và phân phối công khai chưa chốt. |

**Note cho implementation:** R01–R15 là yêu cầu đã xác nhận; không được tự thay đổi. Các quyết định D/O là baseline kỹ thuật đề xuất, không phải user confirmation riêng. Nếu phát hiện mâu thuẫn, ghi ADR (Architecture Decision Record) trước khi đổi policy. Không có pipeline bảo đảm tối đa hóa tuyệt đối tốc độ trong mọi mạng/server; tối ưu thực nghiệm, giữ tính đúng đắn và bảo toàn dữ liệu là điều kiện bắt buộc. Tài liệu này chưa được benchmark hoặc kiểm chứng bằng một bản app chạy thực tế.

## 14. Tài liệu kỹ thuật tham chiếu

- HTTP Semantics (Range, validators, Retry-After): https://www.rfc-editor.org/rfc/rfc9110
- HTTP/3: https://www.rfc-editor.org/rfc/rfc9114
- QUIC: https://www.rfc-editor.org/rfc/rfc9000
- hyper (Rust HTTP): https://hyper.rs/
- quinn (Rust QUIC / HTTP/3): https://github.com/quinn-rs/quinn
- rustls: https://github.com/rustls/rustls
- SQLite atomic commit & WAL: https://www.sqlite.org/atomiccommit.html và https://www.sqlite.org/wal.html
- Rust Windows positional file I/O: https://doc.rust-lang.org/std/os/windows/fs/trait.FileExt.html
- Tauri: https://tauri.app/

Các đường dẫn là tài liệu nền tảng để kiểm tra khi triển khai; phiên bản thư viện và hỗ trợ backend cụ thể chưa được xác minh trong lần soạn đặc tả này.
