# Môi trường phát triển (self-contained)

> **Quy tắc dự án:** thư mục `HyperGrab/` được coi như một **VM độc lập**. Không cài đặt bất kỳ
> toolchain, package, thư viện hay biến môi trường nào ra ngoài thư mục này (không sửa PATH/registry
> của Windows, không `rustup`/`cargo install` toàn cục). Chỉ được dùng thêm công cụ **đã có sẵn** trên máy.

## Những gì nằm trong dự án

| Thư mục | Nội dung | Git |
|---|---|---|
| `.toolchain/rustup` | `RUSTUP_HOME` — Rust 1.100.1 `x86_64-pc-windows-gnu` (profile minimal) | ignore |
| `.toolchain/cargo` | `CARGO_HOME` — cargo, registry cache, crates đã tải | ignore |
| `.toolchain/node` | Portable Node.js v22.14.0 (`node`, `npm`, `npx`) cho `app/ui` | ignore |
| `.toolchain/npm-cache` | `NPM_CONFIG_CACHE` — npm cache cục bộ | ignore |
| `target/` | Build output | ignore |
| `.tmp/` | `TMP`/`TEMP` khi chạy test (tempdir, fixture) | ignore |

Công cụ có sẵn trên máy được dùng lại: **MinGW-w64 gcc 14.2** (biên dịch SQLite bundled, `ring`, BLAKE3),
Python 3.11 (script tiện ích). Không cần Visual Studio Build Tools.

## Kích hoạt môi trường

Git Bash:

```bash
source ./env.sh
```

PowerShell:

```powershell
. .\env.ps1
```

Script chỉ đặt biến cho **phiên shell hiện tại**: `RUSTUP_HOME`, `CARGO_HOME`, `PATH` (thêm
`.toolchain/cargo/bin`), `TMP`/`TEMP` → `.tmp/`.

## Lệnh thường dùng

**Cách nhanh nhất:** bấm đúp `run-checks.cmd` ở thư mục gốc. Script chạy lần lượt build UI → build Rust → test →
benchmark → build app GUI, ghi log vào `target\hg-logs\` (tóm tắt ở `summary.txt`, gồm tổng test pass/fail và kết quả K1–K7 PASS/CHƯA ĐẠT) và ghi đè `docs/PHASE2_BENCHMARK.md`.
Tùy chọn: `run-checks.cmd -SkipBench` (bỏ benchmark ~8–10 phút), `-SkipDesktop`.

Chạy tay từng lệnh:

```bash
cargo build --workspace
cargo test --workspace            # Toàn bộ unit + fault-injection + parallel H1/H2/H3 + E2E CLI
cargo run -p hg-tests --release --bin hg-bench -- --runs 5 --slow-runs 2 --report docs/PHASE2_BENCHMARK.md
(cd app/ui && npm run build)      # Build giao diện React + TypeScript
cargo run -p hypergrab-desktop    # Chạy ứng dụng Desktop Windows (Tauri v2)
```

CLI harness (dữ liệu app mặc định ở `%LOCALAPPDATA%\HyperGrab`; khi thử nghiệm nên trỏ vào `.tmp`):

```bash
cargo run -p hypergrab-cli -- --data-dir .tmp/app --download-dir .tmp/dl add https://example.com/file.zip
cargo run -p hypergrab-cli -- --data-dir .tmp/app --download-dir .tmp/dl list
cargo run -p hypergrab-cli -- --data-dir .tmp/app --download-dir .tmp/dl resume <id-prefix>
```

Test server cục bộ (chỉ dùng cho test, spec §11.2):

```bash
cargo run -p hg-tests --bin hg-testserver -- --size-mib 128 --rate-kib 16384
```

## Cài lại từ đầu (nếu xoá `.toolchain/`)

```bash
mkdir -p .toolchain
curl -sSfL -o .toolchain/rustup-init.exe https://static.rust-lang.org/rustup/dist/x86_64-pc-windows-gnu/rustup-init.exe
RUSTUP_HOME="$PWD/.toolchain/rustup" CARGO_HOME="$PWD/.toolchain/cargo" \
  ./.toolchain/rustup-init.exe -y --no-modify-path --default-host x86_64-pc-windows-gnu \
  --default-toolchain none --profile minimal
rm .toolchain/rustup-init.exe
source ./env.sh && cargo --version   # rust-toolchain.toml tự cài đúng 1.100.1
```

`--no-modify-path` bảo đảm không ghi PATH; rustup không tạo mục registry khi dùng cờ này (đã kiểm tra).
