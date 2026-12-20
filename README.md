# HyperGrab

Download engine local-first cho Windows 10/11 (Rust). Đặc tả: [fast-download-engine-spec.md](fast-download-engine-spec.md) ·
Kế hoạch: [implementation-phases.md](implementation-phases.md) · Báo cáo Phase 1: [docs/PHASE1_REPORT.md](docs/PHASE1_REPORT.md)

Môi trường tự chứa trong thư mục — xem [docs/DEV_ENVIRONMENT.md](docs/DEV_ENVIRONMENT.md):

```bash
source ./env.sh          # hoặc: . .\env.ps1
cargo test --workspace
cargo run -p hypergrab-cli -- --help
```
