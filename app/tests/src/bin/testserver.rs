//! Standalone test server for the CLI harness (spec §11.2: test-only server).
//! Serves `/file.bin` with deterministic content, Range + strong ETag, optional throttle.

use clap::Parser;
use hg_tests::{fixture, sha256_hex, Route, TestServer};

#[derive(Parser)]
struct Args {
    /// Size in MiB.
    #[arg(long, default_value_t = 128)]
    size_mib: usize,
    /// Throttle in KiB/s (0 = unlimited).
    #[arg(long, default_value_t = 0)]
    rate_kib: u64,
    #[arg(long, default_value_t = 7)]
    seed: u64,
}

#[tokio::main]
async fn main() {
    let a = Args::parse();
    let body = fixture(a.size_mib * 1024 * 1024, a.seed);
    let sha = sha256_hex(&body);
    let srv = TestServer::start().await;
    let mut r = Route::new(body);
    if a.rate_kib > 0 {
        r = r.rate(a.rate_kib * 1024);
    }
    srv.add("/file.bin", r);
    println!("URL {}", srv.url("/file.bin"));
    println!("SHA256 {sha}");
    use std::io::Write;
    std::io::stdout().flush().unwrap();
    tokio::signal::ctrl_c().await.ok();
}
