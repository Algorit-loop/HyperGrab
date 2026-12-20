//! Performance benchmark harness (spec §11.2, Spec 1.3 targets K1–K5, ADR 0007):
//! - Controllable local `BenchServer` for reproducible measurement, with per-**connection**
//!   throttling, a shared 1 Gbit/s-class link, RTT and injected connection resets.
//! - HyperGrab runs with its **production defaults** (no tuning overrides) against Windows
//!   `curl.exe` (single connection) and `aria2c -x16 -s16` (best multi-connection baseline).
//! - >= 5 randomized iterations per case (slow single-connection baselines: `--slow-runs`),
//!   median & p95 wall-clock, goodput, requests, retransferred bytes, peak streams, ramp-up
//!   time, 3-job FIFO queue handover and 100% SHA-256 verification outside the timer.

use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use clap::Parser;
use rand::seq::SliceRandom;

use hg_application::{CreateJob, DpapiMemorySecrets, Engine, EngineConfig, Event};
use hg_core::JobState;
use hg_platform_windows::ManualNetworkMonitor;
use hg_tests::{fixture, sha256_hex, BenchServer, ShapingConfig};
use hg_transport_contract::AdapterRegistry;
use hg_transport_http::{HttpConfig, HttpTransport, TlsRoots};

const MIB: usize = 1024 * 1024;

#[derive(Parser)]
struct Args {
    /// Iterations per case (spec §11.2 D: minimum 5).
    #[arg(long, default_value_t = 5)]
    runs: usize,
    /// Iterations for single-connection baselines on throttled cases (deterministic, slow).
    #[arg(long, default_value_t = 2)]
    slow_runs: usize,
    /// Optional path to write Markdown report.
    #[arg(long)]
    report: Option<PathBuf>,
}

#[derive(Debug, Clone)]
struct Sample {
    wall_ms: f64,
    goodput_mib_s: f64,
    requests: u64,
    retransferred_bytes: u64,
    peak_streams: usize,
    hash_ok: bool,
    /// Seconds from start until goodput first reached 90% of the steady rate (K5).
    ramp_s: Option<f64>,
}

/// K5: first time the trailing 250 ms rate reaches 90% of the steady rate (bytes between
/// 25% and 75% of the file).
fn ramp_time(series: &[(f64, u64)], total: u64) -> Option<f64> {
    let at = |frac: f64| series.iter().find(|(_, b)| *b as f64 >= total as f64 * frac).copied();
    let (t25, b25) = at(0.25)?;
    let (t75, b75) = at(0.75)?;
    if t75 <= t25 {
        return None;
    }
    let steady = (b75 - b25) as f64 / (t75 - t25);
    let mut j = 0;
    for i in 0..series.len() {
        let (t, b) = series[i];
        while series[j].0 < t - 0.25 {
            j += 1;
        }
        let (tj, bj) = series[j];
        if t - tj >= 0.2 && (b - bj) as f64 / (t - tj) >= 0.9 * steady {
            return Some(tj);
        }
    }
    None
}

/// Linear-interpolated percentile (median of 2 samples = their mean).
fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let x = (sorted.len() - 1) as f64 * p;
    let (lo, hi) = (x.floor() as usize, x.ceil() as usize);
    let hi = hi.min(sorted.len() - 1);
    sorted[lo] + (sorted[hi] - sorted[lo]) * (x - lo as f64)
}

fn summarize(samples: &[Sample]) -> (f64, f64, f64, f64, u64, u64, usize, bool) {
    let mut walls: Vec<f64> = samples.iter().map(|s| s.wall_ms).collect();
    walls.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let mut gps: Vec<f64> = samples.iter().map(|s| s.goodput_mib_s).collect();
    gps.sort_by(|a, b| a.partial_cmp(b).unwrap());

    let med_wall = percentile(&walls, 0.50);
    let p95_wall = percentile(&walls, 0.95);
    let med_gp = percentile(&gps, 0.50);
    let p05_gp = percentile(&gps, 0.05);
    let n = samples.len().max(1) as u64;
    let avg_reqs = samples.iter().map(|s| s.requests).sum::<u64>() / n;
    let avg_retx_kib = (samples.iter().map(|s| s.retransferred_bytes).sum::<u64>() / n) / 1024;
    let max_streams = samples.iter().map(|s| s.peak_streams).max().unwrap_or(1);
    let all_ok = samples.iter().all(|s| s.hash_ok);
    (med_wall, p95_wall, med_gp, p05_gp, avg_reqs, avg_retx_kib, max_streams, all_ok)
}

async fn run_hypergrab_once(
    srv: &BenchServer,
    path: &str,
    expected_len: usize,
    expected_sha: &str,
    enable_h2: bool,
    enable_h3: bool,
) -> Sample {
    let root = tempfile::Builder::new().prefix("hg-bench-").tempdir().unwrap();
    let data = root.path().join("data");
    let dl = root.path().join("dl");
    std::fs::create_dir_all(&dl).unwrap();

    // Production defaults: what the user gets.
    let cfg = EngineConfig::new(data, dl);

    let mut hcfg = HttpConfig::default();
    if let Some(ca) = &srv.ca_cert {
        hcfg.tls_roots = TlsRoots::PlatformWithExtra(vec![ca.clone()]);
    }
    hcfg.enable_h2 = enable_h2;
    hcfg.enable_h3 = enable_h3;

    let mut reg = AdapterRegistry::new();
    reg.register(Arc::new(HttpTransport::new(hcfg).unwrap()));
    let net = Arc::new(ManualNetworkMonitor::new());
    let secrets = Arc::new(DpapiMemorySecrets::default());
    let engine = Engine::start(cfg, reg, net, secrets).await.unwrap();

    srv.reset_stats();
    let url = srv.url(path);
    let mut events = engine.subscribe();
    let t0 = Instant::now();
    let id = engine
        .create_job(CreateJob {
            url,
            // Normal user download (ADR 0006: no unrequested SHA-256 inside timed window,
            // matching curl.exe & aria2c.exe; harness verifies SHA-256 independently below).
            expected_sha256: None,
            ..Default::default()
        })
        .await
        .unwrap();

    // End time = the engine's own completion event (no polling bias); a 10 ms sampler
    // records server-side bytes for the ramp-up metric (K5).
    let mut series: Vec<(f64, u64)> = Vec::new();
    let mut sampler = tokio::time::interval(Duration::from_millis(10));
    let elapsed = loop {
        tokio::select! {
            _ = sampler.tick() => {
                series.push((t0.elapsed().as_secs_f64(), srv.stats().bytes_sent.load(Ordering::Relaxed)));
            }
            ev = events.recv() => match ev {
                Ok(e) => match e.event {
                    Event::JobCompleted { job_id, .. } if job_id == id => break t0.elapsed(),
                    Event::JobStateChanged { job_id, state, .. }
                        if job_id == id && matches!(state, JobState::Failed | JobState::ActionRequired) =>
                    {
                        break t0.elapsed()
                    }
                    _ => {}
                },
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                Err(_) => break t0.elapsed(),
            }
        }
    };
    let view = engine.snapshot().await.unwrap().jobs.into_iter().find(|j| j.id == id).unwrap();
    let requests = srv.stats().requests.load(Ordering::SeqCst);
    let sent = srv.stats().bytes_sent.load(Ordering::SeqCst);
    let peak_streams = srv.stats().peak_streams.load(Ordering::SeqCst);
    let _ = engine.shutdown().await;

    let hash_ok = view.state == JobState::Completed
        && view
            .final_path
            .as_deref()
            .and_then(|p| std::fs::read(p).ok())
            .map(|b| b.len() == expected_len && sha256_hex(&b) == expected_sha)
            .unwrap_or(false);
    let secs = elapsed.as_secs_f64().max(1e-6);
    let goodput_mib_s = (expected_len as f64 / MIB as f64) / secs;
    Sample {
        wall_ms: secs * 1000.0,
        goodput_mib_s,
        requests,
        retransferred_bytes: sent.saturating_sub(expected_len as u64),
        peak_streams,
        hash_ok,
        ramp_s: ramp_time(&series, expected_len as u64),
    }
}

fn run_curl_once(srv: &BenchServer, path: &str, expected_len: usize, expected_sha: &str) -> Option<Sample> {
    let root = tempfile::Builder::new().prefix("curl-bench-").tempdir().unwrap();
    let out_file = root.path().join("out.bin");
    srv.reset_stats();
    let url = srv.url(path);
    let t0 = Instant::now();
    let mut cmd = Command::new("curl.exe");
    cmd.args(["-sS", "--fail", "-o"]).arg(&out_file);
    if srv.tls {
        cmd.arg("-k");
    }
    cmd.arg(&url);
    let status = cmd.status().ok()?;
    if !status.success() {
        return None;
    }
    let elapsed = t0.elapsed();
    let bytes = std::fs::read(&out_file).ok()?;
    let hash_ok = bytes.len() == expected_len && sha256_hex(&bytes) == expected_sha;
    let secs = elapsed.as_secs_f64().max(1e-6);
    Some(Sample {
        wall_ms: secs * 1000.0,
        goodput_mib_s: (expected_len as f64 / MIB as f64) / secs,
        requests: srv.stats().requests.load(Ordering::SeqCst),
        retransferred_bytes: 0,
        peak_streams: 1,
        hash_ok,
        ramp_s: None,
    })
}

fn find_aria2() -> Option<String> {
    for bin in ["aria2c.exe", "aria2c"] {
        if Command::new(bin).arg("--version").output().map(|o| o.status.success()).unwrap_or(false) {
            return Some(bin.to_string());
        }
    }
    None
}

fn run_aria2_once(
    aria2_bin: &str,
    srv: &BenchServer,
    path: &str,
    expected_len: usize,
    expected_sha: &str,
) -> Option<Sample> {
    let root = tempfile::Builder::new().prefix("aria2-bench-").tempdir().unwrap();
    let out_file = root.path().join("out.bin");
    srv.reset_stats();
    let url = srv.url(path);
    let t0 = Instant::now();
    let mut cmd = Command::new(aria2_bin);
    cmd.args([
        "--quiet=true",
        "--allow-overwrite=true",
        "--max-connection-per-server=16",
        "--split=16",
        "--min-split-size=1M",
        "-d",
    ])
    .arg(root.path())
    .args(["-o", "out.bin"]);
    if srv.tls {
        cmd.arg("--check-certificate=false");
    }
    cmd.arg(&url);
    let status = cmd.status().ok()?;
    if !status.success() {
        return None;
    }
    let elapsed = t0.elapsed();
    let bytes = std::fs::read(&out_file).ok()?;
    let hash_ok = bytes.len() == expected_len && sha256_hex(&bytes) == expected_sha;
    let secs = elapsed.as_secs_f64().max(1e-6);
    let sent = srv.stats().bytes_sent.load(Ordering::SeqCst);
    Some(Sample {
        wall_ms: secs * 1000.0,
        goodput_mib_s: (expected_len as f64 / MIB as f64) / secs,
        requests: srv.stats().requests.load(Ordering::SeqCst),
        retransferred_bytes: sent.saturating_sub(expected_len as u64),
        peak_streams: srv.stats().peak_streams.load(Ordering::SeqCst),
        hash_ok,
        ramp_s: None,
    })
}

type Summary = (f64, f64, f64, f64, u64, u64, usize, bool);

struct Case {
    name: String,
    hg: Summary,
    hg_ramp: Option<f64>,
    curl: Option<Summary>,
    aria: Option<Summary>,
}

fn median_opt(mut v: Vec<f64>) -> Option<f64> {
    if v.is_empty() {
        return None;
    }
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    Some(percentile(&v, 0.5))
}

/// Run HyperGrab (`runs`), curl (`curl_runs`, 0 = skip) and aria2c (`runs`) in random order.
async fn run_case(
    name: &str,
    srv: &BenchServer,
    path: &str,
    body_len: usize,
    sha: &str,
    runs: usize,
    curl_runs: usize,
    aria2: Option<&str>,
) -> Case {
    let mut order: Vec<u8> = Vec::new();
    #[allow(clippy::needless_range_loop)]
    for i in 0..runs {
        order.push(0);
        if aria2.is_some() {
            order.push(2);
        }
        if i < curl_runs {
            order.push(1);
        }
    }
    order.shuffle(&mut rand::rng());
    let (mut hg_s, mut curl_s, mut aria_s) = (Vec::new(), Vec::new(), Vec::new());
    for &who in &order {
        let s = match who {
            0 => Some(run_hypergrab_once(srv, path, body_len, sha, srv.tls, srv.tls).await),
            1 => run_curl_once(srv, path, body_len, sha),
            _ => run_aria2_once(aria2.unwrap(), srv, path, body_len, sha),
        };
        let tool = ["HyperGrab", "curl", "aria2c"][who as usize];
        match s {
            Some(s) => {
                println!("  {name}: {tool} {:.1} ms, {:.2} MiB/s, streams {}", s.wall_ms, s.goodput_mib_s, s.peak_streams);
                match who {
                    0 => hg_s.push(s),
                    1 => curl_s.push(s),
                    _ => aria_s.push(s),
                }
            }
            None => println!("  {name}: {tool} FAILED"),
        }
    }
    Case {
        name: name.to_string(),
        hg_ramp: median_opt(hg_s.iter().filter_map(|s| s.ramp_s).collect()),
        hg: summarize(&hg_s),
        curl: (!curl_s.is_empty()).then(|| summarize(&curl_s)),
        aria: (!aria_s.is_empty()).then(|| summarize(&aria_s)),
    }
}

fn pass(ok: bool) -> &'static str {
    if ok {
        "PASS"
    } else {
        "CHƯA ĐẠT"
    }
}

#[tokio::main]
async fn main() {
    let args = Args::parse();
    let runs = args.runs.max(5);
    let slow = args.slow_runs.max(1);
    let aria2_bin = find_aria2();
    let aria2 = aria2_bin.as_deref();
    println!(
        "HyperGrab performance benchmark ({runs} randomized runs/case, aria2c={})...",
        aria2.unwrap_or("not installed")
    );
    // ~1 Gbit/s access link shared by every connection of a case.
    const LINK: u64 = 120 * MIB as u64;
    let mut cases: Vec<Case> = Vec::new();

    // K4: small file, single-stream fast path.
    {
        let body = fixture(MIB, 1001);
        let sha = sha256_hex(&body);
        let srv = BenchServer::start_http1(ShapingConfig::new(body)).await;
        cases.push(run_case("S1 · 1 MiB, HTTP/1.1, không giới hạn", &srv, "/1m.bin", MIB, &sha, runs, runs, None).await);
    }
    // K3: link already saturated by one connection.
    {
        let len = 128 * MIB;
        let body = fixture(len, 1002);
        let sha = sha256_hex(&body);
        let mut sc = ShapingConfig::new(body);
        sc.global_bps = Some(LINK);
        let srv = BenchServer::start_http1(sc).await;
        cases.push(run_case("S2 · 128 MiB, link 120 MiB/s, 1 kết nối đã bão hòa", &srv, "/sat.bin", len, &sha, runs, runs, aria2).await);
    }
    // K1 + K5: server throttles each connection.
    {
        let len = 128 * MIB;
        let body = fixture(len, 1003);
        let sha = sha256_hex(&body);
        let mut sc = ShapingConfig::new(body);
        sc.per_conn_bps = Some(2 * MIB as u64);
        sc.global_bps = Some(LINK);
        sc.rtt = Duration::from_millis(20);
        let srv = BenchServer::start_http1(sc).await;
        cases.push(run_case("S3 · 128 MiB, 2 MiB/s mỗi kết nối, link 120 MiB/s, RTT 20 ms", &srv, "/cap.bin", len, &sha, runs, slow, aria2).await);
    }
    // K2: far / lossy server model.
    {
        let len = 48 * MIB;
        let body = fixture(len, 1004);
        let sha = sha256_hex(&body);
        let mut sc = ShapingConfig::new(body);
        sc.per_conn_bps = Some(MIB as u64);
        sc.global_bps = Some(LINK);
        sc.rtt = Duration::from_millis(150);
        sc.drop_every_n = Some(16);
        let srv = BenchServer::start_http1(sc).await;
        cases.push(run_case("S4 · 48 MiB, server xa: RTT 150 ms, 1 MiB/s mỗi kết nối, reset 1/16 request", &srv, "/far.bin", len, &sha, runs, slow, aria2).await);
    }
    // P1: HTTPS protocols must each open separate connections.
    let mut proto_rows: Vec<(&str, Summary)> = Vec::new();
    {
        let len = 64 * MIB;
        let body = fixture(len, 1005);
        let sha = sha256_hex(&body);
        let mut sc = ShapingConfig::new(body);
        sc.per_conn_bps = Some(8 * MIB as u64);
        sc.global_bps = Some(LINK);
        let srv_h1 = BenchServer::start_https(sc.clone(), false, false).await;
        let srv_h2 = BenchServer::start_https(sc.clone(), true, false).await;
        let srv_h3 = BenchServer::start_https(sc, true, true).await;
        let (mut s1, mut s2, mut s3) = (Vec::new(), Vec::new(), Vec::new());
        let mut order: Vec<u8> = (0..runs).flat_map(|_| [1u8, 2, 3]).collect();
        order.shuffle(&mut rand::rng());
        for &p in &order {
            match p {
                1 => s1.push(run_hypergrab_once(&srv_h1, "/p.bin", len, &sha, false, false).await),
                2 => s2.push(run_hypergrab_once(&srv_h2, "/p.bin", len, &sha, true, false).await),
                _ => s3.push(run_hypergrab_once(&srv_h3, "/p.bin", len, &sha, true, true).await),
            }
        }
        proto_rows.push(("HTTP/1.1 (TLS)", summarize(&s1)));
        proto_rows.push(("HTTP/2 (TLS ALPN)", summarize(&s2)));
        proto_rows.push(("HTTP/3 (QUIC Alt-Svc)", summarize(&s3)));
        println!("  S5 protocols done");
    }
    // Resilience: every 4th request is reset mid-body.
    let lossy;
    {
        let len = 32 * MIB;
        let body = fixture(len, 1006);
        let sha = sha256_hex(&body);
        let mut sc = ShapingConfig::new(body);
        sc.per_conn_bps = Some(12 * MIB as u64);
        sc.global_bps = Some(LINK);
        sc.rtt = Duration::from_millis(15);
        sc.drop_every_n = Some(4);
        let srv = BenchServer::start_http1(sc).await;
        let mut s = Vec::new();
        for _ in 0..runs {
            s.push(run_hypergrab_once(&srv, "/loss.bin", len, &sha, false, false).await);
        }
        lossy = summarize(&s);
        println!("  S6 resets done");
    }
    // ------------------------------------------------------------------
    // S7: Queue (R12 = 1 active download). 3 x 24 MiB under a 24 MiB/s global limit:
    // jobs run one after another, each should use ~the whole limit and the next one should
    // start right after the previous one completes.
    // ------------------------------------------------------------------
    let mut queue_gaps_ms = Vec::new();
    let mut queue_util = Vec::new();
    let mut queue_overlap = false;
    for r in 0..runs {
        let len = 24 * MIB;
        let s1 = BenchServer::start_http1(ShapingConfig::new(fixture(len, 2000 + r as u64))).await;
        let s2 = BenchServer::start_http1(ShapingConfig::new(fixture(len, 2100 + r as u64))).await;
        let s3 = BenchServer::start_http1(ShapingConfig::new(fixture(len, 2200 + r as u64))).await;

        let root = tempfile::Builder::new().prefix("hg-queue-").tempdir().unwrap();
        let data = root.path().join("data");
        let dl = root.path().join("dl");
        std::fs::create_dir_all(&dl).unwrap();
        let mut cfg = EngineConfig::new(data, dl);
        cfg.speed_limit_bps = 24 * MIB as u64;

        let mut reg = AdapterRegistry::new();
        reg.register(Arc::new(HttpTransport::new(HttpConfig::default()).unwrap()));
        let engine = Engine::start(
            cfg,
            reg,
            Arc::new(ManualNetworkMonitor::new()),
            Arc::new(DpapiMemorySecrets::default()),
        )
        .await
        .unwrap();

        let mut jids = Vec::new();
        for srv in [&s1, &s2, &s3] {
            jids.push(engine.create_job(CreateJob { url: srv.url("/f.bin"), ..Default::default() }).await.unwrap());
        }
        let mut started = [None::<Instant>; 3];
        let mut finished = [None::<Instant>; 3];
        while finished.iter().any(|x| x.is_none()) {
            let snap = engine.snapshot().await.unwrap();
            let now = Instant::now();
            let mut active = 0;
            for (idx, jid) in jids.iter().enumerate() {
                if let Some(j) = snap.jobs.iter().find(|j| &j.id == jid) {
                    if j.state.holds_slot() {
                        active += 1;
                        started[idx].get_or_insert(now);
                    }
                    if j.state == JobState::Completed && finished[idx].is_none() {
                        started[idx].get_or_insert(now);
                        finished[idx] = Some(now);
                    }
                }
            }
            if active > 1 {
                queue_overlap = true;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let _ = engine.shutdown().await;
        for i in 1..3 {
            let gap = started[i].unwrap().saturating_duration_since(finished[i - 1].unwrap());
            queue_gaps_ms.push(gap.as_secs_f64() * 1000.0);
        }
        for i in 0..3 {
            let secs = finished[i].unwrap().duration_since(started[i].unwrap()).as_secs_f64();
            queue_util.push((len as f64 / MIB as f64 / secs) / 24.0);
        }
    }
    queue_gaps_ms.sort_by(|a, b| a.partial_cmp(b).unwrap());
    queue_util.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let med_gap = percentile(&queue_gaps_ms, 0.50);
    let p95_gap = percentile(&queue_gaps_ms, 0.95);
    let med_util = percentile(&queue_util, 0.50);

    // Format report
    let gp = |s: &Summary| s.2;
    let mut md = String::new();
    md.push_str("# Báo cáo Benchmark hiệu năng (Spec 1.3, ADR 0007)\n\n");
    md.push_str(&format!(
        "- **Lệnh:** `cargo run -p hg-tests --release --bin hg-bench -- --runs {runs} --slow-runs {slow}`; thứ tự ngẫu nhiên giữa các đối tượng đo; SHA-256 kiểm tra ngoài thời gian đo.\n"
    ));
    md.push_str("- **HyperGrab:** cấu hình mặc định của sản phẩm (không chỉnh tham số riêng cho benchmark).\n");
    md.push_str(&format!(
        "- **Baseline:** `curl.exe` (1 kết nối){}. Ở S3/S4 curl chỉ chạy `{slow}` lần vì bị giới hạn cố định và rất chậm (kết quả gần như không dao động).\n",
        if aria2.is_some() { " và `aria2c -x16 -s16 -k1M` (16 kết nối, mức tối đa của aria2)" } else { " (`aria2c` không có sẵn nên không đo)" }
    ));
    md.push_str("- **Mô hình:** server test cục bộ (`BenchServer`): giới hạn theo *kết nối* (TCP/QUIC), link chung 120 MiB/s (~1 Gbit/s), RTT giả lập trước header, reset kết nối giữa body. S4 mô hình hóa server xa/mất gói bằng giới hạn mỗi kết nối + RTT + reset, không phải mất gói TCP thật.\n\n");
    md.push_str("## Kết quả\n\n");
    md.push_str("| Kịch bản | Công cụ | Median (ms) | p95 (ms) | Goodput median (MiB/s) | Requests | Retx (KiB) | Peak streams | SHA-256 |\n");
    md.push_str("|---|---|---:|---:|---:|---:|---:|---:|---|\n");
    let row = |md: &mut String, case: &str, who: &str, s: &Summary| {
        let (med_w, p95_w, med_g, _p05, reqs, retx, peak, ok) = *s;
        md.push_str(&format!(
            "| {case} | {who} | {med_w:.1} | {p95_w:.1} | **{med_g:.2}** | {reqs} | {retx} | {peak} | {} |\n",
            if ok { "100% PASS" } else { "FAIL" }
        ));
    };
    for c in &cases {
        row(&mut md, &c.name, "HyperGrab", &c.hg);
        if let Some(s) = &c.curl {
            row(&mut md, &c.name, "curl.exe", s);
        }
        if let Some(s) = &c.aria {
            row(&mut md, &c.name, "aria2c -x16", s);
        }
    }
    for (who, s) in &proto_rows {
        row(&mut md, "S5 · 64 MiB HTTPS, 8 MiB/s mỗi kết nối, link 120 MiB/s", &format!("HyperGrab {who}"), s);
    }
    row(&mut md, "S6 · 32 MiB, reset 1/4 request, 12 MiB/s mỗi kết nối, RTT 15 ms", "HyperGrab", &lossy);

    let ratio = |a: f64, b: f64| if b > 0.0 { a / b } else { 0.0 };
    let s1 = &cases[0];
    let s2 = &cases[1];
    let s3 = &cases[2];
    let s4 = &cases[3];
    let k4 = s1.curl.map(|c| s1.hg.0 - c.0).unwrap_or(0.0);
    let k3 = s2.curl.map(|c| ratio(gp(&s2.hg), gp(&c))).unwrap_or(0.0);
    let k3_aria = s2.aria.map(|a| ratio(gp(&s2.hg), gp(&a)));
    let k1 = s3.curl.map(|c| ratio(gp(&s3.hg), gp(&c))).unwrap_or(0.0);
    let k1_aria = s3.aria.map(|a| ratio(gp(&s3.hg), gp(&a)));
    let k2 = s4.curl.map(|c| ratio(gp(&s4.hg), gp(&c))).unwrap_or(0.0);
    let k2_aria = s4.aria.map(|a| ratio(gp(&s4.hg), gp(&a)));
    let k5 = s3.hg_ramp;
    let h1 = gp(&proto_rows[0].1);
    let p1_ok = proto_rows[1..].iter().all(|(_, s)| gp(s) >= 0.8 * h1) && h1 >= 5.0 * 8.0;
    let vs = |r: Option<f64>| r.map(|r| format!(", bằng `{:.0}%` aria2c", r * 100.0)).unwrap_or_default();

    md.push_str("\n## Đối chiếu mục tiêu (Spec 1.3 §11.2)\n\n");
    md.push_str(&format!(
        "1. **K1 — server giới hạn mỗi kết nối (S3): `>= x10` curl.** Đạt **x{k1:.1}**{} — **{}**\n",
        vs(k1_aria), pass(k1 >= 10.0)
    ));
    md.push_str(&format!(
        "2. **K2 — server xa / mất gói (S4): `>= x5` curl.** Đạt **x{k2:.1}**{} — **{}**\n",
        vs(k2_aria), pass(k2 >= 5.0)
    ));
    md.push_str(&format!(
        "3. **K3 — link đã bão hòa (S2): `>= 98%` curl.** Đạt **{:.1}%**{} — **{}**\n",
        k3 * 100.0, vs(k3_aria), pass(k3 >= 0.98)
    ));
    md.push_str(&format!(
        "4. **K4 — file 1 MiB (S1): chậm hơn curl `<= 10 ms`.** Chênh **{k4:+.1} ms** — **{}**\n",
        pass(k4 <= 10.0)
    ));
    md.push_str(&format!(
        "5. **K5 — đạt 90% tốc độ ổn định trong `<= 1 s` (S3).** Median **{}** — **{}**\n",
        k5.map(|t| format!("{:.2} s", t)).unwrap_or_else(|| "không đo được".into()),
        pass(k5.map(|t| t <= 1.0).unwrap_or(false))
    ));
    md.push_str(&format!(
        "6. **Mỗi luồng một kết nối trên mọi giao thức (S5):** H1 {:.1}, H2 {:.1}, H3 {:.1} MiB/s (1 kết nối chỉ được 8 MiB/s) — **{}**\n",
        h1, gp(&proto_rows[1].1), gp(&proto_rows[2].1), pass(p1_ok)
    ));
    md.push_str(&format!(
        "7. **Hàng đợi 1 file (R12/R13, 3 x 24 MiB, giới hạn 24 MiB/s):** chạy chồng lấn = `{}`; khoảng nghỉ giữa 2 job median `{med_gap:.0} ms`, p95 `{p95_gap:.0} ms`; mỗi job dùng median `{:.0}%` giới hạn — **{}**\n",
        if queue_overlap { "CÓ" } else { "không" },
        med_util * 100.0,
        pass(!queue_overlap && p95_gap <= 500.0 && med_util >= 0.85)
    ));

    println!("\n{md}");
    if let Some(p) = args.report {
        if let Some(parent) = p.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        std::fs::write(&p, md).expect("write benchmark report");
        println!("Saved benchmark report to {}", p.display());
    }
}
