//! Phase 1 exit gate (real process): download a 128 MiB file with the CLI, hard-kill
//! the process mid-transfer, reopen, verify nothing auto-resumes, resume manually and
//! check the SHA-256 matches 100%.

use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use hg_tests::{fixture, sha256_hex, Route, TestServer};

const MIB: usize = 1024 * 1024;

fn cli(data: &Path, dl: &Path) -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_hypergrab-cli"));
    c.arg("--data-dir").arg(data).arg("--download-dir").arg(dl);
    // Frequent checkpoints so "> 40 MiB durable" is observed well before completion.
    c.arg("--checkpoint-ms").arg("200");
    c
}

fn field<'a>(line: &'a str, key: &str) -> Option<&'a str> {
    line.split_whitespace().find_map(|kv| kv.strip_prefix(&format!("{key}=")))
}

#[tokio::test(flavor = "multi_thread")]
async fn cli_128mib_kill_then_manual_resume_sha256_matches() {
    let body = fixture(128 * MIB, 2026);
    let expected = sha256_hex(&body);
    let srv = TestServer::start().await;
    // Per-connection rate: the engine opens many connections (Spec 1.3), keep the
    // aggregate low enough to kill mid-transfer.
    srv.add("/big.bin", Route::new(body).rate(4 * MIB as u64));
    let url = srv.url("/big.bin");
    let root = tempfile::Builder::new().prefix("hg-cli-").tempdir().unwrap();
    let data = root.path().join("data");
    let dl = root.path().join("dl");
    std::fs::create_dir_all(&dl).unwrap();

    // 1) Start the download and kill the process once > 40 MiB are durable.
    let (d, l) = (data.clone(), dl.clone());
    let (id, durable_at_kill) = tokio::task::spawn_blocking(move || {
        let mut child = cli(&d, &l).arg("add").arg(&url).stdout(Stdio::piped()).spawn().unwrap();
        let out = BufReader::new(child.stdout.take().unwrap());
        let mut id = String::new();
        let mut durable = 0u64;
        let t0 = Instant::now();
        for line in out.lines() {
            let line = line.unwrap();
            if let Some(v) = field(&line, "id") {
                id = v.to_string();
            }
            if line.starts_with("progress") {
                durable = field(&line, "durable").unwrap().parse().unwrap();
                if durable > 40 * MIB as u64 {
                    break;
                }
            }
            assert!(t0.elapsed() < Duration::from_secs(60), "download too slow");
        }
        child.kill().unwrap(); // TerminateProcess: no graceful shutdown at all
        child.wait().unwrap();
        (id, durable)
    })
    .await
    .unwrap();
    assert!(!id.is_empty());
    assert!(durable_at_kill > 40 * MIB as u64 && durable_at_kill < 128 * MIB as u64);
    let part = dl.join(format!("big.bin.{id}.part"));
    assert!(part.exists(), "partial kept after kill");
    assert!(!dl.join("big.bin").exists(), "nothing published");

    // 2) Reopen: the job is INTERRUPTED and does not resume by itself.
    let reqs_at_kill = srv.requests_for("/big.bin").len();
    assert!(reqs_at_kill >= 1);
    let out = cli(&data, &dl).arg("list").output().unwrap();
    let s = String::from_utf8_lossy(&out.stdout);
    assert!(s.contains("INTERRUPTED") && s.contains("CRASH_RECOVERED"), "list output: {s}");
    assert_eq!(srv.requests_for("/big.bin").len(), reqs_at_kill, "listing did not start any transfer (R06)");

    // 3) Manual resume to completion.
    srv.update("/big.bin", |r| r.rate = Some(64 * MIB as u64));
    let out = tokio::task::spawn_blocking({
        let (d, l, id) = (data.clone(), dl.clone(), id.clone());
        move || cli(&d, &l).arg("resume").arg(&id[..8]).output().unwrap()
    })
    .await
    .unwrap();
    let s = String::from_utf8_lossy(&out.stdout).to_string();
    assert!(out.status.success(), "resume failed: {s}\n{}", String::from_utf8_lossy(&out.stderr));
    assert!(s.lines().any(|l| l.starts_with("done ")), "done line missing: {s}");

    // Resume started from missing gap(s) (never re-requested byte 0).
    let reqs = srv.requests_for("/big.bin");
    assert!(reqs.len() > reqs_at_kill);
    for r in &reqs[reqs_at_kill..] {
        let range = r.header("Range").unwrap().trim_start_matches("bytes=");
        let start_str = range.split('-').next().unwrap();
        let off: u64 = start_str.parse().unwrap();
        assert!(off > 0 && off < 128 * MIB as u64, "resumed range started at {off} ({range})");
    }

    // 4) Independent SHA-256 of the published file.
    let final_path = dl.join("big.bin");
    let bytes = std::fs::read(&final_path).unwrap();
    assert_eq!(bytes.len(), 128 * MIB);
    assert_eq!(sha256_hex(&bytes), expected, "SHA-256 matches 100%");
    assert!(!part.exists());
}
