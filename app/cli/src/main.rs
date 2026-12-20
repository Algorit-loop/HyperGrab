//! `hypergrab-cli` — Phase 1 harness. Each invocation opens the engine (single
//! instance), runs one command, optionally waits for the job, then exits cleanly.
//! Ctrl+C performs the same graceful exit as the window's X button (R05/R07).

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use clap::{Parser, Subcommand};
use hg_application::{CancelMode, CreateJob, Engine, EngineConfig, JobView, Snapshot, WindowsSecrets};
use hg_core::JobState;
use hg_platform_windows::{paths, WindowsNetworkMonitor};
use hg_transport_contract::AdapterRegistry;
use hg_transport_http::{HttpConfig, HttpTransport};

#[derive(Parser)]
#[command(name = "hypergrab-cli", version, about = "HyperGrab download engine (Phase 1 CLI harness)")]
struct Cli {
    /// App data directory (default: %LOCALAPPDATA%\HyperGrab).
    #[arg(long, global = true)]
    data_dir: Option<PathBuf>,
    /// Default download directory (default: the Windows Downloads folder).
    #[arg(long, global = true)]
    download_dir: Option<PathBuf>,
    /// Checkpoint cadence override in milliseconds (tests/diagnostics; default 5000).
    #[arg(long, global = true, hide = true)]
    checkpoint_ms: Option<u64>,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Add a download (and wait for it unless --no-wait).
    Add {
        url: String,
        #[arg(long)]
        name: Option<String>,
        #[arg(long)]
        dir: Option<PathBuf>,
        /// Expected SHA-256 (hex) to verify against.
        #[arg(long)]
        sha256: Option<String>,
        #[arg(long)]
        no_wait: bool,
    },
    /// List jobs.
    List,
    /// Manually resume a job (and wait).
    Resume {
        id: String,
        #[arg(long)]
        no_wait: bool,
    },
    /// Resume every paused/interrupted/queued job (and wait for all).
    ResumeAll,
    Pause { id: String },
    /// Cancel: choose to keep or delete the partial data.
    Cancel {
        id: String,
        #[arg(long, conflicts_with = "delete", required_unless_present = "delete")]
        keep: bool,
        #[arg(long)]
        delete: bool,
    },
    /// Restart from zero (discards progress).
    Restart {
        id: String,
        /// Confirm discarding downloaded data.
        #[arg(long)]
        yes: bool,
    },
    UpdateUrl { id: String, url: String },
    /// Remove a finished/cancelled job from history (files are kept).
    Remove { id: String },
    /// Show one job in detail.
    Show { id: String },
}

fn fmt_bytes(b: u64) -> String {
    const U: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut v = b as f64;
    let mut i = 0;
    while v >= 1024.0 && i < U.len() - 1 {
        v /= 1024.0;
        i += 1;
    }
    if i == 0 {
        format!("{b} B")
    } else {
        format!("{v:.1} {}", U[i])
    }
}

fn short(id: &str) -> &str {
    &id[..8.min(id.len())]
}

fn line(j: &JobView) -> String {
    let total = j.total.map(fmt_bytes).unwrap_or_else(|| "?".into());
    let speed = j.speed_bps.map(|s| format!("{}/s", fmt_bytes(s as u64))).unwrap_or_else(|| "--".into());
    let eta = j.eta_secs.map(|e| format!("{e}s")).unwrap_or_else(|| "--".into());
    format!(
        "{}  {:<20} {:<22} {} / {}  {}  ETA {}  {}",
        short(&j.id),
        j.state.as_str(),
        j.reason.as_str(),
        fmt_bytes(j.durable),
        total,
        speed,
        eta,
        j.file_name
    )
}

fn resolve_id(s: &Snapshot, prefix: &str) -> Result<String, String> {
    let m: Vec<&JobView> = s.jobs.iter().filter(|j| j.id.starts_with(prefix)).collect();
    match m.len() {
        1 => Ok(m[0].id.clone()),
        0 => Err(format!("no job matches `{prefix}`")),
        _ => Err(format!("`{prefix}` is ambiguous")),
    }
}

/// Wait while the job is active; returns its final view.
async fn wait_job(engine: &Engine, id: &str) -> Option<JobView> {
    let mut last_print = std::time::Instant::now() - Duration::from_secs(1);
    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                eprintln!("\ninterrupted: saving progress and exiting...");
                return None;
            }
            _ = tokio::time::sleep(Duration::from_millis(200)) => {}
        }
        let s = engine.snapshot().await.ok()?;
        let j = s.jobs.into_iter().find(|j| j.id == id)?;
        if last_print.elapsed() >= Duration::from_millis(500) {
            // Machine-readable progress line (used by the kill/resume harness test).
            println!("progress id={} state={} durable={} received={} total={}", j.id, j.state.as_str(), j.durable, j.received, j.total.map(|t| t.to_string()).unwrap_or_else(|| "-".into()));
            last_print = std::time::Instant::now();
        }
        let active = j.state.holds_slot()
            || matches!(j.state, JobState::Queued | JobState::WaitingForNetwork) && !j.dispatch_hold;
        if !active {
            return Some(j);
        }
    }
}

fn report(j: &JobView) {
    println!("{}", line(j));
    match j.state {
        JobState::Completed => {
            let label = match j.verification {
                Some(hg_application::VerifyLabel::VerifiedChecksum) => "Verified checksum",
                _ => "Transfer complete (no external checksum)",
            };
            println!("done id={} path={} sha256={} label=\"{}\"", j.id, j.final_path.as_ref().map(|p| p.display().to_string()).unwrap_or_default(), j.sha256.clone().unwrap_or_default(), label);
        }
        _ => {
            if let Some(e) = &j.last_error {
                println!("  last error: {e}");
            }
            println!("stopped id={} state={} reason={}", j.id, j.state.as_str(), j.reason.as_str());
        }
    }
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_env("HG_LOG").unwrap_or_else(|_| "warn".into()))
        .with_writer(std::io::stderr)
        .init();
    let cli = Cli::parse();
    let code = match run(cli).await {
        Ok(c) => c,
        Err(e) => {
            eprintln!("error: {e}");
            2
        }
    };
    std::process::exit(code);
}

async fn run(cli: Cli) -> Result<i32, String> {
    let data_dir = cli.data_dir.unwrap_or_else(paths::default_data_dir);
    let dl = cli.download_dir.or_else(paths::downloads_dir).ok_or("cannot determine the Downloads folder")?;
    let mut cfg = EngineConfig::new(data_dir, dl);
    if let Some(ms) = cli.checkpoint_ms {
        cfg.checkpoint_interval = Duration::from_millis(ms.max(50));
    }
    let mut reg = AdapterRegistry::new();
    reg.register(Arc::new(HttpTransport::new(HttpConfig::default()).map_err(|e| e.to_string())?));
    let net = Arc::new(WindowsNetworkMonitor::start(Duration::from_secs(1), Duration::from_secs(3)));
    let engine = Engine::start(cfg, reg, net, Arc::new(WindowsSecrets)).await.map_err(|e| e.to_string())?;
    let r = dispatch(&engine, cli.cmd).await;
    let rep = engine.shutdown().await.map_err(|e| e.to_string())?;
    if !rep.clean {
        eprintln!("warning: some progress could not be flushed before exit: {:?}", rep.unflushed_jobs);
    }
    r
}

async fn dispatch(engine: &Engine, cmd: Cmd) -> Result<i32, String> {
    let snap = engine.snapshot().await.map_err(|e| e.to_string())?;
    let e = |x: hg_application::CommandError| x.to_string();
    let finish = |j: Option<JobView>| match j {
        Some(j) => {
            report(&j);
            Ok(if j.state == JobState::Completed { 0 } else { 1 })
        }
        None => Ok(130),
    };
    match cmd {
        Cmd::Add { url, name, dir, sha256, no_wait } => {
            let id = engine
                .create_job(CreateJob { url, target_dir: dir, preferred_name: name, auth: None, expected_sha256: sha256 })
                .await
                .map_err(e)?;
            println!("created id={id}");
            if no_wait {
                return Ok(0);
            }
            finish(wait_job(engine, &id).await)
        }
        Cmd::List => {
            if snap.jobs.is_empty() {
                println!("(no jobs)");
            }
            for j in &snap.jobs {
                println!("{}", line(j));
            }
            Ok(0)
        }
        Cmd::Show { id } => {
            let id = resolve_id(&snap, &id)?;
            let j = snap.jobs.iter().find(|j| j.id == id).unwrap();
            println!("{j:#?}");
            Ok(0)
        }
        Cmd::Resume { id, no_wait } => {
            let id = resolve_id(&snap, &id)?;
            engine.resume(&id).await.map_err(e)?;
            if no_wait {
                return Ok(0);
            }
            finish(wait_job(engine, &id).await)
        }
        Cmd::ResumeAll => {
            engine.resume_all().await.map_err(e)?;
            let mut code = 0;
            for j in snap.jobs.iter().filter(|j| !j.state.is_terminal()) {
                if let Some(v) = wait_job(engine, &j.id).await {
                    report(&v);
                    if v.state != JobState::Completed {
                        code = 1;
                    }
                } else {
                    return Ok(130);
                }
            }
            Ok(code)
        }
        Cmd::Pause { id } => {
            engine.pause(&resolve_id(&snap, &id)?).await.map_err(e)?;
            Ok(0)
        }
        Cmd::Cancel { id, keep: _, delete } => {
            let mode = if delete { CancelMode::Delete } else { CancelMode::Keep };
            engine.cancel(&resolve_id(&snap, &id)?, mode).await.map_err(e)?;
            Ok(0)
        }
        Cmd::Restart { id, yes } => {
            let id = resolve_id(&snap, &id)?;
            engine.restart(&id, yes).await.map_err(e)?;
            finish(wait_job(engine, &id).await)
        }
        Cmd::UpdateUrl { id, url } => {
            engine.update_url(&resolve_id(&snap, &id)?, &url).await.map_err(e)?;
            Ok(0)
        }
        Cmd::Remove { id } => {
            engine.remove_history(&resolve_id(&snap, &id)?).await.map_err(e)?;
            Ok(0)
        }
    }
}
