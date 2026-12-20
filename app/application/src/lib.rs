//! Application layer (spec §8 `application/`): serialized command bus, query
//! (snapshot), and event stream with sequence numbers.
//!
//! The [`Engine`] owns one supervisor task that processes every command and every
//! transfer report sequentially, so commands are naturally serialized per job and
//! no mutex is held across network awaits.

mod db;
pub mod limiter;
mod partial;
pub mod secrets;
mod supervisor;
mod transfer;
pub mod types;
mod writer;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{broadcast, mpsc, oneshot};

use hg_core::adaptive::ControllerConfig;
use hg_core::recovery::RetryPolicy;
use hg_core::scheduler::ChunkConfig;
use hg_platform_windows::NetworkMonitor;
use hg_transport_contract::AdapterRegistry;

pub use limiter::GlobalController;
pub use secrets::{DpapiMemorySecrets, Secrets, WindowsSecrets};
pub use types::*;
pub use writer::WriteFault;

/// Engine tunables. Defaults follow spec §7 (D values); `network_wait` is R02 (C).
#[derive(Debug, Clone)]
pub struct EngineConfig {
    pub data_dir: PathBuf,
    pub default_download_dir: PathBuf,
    /// R02: wait at most 20 s for the network before INTERRUPTED.
    pub network_wait: Duration,
    /// Exit grace for flushing on shutdown (D: 10 s).
    pub exit_grace: Duration,
    /// Checkpoint cadence (D: 5 s, Spec 1.3; also on pause/exit/interrupt).
    pub checkpoint_interval: Duration,
    /// Also checkpoint (in the background) after this many newly written bytes (D: 16 MiB).
    /// No fsync (ADR 0008); keeps resume loss small on crash/kill without stalling the write path.
    pub checkpoint_bytes: u64,
    /// Upper bound of one durable extent (digest granularity).
    pub max_extent_len: u64,
    /// No-progress stall timeout (D: 30 s).
    pub stall_timeout: Duration,
    pub retry: RetryPolicy,
    /// Progress event cadence (UI: 2–4 per second).
    pub progress_interval: Duration,
    /// Writer queue depth in chunks (bounded memory / disk backpressure).
    pub writer_queue: usize,
    /// Global transfer buffer budget in bytes across the whole app (D: 128 MiB).
    pub memory_budget_bytes: usize,
    /// Global concurrent request ceiling across the whole app (D: 64).
    pub global_max_requests: usize,
    /// Per-origin concurrent request ceiling across the whole app (D: 32, Spec 1.3).
    pub per_origin_max_requests: usize,
    /// Per-job concurrent request ceiling (D: 32).
    pub per_job_max_requests: usize,
    /// Minimum size (bytes) where initial parallel start (`initial_streams`, D: 8) engages.
    pub parallel_min_size: u64,
    /// Dynamic chunk sizing parameters (D: 4 MiB / 512 KiB / 64 MiB / 3 s).
    pub chunk: ChunkConfig,
    /// Adaptive concurrency controller parameters.
    pub controller: ControllerConfig,
    /// `Retry-After` waits longer than this yield the active queue slot (D: 30 s, §4.3).
    pub long_retry_threshold: Duration,
    /// Initial global speed cap in bytes/s (0 = unlimited, overridden by DB preferences).
    pub speed_limit_bps: u64,
    /// Test hook: simulated storage failure.
    pub write_fault: Option<WriteFault>,
    /// Test hook: pretend the volume has this many free bytes.
    pub free_space_override: Option<u64>,
}

impl EngineConfig {
    pub fn new(data_dir: PathBuf, default_download_dir: PathBuf) -> Self {
        Self {
            data_dir,
            default_download_dir,
            network_wait: Duration::from_secs(20),
            exit_grace: Duration::from_secs(10),
            checkpoint_interval: Duration::from_secs(5),
            checkpoint_bytes: 16 * 1024 * 1024,
            max_extent_len: 64 * 1024 * 1024,
            stall_timeout: Duration::from_secs(30),
            retry: RetryPolicy::default(),
            progress_interval: Duration::from_millis(250),
            writer_queue: 64,
            memory_budget_bytes: 128 * 1024 * 1024,
            global_max_requests: 64,
            per_origin_max_requests: 32,
            per_job_max_requests: 32,
            parallel_min_size: 8 * 1024 * 1024,
            chunk: ChunkConfig::default(),
            controller: ControllerConfig::default(),
            long_retry_threshold: Duration::from_secs(30),
            speed_limit_bps: 0,
            write_fault: None,
            free_space_override: None,
        }
    }

    pub(crate) fn free_space(&self, dir: &Path) -> Option<u64> {
        if let Some(v) = self.free_space_override {
            return Some(v);
        }
        hg_storage::win::disk_free_bytes(dir).ok()
    }

    pub fn db_path(&self) -> PathBuf {
        self.data_dir.join("hypergrab.db")
    }
}

#[derive(Debug, thiserror::Error)]
pub enum EngineError {
    #[error(transparent)]
    AlreadyRunning(#[from] hg_platform_windows::AlreadyRunning),
    #[error("database: {0}")]
    Db(#[from] hg_persistence::DbError),
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
}

pub(crate) type Reply = oneshot::Sender<Result<CommandOutput, CommandError>>;

pub(crate) enum Msg {
    Command(Command, Reply),
    /// Test hook: stop abruptly without persisting anything (crash simulation).
    Crash(oneshot::Sender<()>),
}

/// Handle to a running engine. Cheap to clone.
#[derive(Clone)]
pub struct Engine {
    tx: mpsc::Sender<Msg>,
    events: broadcast::Sender<EventEnvelope>,
    done: Arc<tokio::sync::Notify>,
    finished: Arc<std::sync::atomic::AtomicBool>,
}

impl Engine {
    /// Start the engine: single-instance lock, DB open/migrate, startup reconciliation.
    /// No job is resumed automatically (R06).
    pub async fn start(
        cfg: EngineConfig,
        registry: AdapterRegistry,
        network: Arc<dyn NetworkMonitor>,
        secrets: Arc<dyn Secrets>,
    ) -> Result<Engine, EngineError> {
        std::fs::create_dir_all(&cfg.data_dir)?;
        let key = instance_key(&cfg.data_dir);
        let instance = hg_platform_windows::SingleInstance::acquire(&key)?;
        let db_path = cfg.db_path();
        let db = tokio::task::spawn_blocking(move || db::DbHandle::open(db_path)).await.expect("db open task")?;
        let (tx, rx) = mpsc::channel(256);
        let (events, _) = broadcast::channel(4096);
        let done = Arc::new(tokio::sync::Notify::new());
        let finished = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut sup = supervisor::Supervisor::new(Arc::new(cfg), db, registry, secrets, events.clone(), network.subscribe());
        sup.load().await?;
        let d = done.clone();
        let f = finished.clone();
        tokio::spawn(async move {
            sup.run(rx).await;
            drop(instance);
            f.store(true, std::sync::atomic::Ordering::SeqCst);
            d.notify_waiters();
        });
        Ok(Engine { tx, events, done, finished })
    }

    pub fn subscribe(&self) -> broadcast::Receiver<EventEnvelope> {
        self.events.subscribe()
    }

    pub async fn execute(&self, cmd: Command) -> Result<CommandOutput, CommandError> {
        let (tx, rx) = oneshot::channel();
        self.tx.send(Msg::Command(cmd, tx)).await.map_err(|_| CommandError::ShuttingDown)?;
        rx.await.map_err(|_| CommandError::ShuttingDown)?
    }

    async fn done(&self, cmd: Command) -> Result<(), CommandError> {
        self.execute(cmd).await.map(|_| ())
    }

    pub async fn create_job(&self, req: CreateJob) -> Result<JobId, CommandError> {
        match self.execute(Command::CreateJob(req)).await? {
            CommandOutput::Created(id) => Ok(id),
            _ => Err(CommandError::Internal("unexpected output".into())),
        }
    }
    pub async fn start_job(&self, id: &str) -> Result<(), CommandError> {
        self.done(Command::Start(id.into())).await
    }
    pub async fn pause(&self, id: &str) -> Result<(), CommandError> {
        self.done(Command::Pause(id.into())).await
    }
    pub async fn resume(&self, id: &str) -> Result<(), CommandError> {
        self.done(Command::Resume(id.into())).await
    }
    pub async fn cancel(&self, id: &str, mode: CancelMode) -> Result<(), CommandError> {
        self.done(Command::Cancel(id.into(), mode)).await
    }
    pub async fn restart(&self, id: &str, confirmed: bool) -> Result<(), CommandError> {
        self.done(Command::Restart { job: id.into(), confirmed }).await
    }
    pub async fn update_url(&self, id: &str, url: &str) -> Result<(), CommandError> {
        self.done(Command::UpdateUrl { job: id.into(), url: url.into() }).await
    }
    pub async fn update_auth(&self, id: &str, auth: AuthInput) -> Result<(), CommandError> {
        self.done(Command::UpdateAuth { job: id.into(), auth }).await
    }
    pub async fn reorder_queue(&self, order: Vec<JobId>) -> Result<(), CommandError> {
        self.done(Command::ReorderQueue(order)).await
    }
    pub async fn pause_all(&self) -> Result<(), CommandError> {
        self.done(Command::PauseAll).await
    }
    pub async fn resume_all(&self) -> Result<(), CommandError> {
        self.done(Command::ResumeAll).await
    }
    pub async fn remove_history(&self, id: &str) -> Result<(), CommandError> {
        self.done(Command::RemoveHistory(id.into())).await
    }
    pub async fn set_preferences(&self, p: PreferencesPatch) -> Result<(), CommandError> {
        self.done(Command::SetPreferences(p)).await
    }
    pub async fn snapshot(&self) -> Result<Snapshot, CommandError> {
        match self.execute(Command::GetSnapshot).await? {
            CommandOutput::Snapshot(s) => Ok(s),
            _ => Err(CommandError::Internal("unexpected output".into())),
        }
    }

    /// Graceful exit (R05/R07): stop transfers, flush checkpoints within the grace
    /// period, close the DB. The engine is unusable afterwards.
    pub async fn shutdown(&self) -> Result<ShutdownReport, CommandError> {
        let r = match self.execute(Command::Shutdown).await? {
            CommandOutput::Shutdown(r) => r,
            _ => return Err(CommandError::Internal("unexpected output".into())),
        };
        self.closed().await;
        Ok(r)
    }

    /// Simulate a crash/kill: nothing is persisted beyond what is already durable.
    pub async fn crash_for_test(&self) {
        let (tx, rx) = oneshot::channel();
        if self.tx.send(Msg::Crash(tx)).await.is_ok() {
            let _ = rx.await;
        }
        self.closed().await;
    }

    /// Wait until the supervisor has exited (and released the single-instance lock).
    pub async fn closed(&self) {
        loop {
            let n = self.done.notified();
            if self.finished.load(std::sync::atomic::Ordering::SeqCst) {
                return;
            }
            n.await;
        }
    }
}

fn instance_key(dir: &Path) -> String {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    dir.to_string_lossy().to_lowercase().hash(&mut h);
    format!("{:016x}", h.finish())
}
