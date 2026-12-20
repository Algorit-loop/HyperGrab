//! Public command / query / event types (spec §8.2).

use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use hg_core::{JobState, ReasonCode};

pub type JobId = String;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CancelMode {
    Keep,
    Delete,
}

/// Optional credentials supplied with a job. Stored in the OS credential store,
/// never in the database or logs.
#[derive(Clone, Default, Serialize, Deserialize)]
pub struct AuthInput {
    pub authorization: Option<String>,
    pub cookie: Option<String>,
}

impl std::fmt::Debug for AuthInput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AuthInput(<redacted>)")
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CreateJob {
    pub url: String,
    pub target_dir: Option<PathBuf>,
    pub preferred_name: Option<String>,
    pub auth: Option<AuthInput>,
    /// Trusted SHA-256 (hex) to verify against, if the user has one.
    pub expected_sha256: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PreferencesPatch {
    pub default_dir: Option<PathBuf>,
    /// Bytes per second; `Some(0)` clears the limit.
    pub speed_limit: Option<u64>,
    pub notifications: Option<bool>,
}

#[derive(Debug, Clone)]
pub enum Command {
    CreateJob(CreateJob),
    Start(JobId),
    Pause(JobId),
    Resume(JobId),
    Cancel(JobId, CancelMode),
    Restart { job: JobId, confirmed: bool },
    UpdateUrl { job: JobId, url: String },
    UpdateAuth { job: JobId, auth: AuthInput },
    ReorderQueue(Vec<JobId>),
    PauseAll,
    ResumeAll,
    RemoveHistory(JobId),
    SetPreferences(PreferencesPatch),
    GetSnapshot,
    Shutdown,
}

#[derive(Debug, Clone)]
pub enum CommandOutput {
    Created(JobId),
    Done,
    Snapshot(Snapshot),
    Shutdown(ShutdownReport),
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CommandError {
    #[error("job not found")]
    NotFound,
    #[error("`{command}` is not allowed while the job is {state}")]
    InvalidState { state: JobState, command: &'static str },
    #[error("{0}")]
    UnsupportedProtocol(String),
    #[error("invalid URL: {0}")]
    InvalidUrl(String),
    #[error("no network connection; try again when online")]
    NetworkOffline,
    #[error("confirmation required: {0}")]
    ConfirmationRequired(&'static str),
    #[error("storage error: {0}")]
    Storage(String),
    #[error("job is busy: {0}")]
    Busy(&'static str),
    #[error("invalid argument: {0}")]
    InvalidArgument(String),
    #[error("engine is shutting down")]
    ShuttingDown,
    #[error("internal error: {0}")]
    Internal(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VerifyLabel {
    /// Matched a trusted external checksum.
    VerifiedChecksum,
    /// Coverage and length verified; no external checksum available.
    TransferCompleteNoChecksum,
}

impl VerifyLabel {
    pub fn as_str(self) -> &'static str {
        match self {
            VerifyLabel::VerifiedChecksum => "verified_checksum",
            VerifyLabel::TransferCompleteNoChecksum => "transfer_complete_no_external_checksum",
        }
    }
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "verified_checksum" => Some(Self::VerifiedChecksum),
            "transfer_complete_no_external_checksum" => Some(Self::TransferCompleteNoChecksum),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Event {
    JobStateChanged { job_id: JobId, state: JobState, reason: ReasonCode, generation: u64 },
    /// Three separate counters: received from the network, written to the OS,
    /// durable (flushed + committed in the DB).
    ProgressUpdated {
        job_id: JobId,
        received: u64,
        written: u64,
        durable: u64,
        total: Option<u64>,
        speed_bps: Option<f64>,
        eta_secs: Option<u64>,
        active_streams: u32,
        protocol: Option<String>,
    },
    NetworkStateChanged { online: bool },
    RetryScheduled { job_id: JobId, attempt: u32, delay_ms: u64, reason: ReasonCode },
    UserActionRequired { job_id: JobId, reason: ReasonCode, message: String },
    StorageError { job_id: JobId, reason: ReasonCode, message: String },
    JobCompleted { job_id: JobId, path: PathBuf, verification: VerifyLabel, sha256: Option<String> },
    JobRemoved { job_id: JobId },
}

#[derive(Debug, Clone, Serialize)]
pub struct EventEnvelope {
    pub seq: u64,
    pub event: Event,
}

#[derive(Debug, Clone, Serialize)]
pub struct JobView {
    pub id: JobId,
    pub display_url: String,
    pub file_name: String,
    pub target_dir: PathBuf,
    pub state: JobState,
    pub reason: ReasonCode,
    pub generation: u64,
    pub queue_order: i64,
    pub dispatch_hold: bool,
    pub total: Option<u64>,
    pub durable: u64,
    pub written: u64,
    pub received: u64,
    pub speed_bps: Option<f64>,
    pub eta_secs: Option<u64>,
    pub active_streams: u32,
    pub staging_path: Option<PathBuf>,
    pub final_path: Option<PathBuf>,
    /// For completed jobs: whether the file still exists at `final_path` (R16).
    pub final_exists: Option<bool>,
    pub verification: Option<VerifyLabel>,
    pub sha256: Option<String>,
    /// Remaining time of the 20 s network wait, if waiting.
    pub network_wait_remaining_ms: Option<u64>,
    /// Remaining wait time of a long Retry-After (> 30 s) parked in queue, if any.
    pub retry_wait_remaining_ms: Option<u64>,
    pub last_error: Option<String>,
    pub retry_count: u32,
    pub protocol: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct Snapshot {
    pub seq: u64,
    pub network_online: bool,
    pub max_active: usize,
    pub default_dir: PathBuf,
    pub speed_limit_bps: u64,
    pub notifications: bool,
    pub memory_budget_bytes: usize,
    pub jobs: Vec<JobView>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ShutdownReport {
    /// All transfers stopped and checkpointed within the grace period.
    pub clean: bool,
    /// Jobs whose transfer did not stop in time (unflushed progress may be lost).
    pub unflushed_jobs: Vec<JobId>,
}
