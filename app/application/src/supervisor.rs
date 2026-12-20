//! Job supervisor: the single serialized owner of job state.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use tokio::sync::{broadcast, mpsc, watch};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use url::Url;

use hg_core::queue::{select_dispatch, QueueEntry, MAX_ACTIVE};
use hg_core::{JobState, Lease, ReasonCode};
use hg_persistence::{CheckpointCommit, JobRow, ResourceRow};
use hg_platform_windows::NetworkStatus;
use hg_storage::{choose_available_name, filename_from_content_disposition, filename_from_url_path, sanitize_filename};
use hg_transport_contract::redact::redact_url;
use hg_transport_contract::{AdapterRegistry, AuthMaterial, ResourceIdentity, SecretString};

use crate::db::DbHandle;
use crate::limiter::GlobalController;
use crate::partial::{self, staging_for};
use crate::secrets::Secrets;
use crate::transfer::{self, FinalizePlan, Outcome, ResolvedAck, TransferCtx, TransferMsg};
use crate::types::*;
use crate::{EngineConfig, EngineError, Msg, Reply};

const PREF_DEFAULT_DIR: &str = "default_dir";
const PREF_SPEED_LIMIT: &str = "speed_limit";
const PREF_NOTIFICATIONS: &str = "notifications";
const PREF_CLEAN_SHUTDOWN: &str = "clean_shutdown";
/// Room needed for `.<uuid>.part` after the final name.
const PART_EXTRA: usize = 1 + 36 + 5;

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StopTarget {
    NetworkLost { deadline: Instant },
    Shutdown,
    Pause,
    PauseThenResume,
    Restart,
    Cancel(CancelMode),
}

impl StopTarget {
    fn rank(&self) -> u8 {
        match self {
            StopTarget::NetworkLost { .. } => 1,
            StopTarget::Shutdown => 2,
            StopTarget::Pause => 3,
            StopTarget::PauseThenResume => 3,
            StopTarget::Restart => 4,
            StopTarget::Cancel(CancelMode::Keep) => 5,
            StopTarget::Cancel(CancelMode::Delete) => 6,
        }
    }
}

struct PendingStop {
    target: StopTarget,
    waiters: Vec<Reply>,
}

struct TransferHandle {
    lease: Lease,
    cancel: CancellationToken,
    join: JoinHandle<()>,
}

struct JobRt {
    row: JobRow,
    res: ResourceRow,
    state: JobState,
    reason: ReasonCode,
    transfer: Option<TransferHandle>,
    pending: Option<PendingStop>,
    wait_deadline: Option<Instant>,
    retry_deadline: Option<Instant>,
    received: u64,
    written: u64,
    speed: Option<f64>,
    eta: Option<u64>,
    active_streams: u32,
    final_exists: Option<bool>,
    protocol: Option<String>,
}

struct ShutdownState {
    reply: Option<Reply>,
    deadline: Instant,
}

pub(crate) struct Supervisor {
    cfg: Arc<EngineConfig>,
    global: Arc<GlobalController>,
    db: DbHandle,
    registry: AdapterRegistry,
    secrets: Arc<dyn Secrets>,
    events: broadcast::Sender<EventEnvelope>,
    seq: u64,
    jobs: HashMap<String, JobRt>,
    net_rx: watch::Receiver<NetworkStatus>,
    online: bool,
    tx_transfer: mpsc::UnboundedSender<TransferMsg>,
    rx_transfer: Option<mpsc::UnboundedReceiver<TransferMsg>>,
    next_lease: u64,
    default_dir: PathBuf,
    notifications: bool,
    shutdown: Option<ShutdownState>,
    exit: bool,
}

fn parse_state(s: &str) -> JobState {
    s.parse().unwrap_or(JobState::Interrupted)
}
fn parse_reason(s: &str) -> ReasonCode {
    s.parse().unwrap_or(ReasonCode::None)
}

impl Supervisor {
    pub fn new(
        cfg: Arc<EngineConfig>,
        db: DbHandle,
        registry: AdapterRegistry,
        secrets: Arc<dyn Secrets>,
        events: broadcast::Sender<EventEnvelope>,
        net_rx: watch::Receiver<NetworkStatus>,
    ) -> Self {
        let (tx, rx) = mpsc::unbounded_channel();
        let online = *net_rx.borrow() == NetworkStatus::Online;
        let global = GlobalController::new(
            cfg.memory_budget_bytes,
            cfg.global_max_requests,
            cfg.per_origin_max_requests,
            cfg.speed_limit_bps,
        );
        Self {
            default_dir: cfg.default_download_dir.clone(),
            cfg,
            global,
            db,
            registry,
            secrets,
            events,
            seq: 0,
            jobs: HashMap::new(),
            net_rx,
            online,
            tx_transfer: tx,
            rx_transfer: Some(rx),
            next_lease: 0,
            notifications: true,
            shutdown: None,
            exit: false,
        }
    }

    // ------------------------------------------------------------------ startup

    /// Load jobs and reconcile files/DB after a restart or crash (spec §4.4, §6.3, R06).
    pub async fn load(&mut self) -> Result<(), EngineError> {
        let (rows, prefs) = self
            .db
            .call(|s| {
                let rows = s.load_jobs()?;
                let prefs = (
                    s.get_pref(PREF_DEFAULT_DIR)?,
                    s.get_pref(PREF_CLEAN_SHUTDOWN)?,
                    s.get_pref(PREF_SPEED_LIMIT)?,
                    s.get_pref(PREF_NOTIFICATIONS)?,
                );
                s.set_pref(PREF_CLEAN_SHUTDOWN, "0")?;
                Ok((rows, prefs))
            })
            .await?;
        if let Some(d) = prefs.0 {
            self.default_dir = PathBuf::from(d);
        }
        let clean = prefs.1.as_deref() == Some("1");
        if let Some(sp) = prefs.2.and_then(|v| v.parse::<u64>().ok()) {
            self.global.set_speed_limit(sp);
        }
        if let Some(n) = prefs.3 {
            self.notifications = n != "0";
        }

        for (row, res) in rows {
            let state = parse_state(&row.state);
            let reason = parse_reason(&row.reason);
            let mut rt = JobRt {
                row,
                res,
                state,
                reason,
                transfer: None,
                pending: None,
                wait_deadline: None,
                retry_deadline: None,
                received: 0,
                written: 0,
                speed: None,
                eta: None,
                active_streams: 0,
                final_exists: None,
                protocol: None,
            };
            rt.received = rt.row.durable_bytes;
            let (new_state, new_reason, changed) = reconcile(&mut rt, clean).await;
            if changed {
                rt.state = new_state;
                rt.reason = new_reason;
                rt.row.state = new_state.as_str().into();
                rt.row.reason = new_reason.as_str().into();
                rt.row.updated_at = now_ms();
                let row = rt.row.clone();
                self.db
                    .call(move |s| {
                        s.update_job(&row)?;
                        s.append_history(Some(&row.id), now_ms(), "reconciled", Some(&row.reason), Some(&row.state))
                    })
                    .await?;
            }
            self.jobs.insert(rt.row.id.clone(), rt);
        }
        Ok(())
    }

    // ---------------------------------------------------------------- main loop

    pub async fn run(mut self, mut cmd_rx: mpsc::Receiver<Msg>) {
        let mut rx_transfer = self.rx_transfer.take().expect("transfer receiver");
        let mut net_rx = self.net_rx.clone();
        // Apply the current network status once at start.
        self.online = *net_rx.borrow_and_update() == NetworkStatus::Online;
        let mut cmd_closed = false;
        loop {
            let deadline = self.next_deadline();
            tokio::select! {
                m = cmd_rx.recv(), if !cmd_closed => match m {
                    Some(Msg::Command(cmd, reply)) => self.handle_command(cmd, reply).await,
                    Some(Msg::Crash(done)) => {
                        self.crash().await;
                        let _ = done.send(());
                        return;
                    }
                    None => {
                        // All handles dropped: behave like a shutdown without a caller.
                        cmd_closed = true;
                        self.begin_shutdown(None).await;
                    }
                },
                Some(t) = rx_transfer.recv() => self.handle_transfer(t).await,
                r = net_rx.changed() => {
                    if r.is_ok() {
                        let s = *net_rx.borrow_and_update();
                        self.on_network(s).await;
                    }
                }
                _ = sleep_until_opt(deadline) => self.on_timer().await,
            }
            if self.exit {
                return;
            }
        }
    }

    fn next_deadline(&self) -> Option<Instant> {
        let w = self.jobs.values().filter_map(|j| j.wait_deadline).min();
        let r = self.jobs.values().filter_map(|j| j.retry_deadline).min();
        let s = self.shutdown.as_ref().map(|s| s.deadline);
        [w, r, s].into_iter().flatten().min()
    }

    // ------------------------------------------------------------------ helpers

    fn emit(&mut self, event: Event) {
        self.seq += 1;
        let _ = self.events.send(EventEnvelope { seq: self.seq, event });
    }

    async fn save(&self, id: &str) {
        let Some(j) = self.jobs.get(id) else { return };
        let row = j.row.clone();
        if let Err(e) = self.db.call(move |s| s.update_job(&row)).await {
            tracing::error!(job = id, "persist job: {e}");
        }
    }

    async fn history(&self, id: &str, event: &'static str, reason: ReasonCode, details: Option<String>) {
        let id = id.to_string();
        let _ = self
            .db
            .call(move |s| s.append_history(Some(&id), now_ms(), event, Some(reason.as_str()), details.as_deref()))
            .await;
    }

    /// Persist + emit a state change. Invalid transitions are refused and logged.
    async fn set_state(&mut self, id: &str, state: JobState, reason: ReasonCode, message: Option<String>) -> bool {
        let Some(j) = self.jobs.get_mut(id) else { return false };
        if j.state == state && j.reason == reason {
            return true;
        }
        if j.state != state && !j.state.can_transition_to(state) {
            tracing::error!(job = id, from = %j.state, to = %state, "refused invalid transition");
            return false;
        }
        j.state = state;
        j.reason = reason;
        j.row.state = state.as_str().into();
        j.row.reason = reason.as_str().into();
        j.row.updated_at = now_ms();
        if let Some(m) = &message {
            j.row.last_error = Some(m.clone());
        }
        if state != JobState::WaitingForNetwork {
            j.wait_deadline = None;
        }
        if state != JobState::Retrying {
            j.retry_deadline = None;
        }
        let generation = j.row.generation;
        self.save(id).await;
        self.history(id, "state", reason, Some(state.as_str().to_string())).await;
        tracing::info!(job = id, %state, %reason, "state");
        self.emit(Event::JobStateChanged { job_id: id.into(), state, reason, generation });
        match (state, reason) {
            (JobState::ActionRequired, _) => self.emit(Event::UserActionRequired {
                job_id: id.into(),
                reason,
                message: message.unwrap_or_default(),
            }),
            (JobState::Failed, ReasonCode::DiskFull | ReasonCode::StorageError | ReasonCode::PermissionDenied) => {
                self.emit(Event::StorageError { job_id: id.into(), reason, message: message.unwrap_or_default() })
            }
            _ => {}
        }
        true
    }

    fn lease_ok(&self, id: &str, lease: Lease) -> bool {
        self.jobs.get(id).and_then(|j| j.transfer.as_ref()).map(|t| t.lease == lease).unwrap_or(false)
    }

    /// Lower-cased names reserved by other live jobs in `dir`.
    fn reserved_names(&self, dir: &Path, except: &str) -> HashSet<String> {
        let d = dir.to_string_lossy().to_lowercase();
        self.jobs
            .values()
            .filter(|j| j.row.id != except && !j.state.is_terminal())
            .filter(|j| j.row.target_dir.to_lowercase().trim_end_matches('\\') == d.trim_end_matches('\\'))
            .map(|j| j.row.target_name.to_lowercase())
            .collect()
    }

    fn view(&self, j: &JobRt) -> JobView {
        let now = Instant::now();
        let remaining = j.wait_deadline.map(|d| d.saturating_duration_since(now).as_millis() as u64);
        let retry_rem = j.retry_deadline.map(|d| d.saturating_duration_since(now).as_millis() as u64);
        JobView {
            id: j.row.id.clone(),
            display_url: j.res.display_url.clone(),
            file_name: j.row.target_name.clone(),
            target_dir: PathBuf::from(&j.row.target_dir),
            state: j.state,
            reason: j.reason,
            generation: j.row.generation,
            queue_order: j.row.queue_order,
            dispatch_hold: j.row.dispatch_hold,
            total: j.row.bytes_total,
            durable: j.row.durable_bytes,
            written: j.written.max(j.row.durable_bytes),
            received: j.received.max(j.row.durable_bytes),
            speed_bps: if j.transfer.is_some() { j.speed } else { None },
            eta_secs: if j.transfer.is_some() { j.eta } else { None },
            active_streams: if j.transfer.is_some() { j.active_streams } else { 0 },
            staging_path: j.row.staging_path.as_ref().map(PathBuf::from),
            final_path: j.row.final_path.as_ref().map(PathBuf::from),
            final_exists: j.final_exists,
            verification: j.row.verify_label.as_deref().and_then(VerifyLabel::parse),
            sha256: j.row.fingerprint_sha256.clone(),
            network_wait_remaining_ms: remaining,
            retry_wait_remaining_ms: retry_rem,
            last_error: j.row.last_error.clone(),
            retry_count: j.row.retry_count,
            protocol: j.protocol.clone(),
        }
    }

    fn snapshot(&self) -> Snapshot {
        let mut jobs: Vec<JobView> = self.jobs.values().map(|j| self.view(j)).collect();
        jobs.sort_by_key(|j| (j.queue_order, j.id.clone()));
        Snapshot {
            seq: self.seq,
            network_online: self.online,
            max_active: MAX_ACTIVE,
            default_dir: self.default_dir.clone(),
            speed_limit_bps: self.global.speed_limit(),
            notifications: self.notifications,
            memory_budget_bytes: self.global.memory_budget_bytes(),
            jobs,
        }
    }

    // ----------------------------------------------------------------- dispatch

    async fn try_dispatch(&mut self) {
        if self.shutdown.is_some() {
            return;
        }
        let ids: Vec<String> = {
            let entries: Vec<QueueEntry<'_>> = self
                .jobs
                .values()
                .map(|j| QueueEntry {
                    id: &j.row.id,
                    // A running/stopping transfer holds a slot; a parked long Retry-After (>30s) yields its slot (§4.3).
                    state: if j.transfer.is_some() {
                        JobState::Downloading
                    } else if j.state == JobState::Retrying {
                        JobState::Paused
                    } else {
                        j.state
                    },
                    queue_order: j.row.queue_order,
                    dispatch_hold: j.row.dispatch_hold,
                })
                .collect();
            select_dispatch(&entries, MAX_ACTIVE, self.online).into_iter().map(String::from).collect()
        };
        for id in ids {
            self.start_transfer(&id).await;
        }
    }

    async fn start_transfer(&mut self, id: &str) {
        let Some(j) = self.jobs.get(id) else { return };
        let row = j.row.clone();
        let res = j.res.clone();
        // Adapter.
        let adapter = match self.registry.by_name(&row.adapter) {
            Some(a) => a,
            None => {
                let msg = format!("adapter `{}` is not available in this build", row.adapter);
                self.set_state(id, JobState::Failed, ReasonCode::UnsupportedProtocol, Some(msg)).await;
                return;
            }
        };
        // URL is stored DPAPI-protected.
        let url = match self
            .secrets
            .unprotect(&res.original_url_protected)
            .ok()
            .and_then(|b| String::from_utf8(b).ok())
            .and_then(|s| Url::parse(&s).ok())
        {
            Some(u) => u,
            None => {
                let m = "stored URL cannot be decrypted; use Update URL".to_string();
                self.set_state(id, JobState::ActionRequired, ReasonCode::AuthRequired, Some(m)).await;
                return;
            }
        };
        let auth = res.auth_ref.as_deref().and_then(|r| self.secrets.load_credential(r).ok().flatten()).and_then(|b| {
            let v: serde_json::Value = serde_json::from_slice(&b).ok()?;
            Some(AuthMaterial {
                authorization: v.get("authorization").and_then(|x| x.as_str()).map(SecretString::new),
                cookie: v.get("cookie").and_then(|x| x.as_str()).map(SecretString::new),
            })
        });
        let gen = row.generation;
        let jid = id.to_string();
        let loaded = self
            .db
            .call(move |s| Ok((s.load_extents(&jid, gen)?, s.latest_checkpoint(&jid, gen)?)))
            .await;
        let (extents, ckpt) = match loaded {
            Ok(v) => v,
            Err(e) => {
                self.set_state(id, JobState::Failed, ReasonCode::StorageError, Some(format!("database: {e}"))).await;
                return;
            }
        };
        self.next_lease += 1;
        let lease = Lease { generation: gen, lease_id: self.next_lease };
        let cancel = CancellationToken::new();
        if !self.set_state(id, JobState::Analyzing, ReasonCode::None, None).await {
            return;
        }
        let staging = row
            .staging_path
            .clone()
            .map(PathBuf::from)
            .unwrap_or_else(|| staging_for(Path::new(&row.target_dir), &row.target_name, &row.id));
        let ctx = TransferCtx {
            job_id: id.to_string(),
            lease,
            url,
            auth,
            adapter,
            staging,
            target_dir: PathBuf::from(&row.target_dir),
            stored: ResourceIdentity { size: res.size, etag: res.etag.clone(), last_modified: res.last_modified.clone() },
            stored_strong: res.strong_validator,
            expected_sha256: res.checksum_value.clone().filter(|_| res.checksum_algorithm.as_deref() == Some("sha256")),
            extents,
            last_identity: ckpt.and_then(|c| c.storage_identity),
            cfg: self.cfg.clone(),
            global: self.global.clone(),
            net: self.net_rx.clone(),
            tx: self.tx_transfer.clone(),
            cancel: cancel.clone(),
        };
        let join = tokio::spawn(transfer::run(ctx));
        if let Some(j) = self.jobs.get_mut(id) {
            j.transfer = Some(TransferHandle { lease, cancel, join });
            j.received = j.row.durable_bytes;
            j.speed = None;
            j.eta = None;
            j.active_streams = 0;
        }
    }

    /// Ask a running transfer to stop; the final state is applied when it reports back.
    fn request_stop(&mut self, id: &str, target: StopTarget, waiter: Option<Reply>) {
        let Some(j) = self.jobs.get_mut(id) else { return };
        let Some(t) = &j.transfer else { return };
        match &mut j.pending {
            Some(p) => {
                if target == StopTarget::PauseThenResume && p.target == StopTarget::Pause {
                    p.target = StopTarget::PauseThenResume;
                } else if target.rank() > p.target.rank() {
                    p.target = target;
                }
                if let Some(w) = waiter {
                    p.waiters.push(w);
                }
            }
            None => {
                j.pending = Some(PendingStop { target, waiters: waiter.into_iter().collect() });
            }
        }
        t.cancel.cancel();
    }

    // ------------------------------------------------------------ transfer msgs

    async fn handle_transfer(&mut self, m: TransferMsg) {
        match m {
            TransferMsg::State { lease, job_id, state, reason } => {
                if self.lease_ok(&job_id, lease) {
                    let has_pending = self.jobs.get(&job_id).map(|j| j.pending.is_some()).unwrap_or(false);
                    if !has_pending {
                        self.set_state(&job_id, state, reason, None).await;
                    }
                }
            }
            TransferMsg::Resolved { lease, job_id, info, reply } => {
                if !self.lease_ok(&job_id, lease) {
                    let _ = reply.send(None);
                    return;
                }
                let ack = self.on_resolved(&job_id, info).await;
                let _ = reply.send(ack);
            }
            TransferMsg::Checkpoint { lease, job_id, extents, durable, identity, reply } => {
                if !self.lease_ok(&job_id, lease) {
                    let _ = reply.send(false);
                    return;
                }
                let c = CheckpointCommit {
                    job_id: job_id.clone(),
                    generation: lease.generation,
                    new_extents: extents,
                    durable_bytes: durable,
                    storage_identity: Some(identity),
                    at: now_ms(),
                };
                let ok = match self.db.call(move |s| s.commit_checkpoint(&c)).await {
                    Ok(_) => true,
                    Err(e) => {
                        tracing::error!(job = %job_id, "checkpoint commit failed: {e}");
                        false
                    }
                };
                if ok {
                    if let Some(j) = self.jobs.get_mut(&job_id) {
                        j.row.durable_bytes = durable;
                    }
                }
                let _ = reply.send(ok);
            }
            TransferMsg::Progress {
                lease,
                job_id,
                received,
                written,
                durable,
                total,
                speed,
                eta,
                active_streams,
                protocol,
            } => {
                if !self.lease_ok(&job_id, lease) {
                    return;
                }
                if let Some(j) = self.jobs.get_mut(&job_id) {
                    j.received = received;
                    j.written = written;
                    j.speed = speed;
                    j.eta = eta;
                    j.active_streams = active_streams;
                    if protocol.is_some() {
                        j.protocol = protocol.clone();
                    }
                }
                self.emit(Event::ProgressUpdated {
                    job_id,
                    received,
                    written,
                    durable,
                    total,
                    speed_bps: speed,
                    eta_secs: eta,
                    active_streams,
                    protocol,
                });
            }
            TransferMsg::Retry { lease, job_id, attempt, delay, reason, message } => {
                if !self.lease_ok(&job_id, lease) {
                    return;
                }
                if let Some(j) = self.jobs.get_mut(&job_id) {
                    j.row.retry_count += 1;
                    j.row.last_error = Some(message);
                }
                self.save(&job_id).await;
                self.emit(Event::RetryScheduled { job_id, attempt, delay_ms: delay.as_millis() as u64, reason });
            }
            TransferMsg::ReadyToFinalize { lease, job_id, sha256, label, reply } => {
                let pending = self.jobs.get(&job_id).map(|j| j.pending.is_some()).unwrap_or(true);
                if !self.lease_ok(&job_id, lease) || pending || self.shutdown.is_some() {
                    // A pause/cancel/exit arrived: stop before the commit point.
                    let _ = reply.send(None);
                    return;
                }
                if let Some(j) = self.jobs.get_mut(&job_id) {
                    j.row.fingerprint_sha256 = sha256;
                    j.row.verify_label = Some(label.as_str().into());
                }
                if !self.set_state(&job_id, JobState::Finalizing, ReasonCode::None, None).await {
                    let _ = reply.send(None);
                    return;
                }
                let j = &self.jobs[&job_id];
                let dir = PathBuf::from(&j.row.target_dir);
                let plan = FinalizePlan {
                    reserved: self.reserved_names(&dir, &job_id),
                    target_dir: dir,
                    target_name: j.row.target_name.clone(),
                };
                let _ = reply.send(Some(plan));
            }
            TransferMsg::Finished { lease, job_id, outcome } => {
                if !self.lease_ok(&job_id, lease) {
                    tracing::debug!(job = %job_id, "ignoring result of stale lease");
                    return;
                }
                self.on_finished(&job_id, outcome).await;
                self.try_dispatch().await;
                self.check_shutdown_complete().await;
            }
        }
    }

    async fn on_resolved(&mut self, id: &str, info: transfer::ResolvedInfo) -> Option<ResolvedAck> {
        let final_prot = self.secrets.protect(info.final_url.as_str().as_bytes()).ok();
        let reserved;
        let (dir, cur_name, locked, durable) = {
            let j = self.jobs.get(id)?;
            reserved = self.reserved_names(Path::new(&j.row.target_dir), id);
            (PathBuf::from(&j.row.target_dir), j.row.target_name.clone(), j.row.name_locked, j.row.durable_bytes)
        };
        // Server-suggested name (sanitized) replaces the URL-derived one for fresh jobs.
        let mut new_name = None;
        if !locked && durable == 0 {
            if let Some(n) = info.content_disposition.as_deref().and_then(filename_from_content_disposition) {
                if !n.eq_ignore_ascii_case(&cur_name) {
                    let d = dir.clone();
                    let r = tokio::task::spawn_blocking(move || {
                        choose_available_name(&d, &n, PART_EXTRA, &|c| reserved.contains(&c.to_lowercase()))
                    })
                    .await
                    .ok()
                    .and_then(|r| r.ok());
                    new_name = r;
                }
            }
        }
        let j = self.jobs.get_mut(id)?;
        if let Some(n) = new_name {
            j.row.staging_path = Some(staging_for(&dir, &n, id).to_string_lossy().into_owned());
            j.row.target_name = n;
        }
        if j.row.staging_path.is_none() {
            j.row.staging_path = Some(staging_for(&dir, &j.row.target_name, id).to_string_lossy().into_owned());
        }
        j.row.bytes_total = info.size;
        j.res.final_url_protected = final_prot;
        j.res.size = info.size;
        j.res.etag = info.identity.etag.clone();
        j.res.last_modified = info.identity.last_modified.clone();
        j.res.content_type = info.content_type.clone();
        j.res.content_encoding = None;
        j.res.capabilities = info.capabilities.to_bits();
        j.res.strong_validator = info.strong;
        j.protocol = Some(info.protocol.clone()).filter(|p| !p.is_empty());
        let (row, res) = (j.row.clone(), j.res.clone());
        let staging = PathBuf::from(row.staging_path.clone().unwrap());
        if let Err(e) = self.db.call(move |s| s.update_job_and_resource(&row, &res)).await {
            tracing::error!(job = id, "persist resolved resource: {e}");
            return None;
        }
        Some(ResolvedAck { staging_path: staging })
    }

    async fn on_finished(&mut self, id: &str, outcome: Outcome) {
        let (pending, transfer) = {
            let Some(j) = self.jobs.get_mut(id) else { return };
            j.speed = None;
            j.eta = None;
            j.active_streams = 0;
            (j.pending.take(), j.transfer.take())
        };
        drop(transfer);
        match outcome {
            Outcome::Completed { final_path, sha256, label } => {
                if let Some(j) = self.jobs.get_mut(id) {
                    j.row.final_path = Some(final_path.to_string_lossy().into_owned());
                    j.row.staging_path = None;
                    j.row.fingerprint_sha256 = sha256.clone();
                    j.row.verify_label = Some(label.as_str().into());
                    j.row.last_error = None;
                    j.final_exists = Some(true);
                    j.received = j.row.durable_bytes;
                    if j.row.bytes_total.is_none() {
                        // Unknown length (EOF-terminated): the verified size is now known.
                        j.row.bytes_total = Some(j.row.durable_bytes);
                    }
                }
                let reason = match label {
                    VerifyLabel::VerifiedChecksum => ReasonCode::VerifiedChecksum,
                    VerifyLabel::TransferCompleteNoChecksum => ReasonCode::NoExternalChecksum,
                };
                self.set_state(id, JobState::Completed, reason, None).await;
                self.emit(Event::JobCompleted { job_id: id.into(), path: final_path, verification: label, sha256 });
                if let Some(p) = pending {
                    for w in p.waiters {
                        let _ = w.send(Err(CommandError::InvalidState { state: JobState::Completed, command: "stop" }));
                    }
                }
            }
            Outcome::Stopped | Outcome::Failed { .. } | Outcome::NetworkDown | Outcome::LongRetryWait { .. }
                if pending.is_some() =>
            {
                let p = pending.unwrap();
                let r = self.apply_stop(id, p.target).await;
                for w in p.waiters {
                    let _ = w.send(r.clone());
                }
            }
            Outcome::Stopped => {
                // Stopped without a recorded intent (should not happen): be conservative.
                self.set_state(id, JobState::Interrupted, ReasonCode::None, None).await;
            }
            Outcome::NetworkDown => {
                let deadline = Instant::now() + self.cfg.network_wait;
                self.enter_waiting(id, deadline).await;
            }
            Outcome::LongRetryWait { delay, reason, message } => {
                let until = Instant::now() + delay;
                self.set_state(id, JobState::Retrying, reason, Some(message)).await;
                if let Some(j) = self.jobs.get_mut(id) {
                    j.retry_deadline = Some(until);
                }
            }
            Outcome::Failed { state, reason, message } => {
                self.set_state(id, state, reason, Some(message)).await;
            }
        }
    }

    async fn enter_waiting(&mut self, id: &str, deadline: Instant) {
        self.set_state(id, JobState::WaitingForNetwork, ReasonCode::NetworkLost, None).await;
        if let Some(j) = self.jobs.get_mut(id) {
            j.wait_deadline = Some(deadline);
        }
        if self.online {
            // Network already back: within the window -> PAUSED, never auto-resume (R03).
            self.set_state(id, JobState::Paused, ReasonCode::NetworkRecovered, None).await;
        } else if Instant::now() >= deadline {
            self.set_state(id, JobState::Interrupted, ReasonCode::NetworkTimeout, None).await;
        }
    }

    async fn apply_stop(&mut self, id: &str, target: StopTarget) -> Result<CommandOutput, CommandError> {
        match target {
            StopTarget::Pause => {
                self.set_state(id, JobState::Paused, ReasonCode::UserPaused, None).await;
            }
            StopTarget::PauseThenResume => {
                self.set_state(id, JobState::Paused, ReasonCode::UserPaused, None).await;
                self.requeue(id, ReasonCode::UserResumed).await;
            }
            StopTarget::NetworkLost { deadline } => self.enter_waiting(id, deadline).await,
            StopTarget::Shutdown => {
                self.set_state(id, JobState::Interrupted, ReasonCode::AppExit, None).await;
            }
            StopTarget::Cancel(mode) => return self.apply_cancel(id, mode).await,
            StopTarget::Restart => return self.apply_restart(id).await,
        }
        Ok(CommandOutput::Done)
    }

    async fn requeue(&mut self, id: &str, reason: ReasonCode) {
        if let Some(j) = self.jobs.get_mut(id) {
            j.row.dispatch_hold = false;
        }
        self.set_state(id, JobState::Queued, reason, None).await;
    }

    async fn apply_cancel(&mut self, id: &str, mode: CancelMode) -> Result<CommandOutput, CommandError> {
        match mode {
            CancelMode::Keep => {
                self.set_state(id, JobState::CancelledKeep, ReasonCode::UserCancelled, None).await;
                Ok(CommandOutput::Done)
            }
            CancelMode::Delete => {
                let (staging, dir) = {
                    let j = &self.jobs[id];
                    (j.row.staging_path.clone(), j.row.target_dir.clone())
                };
                let jid = id.to_string();
                let r = match staging {
                    None => Ok(()),
                    Some(p) => tokio::task::spawn_blocking(move || {
                        partial::delete_owned_partial(Path::new(&p), Path::new(&dir), &jid)
                    })
                    .await
                    .expect("delete task"),
                };
                match r {
                    Ok(()) => {
                        let jid = id.to_string();
                        let _ = self.db.call(move |s| s.clear_progress(&jid)).await;
                        if let Some(j) = self.jobs.get_mut(id) {
                            j.row.durable_bytes = 0;
                            j.received = 0;
                        }
                        self.set_state(id, JobState::CancelledDelete, ReasonCode::UserCancelled, None).await;
                        Ok(CommandOutput::Done)
                    }
                    Err(e) => {
                        // Never claim deletion on failure: keep record + path.
                        self.set_state(id, JobState::CancelledKeep, ReasonCode::DeleteFailed, Some(e.message.clone()))
                            .await;
                        Err(CommandError::Storage(e.message))
                    }
                }
            }
        }
    }

    async fn apply_restart(&mut self, id: &str) -> Result<CommandOutput, CommandError> {
        // A stopped transfer passes through PAUSED: active states never jump to QUEUED.
        if matches!(
            self.jobs[id].state,
            JobState::Analyzing | JobState::Downloading | JobState::Retrying | JobState::Verifying | JobState::WaitingForNetwork
        ) {
            self.set_state(id, JobState::Paused, ReasonCode::UserRestarted, None).await;
        }
        let (staging, dir) = {
            let j = &self.jobs[id];
            (j.row.staging_path.clone(), j.row.target_dir.clone())
        };
        if let Some(p) = staging {
            let jid = id.to_string();
            let r = tokio::task::spawn_blocking(move || partial::delete_owned_partial(Path::new(&p), Path::new(&dir), &jid))
                .await
                .expect("delete task");
            if let Err(e) = r {
                return Err(CommandError::Storage(e.message));
            }
        }
        let jid = id.to_string();
        let _ = self.db.call(move |s| s.clear_progress(&jid)).await;
        if let Some(j) = self.jobs.get_mut(id) {
            j.row.generation += 1;
            j.row.durable_bytes = 0;
            j.row.retry_count = 0;
            j.row.fingerprint_sha256 = None;
            j.row.verify_label = None;
            j.row.last_error = None;
            j.received = 0;
            j.res.size = None;
            j.res.etag = None;
            j.res.last_modified = None;
            j.res.strong_validator = false;
            let res = j.res.clone();
            let _ = self.db.call(move |s| s.upsert_resource(&res)).await;
        }
        self.requeue(id, ReasonCode::UserRestarted).await;
        Ok(CommandOutput::Done)
    }

    // ------------------------------------------------------------------ network

    async fn on_network(&mut self, s: NetworkStatus) {
        let online = s == NetworkStatus::Online;
        if online == self.online {
            return;
        }
        self.online = online;
        self.emit(Event::NetworkStateChanged { online });
        let ids: Vec<String> = self.jobs.keys().cloned().collect();
        if !online {
            // t = 0: stop network transfers now; they flush + checkpoint immediately.
            let deadline = Instant::now() + self.cfg.network_wait;
            for id in ids {
                let (state, has_t) = {
                    let j = &self.jobs[&id];
                    (j.state, j.transfer.is_some())
                };
                if has_t && matches!(state, JobState::Analyzing | JobState::Downloading | JobState::Retrying) {
                    self.request_stop(&id, StopTarget::NetworkLost { deadline }, None);
                } else if state == JobState::Retrying {
                    self.enter_waiting(&id, deadline).await;
                } else if state == JobState::Queued {
                    // Keep QUEUED but block auto-dispatch until Resume / Resume All.
                    if let Some(j) = self.jobs.get_mut(&id) {
                        j.row.dispatch_hold = true;
                    }
                    self.save(&id).await;
                }
            }
        } else {
            for id in ids {
                if self.jobs[&id].state == JobState::WaitingForNetwork {
                    self.set_state(&id, JobState::Paused, ReasonCode::NetworkRecovered, None).await;
                }
            }
        }
    }

    async fn on_timer(&mut self) {
        let now = Instant::now();
        let expired: Vec<String> = self
            .jobs
            .values()
            .filter(|j| j.state == JobState::WaitingForNetwork && j.wait_deadline.map(|d| d <= now).unwrap_or(false))
            .map(|j| j.row.id.clone())
            .collect();
        for id in expired {
            self.set_state(&id, JobState::Interrupted, ReasonCode::NetworkTimeout, None).await;
        }
        let retry_ready: Vec<String> = self
            .jobs
            .values()
            .filter(|j| {
                j.state == JobState::Retrying
                    && j.transfer.is_none()
                    && j.retry_deadline.map(|d| d <= now).unwrap_or(false)
            })
            .map(|j| j.row.id.clone())
            .collect();
        let mut woke_retry = false;
        for id in retry_ready {
            if self.online {
                self.requeue(&id, ReasonCode::RateLimited).await;
                woke_retry = true;
            } else {
                self.set_state(&id, JobState::Interrupted, ReasonCode::NetworkTimeout, None).await;
            }
        }
        if woke_retry {
            self.try_dispatch().await;
        }
        if let Some(s) = &self.shutdown {
            if s.deadline <= now {
                self.finish_shutdown(false).await;
            }
        }
    }

    // ----------------------------------------------------------------- shutdown

    async fn begin_shutdown(&mut self, reply: Option<Reply>) {
        if self.shutdown.is_some() {
            if let Some(r) = reply {
                let _ = r.send(Err(CommandError::ShuttingDown));
            }
            return;
        }
        self.shutdown = Some(ShutdownState { reply, deadline: Instant::now() + self.cfg.exit_grace });
        let ids: Vec<String> = self.jobs.keys().cloned().collect();
        for id in ids {
            let (state, has_t) = {
                let j = &self.jobs[&id];
                (j.state, j.transfer.is_some())
            };
            if has_t && state != JobState::Finalizing {
                self.request_stop(&id, StopTarget::Shutdown, None);
            } else if matches!(state, JobState::WaitingForNetwork | JobState::Retrying) {
                self.set_state(&id, JobState::Interrupted, ReasonCode::AppExit, None).await;
            }
        }
        self.check_shutdown_complete().await;
    }

    async fn check_shutdown_complete(&mut self) {
        if self.shutdown.is_none() || self.exit {
            return;
        }
        if self.jobs.values().all(|j| j.transfer.is_none()) {
            self.finish_shutdown(true).await;
        }
    }

    async fn finish_shutdown(&mut self, clean: bool) {
        let unflushed: Vec<String> =
            self.jobs.values().filter(|j| j.transfer.is_some()).map(|j| j.row.id.clone()).collect();
        for j in self.jobs.values_mut() {
            if let Some(t) = j.transfer.take() {
                t.cancel.cancel();
                t.join.abort();
            }
        }
        if clean {
            let _ = self.db.call(|s| s.set_pref(PREF_CLEAN_SHUTDOWN, "1")).await;
        }
        self.db.close().await;
        if let Some(s) = self.shutdown.as_mut() {
            if let Some(r) = s.reply.take() {
                let _ = r.send(Ok(CommandOutput::Shutdown(ShutdownReport { clean, unflushed_jobs: unflushed })));
            }
        }
        self.exit = true;
    }

    async fn crash(&mut self) {
        let handles: Vec<JoinHandle<()>> = self
            .jobs
            .values_mut()
            .filter_map(|j| j.transfer.take())
            .map(|t| {
                t.cancel.cancel();
                t.join
            })
            .collect();
        // Transfers can no longer commit checkpoints (the supervisor is gone); wait for
        // them to release their file handles.
        self.rx_transfer = None;
        let (tx, _) = mpsc::unbounded_channel();
        self.tx_transfer = tx;
        for h in handles {
            h.abort();
            let _ = h.await;
        }
        self.exit = true;
    }

    // ----------------------------------------------------------------- commands

    async fn handle_command(&mut self, cmd: Command, reply: Reply) {
        if self.shutdown.is_some() {
            let _ = reply.send(Err(CommandError::ShuttingDown));
            return;
        }
        let r = match cmd {
            Command::Shutdown => {
                self.begin_shutdown(Some(reply)).await;
                return;
            }
            Command::GetSnapshot => Ok(CommandOutput::Snapshot(self.snapshot())),
            Command::CreateJob(c) => self.cmd_create(c).await,
            Command::Start(id) => self.cmd_start(&id).await,
            Command::Pause(id) => match self.cmd_pause(&id, Some(reply)).await {
                Some((r, rep)) => {
                    let _ = rep.send(r);
                    self.try_dispatch().await;
                    return;
                }
                None => return,
            },
            Command::Resume(id) => self.cmd_resume(&id, false).await,
            Command::Cancel(id, mode) => match self.cmd_cancel(&id, mode, reply).await {
                Some((r, rep)) => {
                    let _ = rep.send(r);
                    self.try_dispatch().await;
                    return;
                }
                None => return,
            },
            Command::Restart { job, confirmed } => match self.cmd_restart(&job, confirmed, reply).await {
                Some((r, rep)) => {
                    let _ = rep.send(r);
                    self.try_dispatch().await;
                    return;
                }
                None => return,
            },
            Command::UpdateUrl { job, url } => self.cmd_update_url(&job, &url).await,
            Command::UpdateAuth { job, auth } => self.cmd_update_auth(&job, auth).await,
            Command::ReorderQueue(order) => self.cmd_reorder(order).await,
            Command::PauseAll => self.cmd_pause_all().await,
            Command::ResumeAll => self.cmd_resume_all().await,
            Command::RemoveHistory(id) => self.cmd_remove(&id).await,
            Command::SetPreferences(p) => self.cmd_prefs(p).await,
        };
        let _ = reply.send(r);
        self.try_dispatch().await;
    }

    fn state_of(&self, id: &str) -> Result<JobState, CommandError> {
        self.jobs.get(id).map(|j| j.state).ok_or(CommandError::NotFound)
    }

    async fn cmd_create(&mut self, c: CreateJob) -> Result<CommandOutput, CommandError> {
        let url = Url::parse(c.url.trim()).map_err(|e| CommandError::InvalidUrl(e.to_string()))?;
        let adapter = self.registry.select(&url).map_err(|e| CommandError::UnsupportedProtocol(e.to_string()))?;
        if url.host_str().map(|h| h.is_empty()).unwrap_or(true) {
            return Err(CommandError::InvalidUrl("URL has no host".into()));
        }
        let expected = match c.expected_sha256 {
            Some(h) => {
                let h = h.trim().to_ascii_lowercase();
                if h.len() != 64 || !h.chars().all(|c| c.is_ascii_hexdigit()) {
                    return Err(CommandError::InvalidArgument("expected SHA-256 must be 64 hex characters".into()));
                }
                Some(h)
            }
            None => None,
        };
        let dir = c.target_dir.clone().unwrap_or_else(|| self.default_dir.clone());
        let dir = if dir.is_absolute() { dir } else { std::env::current_dir().map(|d| d.join(&dir)).unwrap_or(dir) };
        if !dir.is_dir() {
            return Err(CommandError::InvalidArgument(format!("target directory does not exist: {}", dir.display())));
        }
        let (base, locked) = match c.preferred_name.as_deref().filter(|n| !n.trim().is_empty()) {
            Some(n) => (sanitize_filename(n), true),
            None => (filename_from_url_path(url.path()).unwrap_or_else(|| "download".into()), false),
        };
        let id = uuid::Uuid::new_v4().to_string();
        let reserved = self.reserved_names(&dir, &id);
        let d = dir.clone();
        let name = tokio::task::spawn_blocking(move || {
            choose_available_name(&d, &base, PART_EXTRA, &|c| reserved.contains(&c.to_lowercase()))
        })
        .await
        .expect("name task")
        .map_err(|e| CommandError::Storage(e.message))?;
        let protected = self.secrets.protect(url.as_str().as_bytes()).map_err(CommandError::Internal)?;
        let auth_ref = match &c.auth {
            Some(a) if a.authorization.is_some() || a.cookie.is_some() => {
                let v = serde_json::json!({ "authorization": a.authorization, "cookie": a.cookie });
                self.secrets.store_credential(&id, v.to_string().as_bytes()).map_err(CommandError::Internal)?;
                Some(id.clone())
            }
            _ => None,
        };
        let max_order = self.jobs.values().map(|j| j.row.queue_order).max().unwrap_or(0);
        let now = now_ms();
        let row = JobRow {
            id: id.clone(),
            generation: 1,
            adapter: adapter.name().into(),
            state: JobState::Queued.as_str().into(),
            reason: ReasonCode::None.as_str().into(),
            created_at: now,
            updated_at: now,
            queue_order: max_order + 1,
            user_intent: "download".into(),
            target_dir: dir.to_string_lossy().into_owned(),
            target_name: name.clone(),
            name_locked: locked,
            staging_path: Some(staging_for(&dir, &name, &id).to_string_lossy().into_owned()),
            final_path: None,
            bytes_total: None,
            durable_bytes: 0,
            dispatch_hold: false,
            retry_count: 0,
            verify_label: None,
            fingerprint_sha256: None,
            last_error: None,
        };
        let res = ResourceRow {
            job_id: id.clone(),
            original_url_protected: protected,
            final_url_protected: None,
            display_url: redact_url(&url),
            checksum_algorithm: expected.as_ref().map(|_| "sha256".to_string()),
            checksum_value: expected,
            auth_ref,
            ..Default::default()
        };
        let (r1, r2) = (row.clone(), res.clone());
        self.db
            .call(move |s| {
                s.insert_job(&r1, &r2)?;
                s.append_history(Some(&r1.id), now, "created", None, Some(&r2.display_url))
            })
            .await
            .map_err(|e| CommandError::Internal(e.to_string()))?;
        self.jobs.insert(
            id.clone(),
            JobRt {
                row,
                res,
                state: JobState::Queued,
                reason: ReasonCode::None,
                transfer: None,
                pending: None,
                wait_deadline: None,
                retry_deadline: None,
                received: 0,
                written: 0,
                speed: None,
                eta: None,
                active_streams: 0,
                final_exists: None,
                protocol: None,
            },
        );
        self.emit(Event::JobStateChanged {
            job_id: id.clone(),
            state: JobState::Queued,
            reason: ReasonCode::None,
            generation: 1,
        });
        Ok(CommandOutput::Created(id))
    }

    async fn cmd_start(&mut self, id: &str) -> Result<CommandOutput, CommandError> {
        let st = self.state_of(id)?;
        if st != JobState::Queued {
            return Err(CommandError::InvalidState { state: st, command: "start" });
        }
        if !self.online {
            return Err(CommandError::NetworkOffline);
        }
        if let Some(j) = self.jobs.get_mut(id) {
            j.row.dispatch_hold = false;
        }
        self.save(id).await;
        Ok(CommandOutput::Done)
    }

    /// Returns `Some((result, reply))` when the command completed synchronously,
    /// `None` when the reply was parked until the transfer stops.
    async fn cmd_pause(&mut self, id: &str, reply: Option<Reply>) -> Option<(Result<CommandOutput, CommandError>, Reply)> {
        let reply = reply?;
        let st = match self.state_of(id) {
            Ok(s) => s,
            Err(e) => return Some((Err(e), reply)),
        };
        let has_t = self.jobs[id].transfer.is_some();
        if has_t {
            if st == JobState::Finalizing {
                return Some((Err(CommandError::Busy("finalizing; the file is being published")), reply));
            }
            self.request_stop(id, StopTarget::Pause, Some(reply));
            return None;
        }
        let r = match st {
            JobState::Paused => Ok(CommandOutput::Done), // idempotent
            JobState::Queued | JobState::WaitingForNetwork | JobState::Retrying => {
                self.set_state(id, JobState::Paused, ReasonCode::UserPaused, None).await;
                Ok(CommandOutput::Done)
            }
            s => Err(CommandError::InvalidState { state: s, command: "pause" }),
        };
        Some((r, reply))
    }

    async fn cmd_resume(&mut self, id: &str, bulk: bool) -> Result<CommandOutput, CommandError> {
        let st = self.state_of(id)?;
        if !self.online {
            return Err(CommandError::NetworkOffline);
        }
        let j = &self.jobs[id];
        if j.transfer.is_some() {
            if matches!(j.pending.as_ref().map(|p| p.target), Some(StopTarget::Pause)) {
                self.request_stop(id, StopTarget::PauseThenResume, None);
                return Ok(CommandOutput::Done);
            }
            return Ok(CommandOutput::Done); // already running: idempotent
        }
        match st {
            JobState::Queued => {
                if let Some(j) = self.jobs.get_mut(id) {
                    j.row.dispatch_hold = false;
                }
                self.save(id).await;
                Ok(CommandOutput::Done)
            }
            JobState::Paused | JobState::Interrupted => {
                self.requeue(id, ReasonCode::UserResumed).await;
                Ok(CommandOutput::Done)
            }
            JobState::Failed | JobState::ActionRequired | JobState::CancelledKeep if !bulk => {
                if let Some(j) = self.jobs.get_mut(id) {
                    j.row.retry_count = 0;
                }
                self.requeue(id, ReasonCode::UserResumed).await;
                Ok(CommandOutput::Done)
            }
            s => Err(CommandError::InvalidState { state: s, command: "resume" }),
        }
    }

    async fn cmd_cancel(
        &mut self,
        id: &str,
        mode: CancelMode,
        reply: Reply,
    ) -> Option<(Result<CommandOutput, CommandError>, Reply)> {
        let st = match self.state_of(id) {
            Ok(s) => s,
            Err(e) => return Some((Err(e), reply)),
        };
        if st == JobState::Completed {
            // The published file is never touched by Cancel.
            return Some((Err(CommandError::InvalidState { state: st, command: "cancel" }), reply));
        }
        if st == JobState::CancelledDelete {
            let r = if mode == CancelMode::Delete {
                Ok(CommandOutput::Done)
            } else {
                Err(CommandError::InvalidState { state: st, command: "cancel" })
            };
            return Some((r, reply));
        }
        if st == JobState::CancelledKeep && mode == CancelMode::Keep {
            return Some((Ok(CommandOutput::Done), reply));
        }
        if self.jobs[id].transfer.is_some() {
            if st == JobState::Finalizing {
                return Some((Err(CommandError::Busy("finalizing; the file is being published")), reply));
            }
            self.request_stop(id, StopTarget::Cancel(mode), Some(reply));
            return None;
        }
        let r = self.apply_cancel(id, mode).await;
        Some((r, reply))
    }

    async fn cmd_restart(
        &mut self,
        id: &str,
        confirmed: bool,
        reply: Reply,
    ) -> Option<(Result<CommandOutput, CommandError>, Reply)> {
        let st = match self.state_of(id) {
            Ok(s) => s,
            Err(e) => return Some((Err(e), reply)),
        };
        if !confirmed {
            return Some((Err(CommandError::ConfirmationRequired("restart discards downloaded progress")), reply));
        }
        if st.is_terminal() {
            return Some((Err(CommandError::InvalidState { state: st, command: "restart" }), reply));
        }
        if self.jobs[id].transfer.is_some() {
            if st == JobState::Finalizing {
                return Some((Err(CommandError::Busy("finalizing; the file is being published")), reply));
            }
            self.request_stop(id, StopTarget::Restart, Some(reply));
            return None;
        }
        let r = self.apply_restart(id).await;
        Some((r, reply))
    }

    async fn cmd_update_url(&mut self, id: &str, url: &str) -> Result<CommandOutput, CommandError> {
        let st = self.state_of(id)?;
        if self.jobs[id].transfer.is_some() || st.is_terminal() {
            return Err(CommandError::InvalidState { state: st, command: "update_url" });
        }
        let url = Url::parse(url.trim()).map_err(|e| CommandError::InvalidUrl(e.to_string()))?;
        let adapter = self.registry.select(&url).map_err(|e| CommandError::UnsupportedProtocol(e.to_string()))?;
        if adapter.name() != self.jobs[id].row.adapter {
            return Err(CommandError::InvalidUrl("new URL uses a different protocol adapter".into()));
        }
        let protected = self.secrets.protect(url.as_str().as_bytes()).map_err(CommandError::Internal)?;
        let j = self.jobs.get_mut(id).unwrap();
        j.res.original_url_protected = protected;
        j.res.final_url_protected = None;
        j.res.display_url = redact_url(&url);
        j.row.last_error = None;
        let res = j.res.clone();
        let clear_action = j.state == JobState::ActionRequired
            && matches!(
                j.reason,
                ReasonCode::AuthRequired
                    | ReasonCode::ResourceChanged
                    | ReasonCode::ResumeNotSupported
                    | ReasonCode::RangeNotSatisfiable
            );
        self.db.call(move |s| s.upsert_resource(&res)).await.map_err(|e| CommandError::Internal(e.to_string()))?;
        if clear_action {
            self.set_state(id, JobState::Paused, ReasonCode::None, None).await;
        } else {
            self.save(id).await;
        }
        self.history(id, "url_updated", ReasonCode::None, None).await;
        // Identity is re-validated on the next Resume: different content is refused (T21).
        Ok(CommandOutput::Done)
    }

    async fn cmd_update_auth(&mut self, id: &str, auth: AuthInput) -> Result<CommandOutput, CommandError> {
        let st = self.state_of(id)?;
        if self.jobs[id].transfer.is_some() || st.is_terminal() {
            return Err(CommandError::InvalidState { state: st, command: "update_auth" });
        }
        let has_any = auth.authorization.as_deref().map(|s| !s.is_empty()).unwrap_or(false)
            || auth.cookie.as_deref().map(|s| !s.is_empty()).unwrap_or(false);
        let auth_ref = if has_any {
            let v = serde_json::json!({ "authorization": auth.authorization, "cookie": auth.cookie });
            self.secrets.store_credential(id, v.to_string().as_bytes()).map_err(CommandError::Internal)?;
            Some(id.to_string())
        } else {
            let _ = self.secrets.delete_credential(id);
            None
        };
        let j = self.jobs.get_mut(id).unwrap();
        j.res.auth_ref = auth_ref;
        j.row.last_error = None;
        let res = j.res.clone();
        let clear_action = j.state == JobState::ActionRequired && j.reason == ReasonCode::AuthRequired;
        self.db.call(move |s| s.upsert_resource(&res)).await.map_err(|e| CommandError::Internal(e.to_string()))?;
        if clear_action {
            self.set_state(id, JobState::Paused, ReasonCode::None, None).await;
        } else {
            self.save(id).await;
        }
        self.history(id, "auth_updated", ReasonCode::None, None).await;
        Ok(CommandOutput::Done)
    }

    async fn cmd_reorder(&mut self, order: Vec<JobId>) -> Result<CommandOutput, CommandError> {
        for id in &order {
            if !self.jobs.contains_key(id) {
                return Err(CommandError::NotFound);
            }
        }
        let mut rest: Vec<(i64, String)> = self
            .jobs
            .values()
            .filter(|j| !order.contains(&j.row.id))
            .map(|j| (j.row.queue_order, j.row.id.clone()))
            .collect();
        rest.sort();
        let all: Vec<String> = order.into_iter().chain(rest.into_iter().map(|(_, id)| id)).collect();
        for (i, id) in all.iter().enumerate() {
            if let Some(j) = self.jobs.get_mut(id) {
                j.row.queue_order = i as i64 + 1;
            }
            self.save(id).await;
        }
        Ok(CommandOutput::Done)
    }

    async fn cmd_pause_all(&mut self) -> Result<CommandOutput, CommandError> {
        let ids: Vec<String> = self.jobs.keys().cloned().collect();
        for id in ids {
            let (st, has_t) = (self.jobs[&id].state, self.jobs[&id].transfer.is_some());
            if has_t && st != JobState::Finalizing {
                self.request_stop(&id, StopTarget::Pause, None);
            } else if matches!(st, JobState::Queued | JobState::WaitingForNetwork | JobState::Retrying) {
                self.set_state(&id, JobState::Paused, ReasonCode::UserPaused, None).await;
            }
        }
        Ok(CommandOutput::Done)
    }

    async fn cmd_resume_all(&mut self) -> Result<CommandOutput, CommandError> {
        if !self.online {
            return Err(CommandError::NetworkOffline);
        }
        let mut ids: Vec<(i64, String)> = self.jobs.values().map(|j| (j.row.queue_order, j.row.id.clone())).collect();
        ids.sort();
        for (_, id) in ids {
            let st = self.jobs[&id].state;
            if matches!(st, JobState::Queued | JobState::Paused | JobState::Interrupted) {
                let _ = self.cmd_resume(&id, true).await;
            }
        }
        Ok(CommandOutput::Done)
    }

    async fn cmd_remove(&mut self, id: &str) -> Result<CommandOutput, CommandError> {
        let st = self.state_of(id)?;
        // Unfinished work needs an explicit keep/delete decision first (R23).
        if !matches!(st, JobState::Completed | JobState::CancelledKeep | JobState::CancelledDelete) {
            return Err(CommandError::InvalidState { state: st, command: "remove_history" });
        }
        let auth_ref = self.jobs[id].res.auth_ref.clone();
        let jid = id.to_string();
        self.db.call(move |s| s.delete_job(&jid)).await.map_err(|e| CommandError::Internal(e.to_string()))?;
        if let Some(r) = auth_ref {
            let _ = self.secrets.delete_credential(&r);
        }
        self.jobs.remove(id);
        self.emit(Event::JobRemoved { job_id: id.into() });
        Ok(CommandOutput::Done)
    }

    async fn cmd_prefs(&mut self, p: PreferencesPatch) -> Result<CommandOutput, CommandError> {
        let mut kv: Vec<(&'static str, String)> = Vec::new();
        if let Some(d) = p.default_dir {
            if !d.is_dir() {
                return Err(CommandError::InvalidArgument("default directory does not exist".into()));
            }
            self.default_dir = d.clone();
            kv.push((PREF_DEFAULT_DIR, d.to_string_lossy().into_owned()));
        }
        if let Some(s) = p.speed_limit {
            self.global.set_speed_limit(s);
            kv.push((PREF_SPEED_LIMIT, s.to_string()));
        }
        if let Some(n) = p.notifications {
            self.notifications = n;
            kv.push((PREF_NOTIFICATIONS, if n { "1".into() } else { "0".into() }));
        }
        self.db
            .call(move |s| {
                for (k, v) in kv {
                    s.set_pref(k, &v)?;
                }
                Ok(())
            })
            .await
            .map_err(|e| CommandError::Internal(e.to_string()))?;
        Ok(CommandOutput::Done)
    }
}

async fn sleep_until_opt(d: Option<Instant>) {
    match d {
        Some(d) => tokio::time::sleep_until(tokio::time::Instant::from_std(d)).await,
        None => std::future::pending().await,
    }
}

/// Startup reconciliation for one job. Never deletes or overwrites files.
async fn reconcile(rt: &mut JobRt, clean: bool) -> (JobState, ReasonCode, bool) {
    let st = rt.state;
    let row = rt.row.clone();
    let r = tokio::task::spawn_blocking(move || reconcile_blocking(st, &row, clean))
        .await
        .expect("reconcile task");
    if let Some(fe) = r.final_exists {
        rt.final_exists = Some(fe);
    }
    if let Some(p) = r.found_final {
        rt.row.final_path = Some(p.to_string_lossy().into_owned());
        rt.row.staging_path = None;
        rt.final_exists = Some(true);
    }
    if r.hold {
        rt.row.dispatch_hold = true;
    }
    match r.new {
        Some((s, reason)) => (s, reason, true),
        None => (st, rt.reason, r.hold),
    }
}

struct Reconciled {
    new: Option<(JobState, ReasonCode)>,
    final_exists: Option<bool>,
    found_final: Option<PathBuf>,
    hold: bool,
}

fn reconcile_blocking(
    st: JobState,
    row: &JobRow,
    clean: bool,
) -> Reconciled {
    let mut out = Reconciled { new: None, final_exists: None, found_final: None, hold: false };
    let staging = row.staging_path.as_ref().map(PathBuf::from);
    let staging_len = staging.as_ref().and_then(|p| std::fs::symlink_metadata(p).ok()).map(|m| m.len());
    match st {
        JobState::Completed => {
            // R16: report a moved/deleted final file, never re-download.
            out.final_exists = Some(row.final_path.as_ref().map(|p| Path::new(p).is_file()).unwrap_or(false));
            return out;
        }
        JobState::CancelledDelete => return out,
        JobState::Finalizing => {
            // Crash between rename and DB commit (T13).
            if staging_len.is_some() {
                out.new = Some((JobState::Interrupted, ReasonCode::CrashRecovered));
                return out;
            }
            if let Some(total) = row.bytes_total {
                let dir = Path::new(&row.target_dir);
                if let Ok(entries) = std::fs::read_dir(dir) {
                    let mut candidates: Vec<PathBuf> = entries
                        .flatten()
                        .filter_map(|e| {
                            let name = e.file_name();
                            let name = name.to_str()?;
                            if !hg_storage::is_candidate_of(name, &row.target_name) {
                                return None;
                            }
                            let m = e.metadata().ok()?;
                            if m.is_file() && m.len() == total {
                                Some(e.path())
                            } else {
                                None
                            }
                        })
                        .collect();
                    candidates.sort();
                    let sha = row.fingerprint_sha256.as_deref();
                    for p in candidates {
                        // ADR 0008 (Chrome-like): a candidate with our name pattern and the exact
                        // size is ours; SHA-256 only when the user gave a checksum.
                        let matched = match sha {
                            Some(expected_sha) => hg_storage::hash::sha256_path(&p).ok().as_deref() == Some(expected_sha),
                            None => true,
                        };
                        if matched {
                            out.found_final = Some(p);
                            let reason = if row.verify_label.as_deref() == Some("verified_checksum") {
                                ReasonCode::VerifiedChecksum
                            } else {
                                ReasonCode::NoExternalChecksum
                            };
                            out.new = Some((JobState::Completed, reason));
                            return out;
                        }
                    }
                }
            }
            out.new = Some((JobState::ActionRequired, ReasonCode::PartialMissing));
            return out;
        }
        JobState::Analyzing
        | JobState::Downloading
        | JobState::Retrying
        | JobState::Verifying
        | JobState::WaitingForNetwork => {
            let reason = if clean { ReasonCode::AppExit } else { ReasonCode::CrashRecovered };
            out.new = Some((JobState::Interrupted, reason));
        }
        JobState::Queued => {
            // R06: queued jobs from a previous session never start by themselves.
            out.hold = true;
        }
        _ => {}
    }
    // Partial file sanity (existence/size/identity re-checked on Resume; ADR 0006/0008).
    if !matches!(st, JobState::CancelledKeep) && row.durable_bytes > 0 {
        match staging_len {
            None => out.new = Some((JobState::ActionRequired, ReasonCode::PartialMissing)),
            Some(l) if l < row.durable_bytes => out.new = Some((JobState::ActionRequired, ReasonCode::PartialModified)),
            _ => {}
        }
    }
    out
}
