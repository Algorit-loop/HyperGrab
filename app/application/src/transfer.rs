//! Adaptive single-stream & parallel transfer coordinator (Phase 2 — spec §4.1, §4.2, §6.2).
//!
//! - Uses a dedicated [`TransportSession`] per job run (no TCP/H2/H3 connection sharing across jobs).
//! - Starts with 1 useful open-ended request (`Range: bytes=<offset>-`), so small or non-range
//!   downloads finish in a single round-trip with zero probe overhead.
//! - When the server confirms `206` + strong validator (`ETag` or strong `Last-Modified`) and known
//!   length, activates [`ExtentScheduler`] (dynamic chunks + work stealing) and
//!   [`ConcurrencyController`] (Spec 1.3 / ADR 0007: starts 8 streams, first probe x4, then x2,
//!   0.5 s windows, 10% gain threshold, cap 32/origin, 429/5xx backoff and disk/memory pressure
//!   step-down).
//! - Enforces global 128 MiB buffer pool, global/per-origin request ceilings, and optional
//!   global speed-limit pacing (R21) via [`GlobalController`].

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures_util::StreamExt;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use url::Url;

use hg_core::adaptive::{ConcurrencyController, GoodputMeter};
use hg_core::recovery::{RetryDecision, RetryState};
use hg_core::resource::{compare_identity, IdentityMatch};
use hg_core::scheduler::ExtentScheduler;
use hg_core::{IntervalSet, JobState, Lease, ReasonCode};
use hg_persistence::ExtentRow;
use hg_platform_windows::NetworkStatus;
use hg_storage::{PartFile, StorageError, StorageErrorKind};
use hg_transport_contract::{
    open_session, AuthMaterial, ByteStream, Capabilities, ErrorClass, OpenRequest, OpenedTransfer, Protocol,
    ResourceDescriptor, ResourceIdentity, TransportAdapter, TransportError, TransportSession,
};

use crate::limiter::{BufferPermit, GlobalController, RequestPermit};
use crate::partial::{self, PartialProblem};
use crate::types::{JobId, VerifyLabel};
use crate::writer::{FlushBatch, Writer};
use crate::EngineConfig;

#[derive(Debug, Clone)]
pub(crate) struct ResolvedInfo {
    pub final_url: Url,
    pub size: Option<u64>,
    pub identity: ResourceIdentity,
    pub strong: bool,
    pub content_type: Option<String>,
    pub content_disposition: Option<String>,
    pub capabilities: Capabilities,
    pub protocol: String,
}

impl ResolvedInfo {
    fn from_descriptor(d: &ResourceDescriptor) -> Self {
        Self {
            final_url: d.final_url.clone(),
            size: d.size,
            identity: d.identity.clone(),
            strong: d.strong_validator().is_some(),
            content_type: d.content_type.clone(),
            content_disposition: d.content_disposition.clone(),
            capabilities: d.capabilities,
            protocol: d.protocol.as_str().to_string(),
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct ResolvedAck {
    pub staging_path: PathBuf,
}

#[derive(Debug, Clone)]
pub(crate) struct FinalizePlan {
    pub target_dir: PathBuf,
    pub target_name: String,
    /// Lower-cased names reserved by other jobs in the same directory.
    pub reserved: HashSet<String>,
}

#[derive(Debug)]
pub(crate) enum Outcome {
    Completed { final_path: PathBuf, sha256: Option<String>, label: VerifyLabel },
    /// Stopped on request (pause/cancel/network loss/shutdown) after flushing.
    Stopped,
    Failed { state: JobState, reason: ReasonCode, message: String },
    /// Transport failure while the OS reports no network.
    NetworkDown,
    /// Long `Retry-After` (> 30 s): release active slot and park timer in Supervisor (§4.3).
    LongRetryWait { delay: Duration, reason: ReasonCode, message: String },
}

pub(crate) enum TransferMsg {
    State { lease: Lease, job_id: JobId, state: JobState, reason: ReasonCode },
    Resolved { lease: Lease, job_id: JobId, info: ResolvedInfo, reply: oneshot::Sender<Option<ResolvedAck>> },
    Checkpoint {
        lease: Lease,
        job_id: JobId,
        extents: Vec<ExtentRow>,
        durable: u64,
        identity: String,
        reply: oneshot::Sender<bool>,
    },
    Progress {
        lease: Lease,
        job_id: JobId,
        received: u64,
        written: u64,
        durable: u64,
        total: Option<u64>,
        speed: Option<f64>,
        eta: Option<u64>,
        active_streams: u32,
        protocol: Option<String>,
    },
    Retry { lease: Lease, job_id: JobId, attempt: u32, delay: Duration, reason: ReasonCode, message: String },
    ReadyToFinalize {
        lease: Lease,
        job_id: JobId,
        sha256: Option<String>,
        label: VerifyLabel,
        reply: oneshot::Sender<Option<FinalizePlan>>,
    },
    Finished { lease: Lease, job_id: JobId, outcome: Outcome },
}

pub(crate) struct TransferCtx {
    pub job_id: JobId,
    pub lease: Lease,
    pub url: Url,
    pub auth: Option<AuthMaterial>,
    pub adapter: Arc<dyn TransportAdapter>,
    pub staging: PathBuf,
    pub target_dir: PathBuf,
    pub stored: ResourceIdentity,
    pub stored_strong: bool,
    pub expected_sha256: Option<String>,
    pub extents: Vec<ExtentRow>,
    pub last_identity: Option<String>,
    pub cfg: Arc<EngineConfig>,
    pub global: Arc<GlobalController>,
    pub net: watch::Receiver<NetworkStatus>,
    pub tx: mpsc::UnboundedSender<TransferMsg>,
    pub cancel: CancellationToken,
}

pub(crate) async fn run(ctx: TransferCtx) {
    let lease = ctx.lease;
    let job_id = ctx.job_id.clone();
    let tx = ctx.tx.clone();
    let global = ctx.global.clone();
    global.register_job(&job_id);
    let session = open_session(&ctx.adapter);
    let mut r = Runner::new(ctx, session.clone());
    let outcome = r.go().await;
    r.close_writer().await;
    session.close();
    global.unregister_job(&job_id);
    let _ = tx.send(TransferMsg::Finished { lease, job_id, outcome });
}

enum PumpEnd {
    Eof { bytes: u64 },
    Error(TransportError),
    Cancelled,
    Storage(StorageError),
    Stale,
}

enum Flow {
    Continue,
    Verify,
    Done(Outcome),
}

enum WorkerEv {
    Opened {
        worker: u64,
        expected_start: u64,
        body_offset: u64,
        desc: ResourceDescriptor,
        probed_h3: bool,
    },
    Data {
        worker: u64,
        offset: u64,
        data: Bytes,
        permit: BufferPermit,
    },
    Eof {
        worker: u64,
        rate: Option<f64>,
    },
    Error {
        worker: u64,
        err: TransportError,
        probed_h3: bool,
    },
}

struct ActiveWorker {
    cut: CancellationToken,
    join: JoinHandle<()>,
    /// The worker's current lease limit, shared with its pump so a stolen-from stream
    /// stops at the new limit instead of reading (and paying bandwidth for) bytes past it.
    limit: Arc<AtomicU64>,
}

struct Runner {
    ctx: TransferCtx,
    session: Arc<dyn TransportSession>,
    done: IntervalSet,
    durable: u64,
    unique_received: u64,
    total: Option<u64>,
    stored_size: Option<u64>,
    transfer_url: Url,
    retry: RetryState,
    writer: Option<Writer>,
    part: Option<PartFile>,
    meter: GoodputMeter,
    last_progress: Instant,
    last_ckpt: Instant,
    unflushed_bytes: u64,
    /// Background checkpoint in progress (parallel mode) and the bytes it covers.
    pending_flush: Option<FlushRx>,
    flush_covers: u64,
    cur_state: JobState,
    active_streams: u32,
    protocol_label: Option<String>,
}

fn failed(state: JobState, reason: ReasonCode, message: impl Into<String>) -> Outcome {
    Outcome::Failed { state, reason, message: message.into() }
}

fn storage_outcome(e: &StorageError) -> Outcome {
    let reason = match e.kind {
        StorageErrorKind::DiskFull => ReasonCode::DiskFull,
        StorageErrorKind::AccessDenied => ReasonCode::PermissionDenied,
        _ => ReasonCode::StorageError,
    };
    failed(JobState::Failed, reason, e.message.clone())
}

impl Runner {
    fn new(ctx: TransferCtx, session: Arc<dyn TransportSession>) -> Self {
        let now = Instant::now();
        let stored_size = ctx.stored.size;
        let transfer_url = ctx.url.clone();
        Self {
            meter: GoodputMeter::new(Duration::from_millis(500), now, 0),
            ctx,
            session,
            done: IntervalSet::new(),
            durable: 0,
            unique_received: 0,
            total: None,
            stored_size,
            transfer_url,
            retry: RetryState::default(),
            writer: None,
            part: None,
            last_progress: now,
            last_ckpt: now,
            unflushed_bytes: 0,
            pending_flush: None,
            flush_covers: 0,
            cur_state: JobState::Analyzing,
            active_streams: 0,
            protocol_label: None,
        }
    }

    fn send(&self, m: TransferMsg) {
        let _ = self.ctx.tx.send(m);
    }

    fn state(&mut self, state: JobState, reason: ReasonCode) {
        if self.cur_state == state {
            return;
        }
        self.cur_state = state;
        self.send(TransferMsg::State { lease: self.ctx.lease, job_id: self.ctx.job_id.clone(), state, reason });
    }

    fn progress(&mut self, force: bool) {
        let now = Instant::now();
        self.meter.observe(now, self.unique_received);
        if !force && now.duration_since(self.last_progress) < self.ctx.cfg.progress_interval {
            return;
        }
        self.last_progress = now;
        let remaining = self.total.map(|t| t.saturating_sub(self.unique_received));
        let written = self.writer.as_ref().map(|w| w.written()).unwrap_or(self.durable).max(self.durable);
        self.send(TransferMsg::Progress {
            lease: self.ctx.lease,
            job_id: self.ctx.job_id.clone(),
            received: self.unique_received.max(self.durable),
            written,
            durable: self.durable,
            total: self.total,
            speed: self.meter.rate(),
            eta: self.meter.eta(remaining),
            active_streams: self.active_streams,
            protocol: self.protocol_label.clone(),
        });
    }

    fn offline(&self) -> bool {
        *self.ctx.net.borrow() == NetworkStatus::Offline
    }

    fn if_range(&self) -> Option<String> {
        let id = &self.ctx.stored;
        if let Some(e) = id.etag.as_deref().filter(|e| hg_core::resource::is_strong_etag(e)) {
            return Some(e.to_string());
        }
        if self.ctx.stored_strong {
            return id.last_modified.clone();
        }
        None
    }

    async fn go(&mut self) -> Outcome {
        // 1. Reconstruct durable intervals + verify partial file on disk.
        let done = match partial::durable_intervals(&self.ctx.extents, self.stored_size) {
            Ok(s) => s,
            Err(m) => return failed(JobState::ActionRequired, ReasonCode::PartialModified, m),
        };
        let durable = done.total();
        if durable > 0 {
            let path = self.ctx.staging.clone();
            let last = self.ctx.last_identity.clone();
            let done_cl = done.clone();
            let r = tokio::task::spawn_blocking(move || partial::verify_partial(&path, &done_cl, last.as_deref()))
            .await
            .expect("verify task");
            match r {
                Ok(f) => self.part = Some(f),
                Err(PartialProblem::Missing) => {
                    return failed(JobState::ActionRequired, ReasonCode::PartialMissing, "partial file not found");
                }
                Err(PartialProblem::Modified(m)) => {
                    return failed(JobState::ActionRequired, ReasonCode::PartialModified, m);
                }
                Err(PartialProblem::Storage(e)) => return storage_outcome(&e),
            }
        }
        self.done = done;
        self.durable = durable;
        self.unique_received = durable;
        self.total = self.stored_size;
        self.meter = GoodputMeter::new(Duration::from_millis(500), Instant::now(), durable);

        // 2. Everything already durable (e.g. paused while verifying): verify directly.
        if durable > 0 && self.stored_size == Some(durable) && self.done.covers(durable) {
            return self.verify_and_finalize().await;
        }

        // 3. Initial probe + transfer open.
        loop {
            if self.ctx.cancel.is_cancelled() {
                return self.stop().await;
            }
            if self.cur_state == JobState::Retrying {
                self.state(JobState::Analyzing, ReasonCode::None);
            }
            let (first_start, first_end) = self.first_gap();
            let Some(req_permit) = self.ctx.global.acquire_request(&self.ctx.job_id, &self.ctx.url, &self.ctx.cancel).await else {
                return self.stop().await;
            };
            let req = OpenRequest {
                url: self.ctx.url.clone(),
                auth: self.ctx.auth.clone(),
                offset: first_start,
                end: first_end,
                if_range: if self.durable > 0 || first_start > 0 { self.if_range() } else { None },
                auth_scope: None,
                protocol: None,
            };
            let opened = tokio::select! {
                r = self.session.open(req, self.ctx.cancel.child_token()) => r,
                _ = self.ctx.cancel.cancelled() => Err(TransportError::cancelled()),
            };
            let opened = match opened {
                Ok(o) => o,
                Err(e) => {
                    drop(req_permit);
                    match self.handle_single_error(e).await {
                        Flow::Continue => continue,
                        Flow::Verify => return self.verify_and_finalize().await,
                        Flow::Done(o) => return o,
                    }
                }
            };
            let desc = opened.descriptor;
            self.protocol_label = Some(desc.protocol.as_str().to_string());
            self.transfer_url = desc.final_url.clone();

            if self.durable > 0 {
                // Resume validation: representation must match and Range must be honoured.
                match compare_identity(&self.ctx.stored, &desc.identity) {
                    IdentityMatch::Changed => {
                        drop(req_permit);
                        return self
                            .fail_io(failed(
                                JobState::ActionRequired,
                                ReasonCode::ResourceChanged,
                                "the resource changed on the server; partial data kept",
                            ))
                            .await;
                    }
                    IdentityMatch::Unknown => {
                        drop(req_permit);
                        return self
                            .fail_io(failed(
                                JobState::ActionRequired,
                                ReasonCode::ResumeNotSupported,
                                "cannot prove the resource is unchanged; restart required",
                            ))
                            .await;
                    }
                    IdentityMatch::Same if !self.ctx.stored_strong => {
                        drop(req_permit);
                        return self
                            .fail_io(failed(
                                JobState::ActionRequired,
                                ReasonCode::ResumeNotSupported,
                                "server provides no strong validator; restart required",
                            ))
                            .await;
                    }
                    IdentityMatch::Same => {}
                }
                if opened.body_offset != first_start {
                    drop(req_permit);
                    return self
                        .fail_io(failed(
                            JobState::ActionRequired,
                            ReasonCode::ResumeNotSupported,
                            "server does not support resuming (range ignored); partial data kept",
                        ))
                        .await;
                }
            } else {
                if opened.body_offset != 0 {
                    drop(req_permit);
                    return failed(JobState::ActionRequired, ReasonCode::ProtocolError, "unexpected body offset");
                }
                let want_sparse = desc.capabilities.parallelizable
                    && desc.size.unwrap_or(0) >= self.ctx.cfg.parallel_min_size;
                if let Some(o) = self.fresh_start(ResolvedInfo::from_descriptor(&desc), want_sparse).await {
                    drop(req_permit);
                    return o;
                }
            }

            if desc.size.is_some() {
                self.total = desc.size;
            }
            if let Err(e) = self.ensure_writer(desc.capabilities.parallelizable) {
                drop(req_permit);
                return storage_outcome(&e);
            }
            self.state(JobState::Downloading, ReasonCode::None);

            // Decide strategy: parallel adaptive vs single-stream.
            if let Some(total) = self.total.filter(|&t| desc.capabilities.parallelizable && t > 0) {
                let first_limit = first_end.unwrap_or(total);
                let alt_h3 = desc.alt_protocols.contains(&Protocol::Http3) && desc.protocol != Protocol::Http3;
                return self
                    .run_parallel(total, first_start, first_limit, opened.stream, req_permit, alt_h3)
                    .await;
            }

            // Single-stream fallback (non-range server, weak/missing validator, or unknown length).
            self.active_streams = 1;
            let pump_res = self.pump_single(first_start, opened.stream).await;
            drop(req_permit);
            self.active_streams = 0;
            match pump_res {
                PumpEnd::Eof { bytes } => match self.total {
                    Some(t) if self.unique_received < t => {
                        if bytes == 0 {
                            let e = TransportError::new(ErrorClass::ShortBody, "stream ended before the announced size");
                            match self.handle_single_error(e).await {
                                Flow::Continue => continue,
                                Flow::Verify => return self.verify_and_finalize().await,
                                Flow::Done(o) => return o,
                            }
                        }
                        let _ = self.checkpoint().await;
                        continue;
                    }
                    _ => {
                        if self.total.is_none() {
                            self.total = Some(self.unique_received);
                        }
                        return self.verify_and_finalize().await;
                    }
                },
                PumpEnd::Error(e) => match self.handle_single_error(e).await {
                    Flow::Continue => continue,
                    Flow::Verify => return self.verify_and_finalize().await,
                    Flow::Done(o) => return o,
                },
                PumpEnd::Cancelled => return self.stop().await,
                PumpEnd::Storage(e) => return storage_outcome(&e),
                PumpEnd::Stale => return Outcome::Stopped,
            }
        }
    }

    fn first_gap(&self) -> (u64, Option<u64>) {
        if self.durable == 0 {
            return (0, None);
        }
        if let Some(total) = self.stored_size {
            let gaps = self.done.gaps(total);
            if let Some(&(a, b)) = gaps.first() {
                let end = if b < total { Some(b) } else { None };
                return (a, end);
            }
            return (total, None);
        }
        (self.done.contiguous_prefix(), None)
    }

    // --------------------------------------------------------- parallel mode

    async fn run_parallel(
        &mut self,
        total: u64,
        first_start: u64,
        first_limit: u64,
        first_stream: ByteStream,
        first_permit: RequestPermit,
        mut h3_candidate: bool,
    ) -> Outcome {
        let mut sched = ExtentScheduler::new(total, &self.done, self.ctx.cfg.chunk.clone());
        // Register worker 0's already-open stream in the scheduler.
        let a0 = sched.next(0, None, true).expect("at least one gap exists");
        debug_assert_eq!((a0.start, a0.limit), (first_start, first_limit));

        let large = total >= self.ctx.cfg.parallel_min_size;
        let mut ctrl_cfg = self.ctx.cfg.controller.clone();
        ctrl_cfg.max_streams = self
            .ctx
            .global
            .stream_ceiling_for_job(&self.ctx.job_id, &self.transfer_url, self.ctx.cfg.per_job_max_requests);
        let mut ctrl = ConcurrencyController::new(ctrl_cfg, true, large, Instant::now());
        // ADR 0010 (IDM-style upfront split): cut the pending bytes into `initial_streams`
        // equal contiguous ranges right away; worker 0 keeps the first, workers 1..n-1 get
        // one each — long-running connections instead of 4 MiB pieces.
        if large {
            sched.split_upfront(0, ctrl.target());
        }

        let (ev_tx, mut ev_rx) = mpsc::channel::<WorkerEv>(EV_CHANNEL);
        let mut workers: HashMap<u64, ActiveWorker> = HashMap::new();
        let mut worker_rates: Vec<f64> = Vec::new();
        let mut next_worker_id = 1u64;
        let mut spawn_not_before: Option<Instant> = None;
        let mut h3_probing = false;

        // Launch worker 0 pumping its already-open stream.
        {
            let cut = self.ctx.cancel.child_token();
            let limit = Arc::new(AtomicU64::new(first_limit));
            let join = self.spawn_opened_worker(
                0,
                first_start,
                first_stream,
                first_permit,
                limit.clone(),
                cut.clone(),
                ev_tx.clone(),
            );
            workers.insert(0, ActiveWorker { cut, join, limit });
        }
        self.active_streams = workers.len() as u32;

        // If large file (`target >= 2`), immediately spawn additional initial stream(s) (spec §4.2 step 1).
        self.fill_workers(
            &mut sched,
            &ctrl,
            &mut workers,
            &mut next_worker_id,
            &worker_rates,
            spawn_not_before,
            &mut h3_candidate,
            &mut h3_probing,
            &ev_tx,
        );

        let mut tune_tick = tokio::time::interval(Duration::from_millis(250));
        tune_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        tune_tick.tick().await;

        loop {
            if sched.is_complete() && workers.is_empty() {
                return self.verify_and_finalize().await;
            }

            let sleep_retry = match spawn_not_before {
                Some(t) if workers.is_empty() => Some(t),
                _ => None,
            };

            tokio::select! {
                _ = self.ctx.cancel.cancelled() => {
                    Self::abort_all(&mut workers).await;
                    return self.stop().await;
                }
                r = recv_flush(&mut self.pending_flush) => {
                    // Background checkpoint finished (P6: fsync never blocks the receive loop).
                    self.pending_flush = None;
                    match self.apply_flush(r).await {
                        Ok(true) => {}
                        Ok(false) => {
                            Self::abort_all(&mut workers).await;
                            return Outcome::Stopped;
                        }
                        Err(e) => {
                            Self::abort_all(&mut workers).await;
                            return storage_outcome(&e);
                        }
                    }
                }
                _ = sleep_until_opt(sleep_retry) => {
                    spawn_not_before = None;
                    if self.cur_state == JobState::Retrying {
                        self.state(JobState::Downloading, ReasonCode::None);
                    }
                    self.fill_workers(
                        &mut sched,
                        &ctrl,
                        &mut workers,
                        &mut next_worker_id,
                        &worker_rates,
                        spawn_not_before,
                        &mut h3_candidate,
                        &mut h3_probing,
                        &ev_tx,
                    );
                }
                _ = tune_tick.tick() => {
                    let now = Instant::now();
                    self.meter.observe(now, self.unique_received);
                    let disk_pressured = self.writer.as_ref().map(|w| w.is_backpressured()).unwrap_or(false);
                    let mem_pressured = self.ctx.global.memory_pressure();
                    if disk_pressured || mem_pressured {
                        ctrl.on_pressure(now);
                    } else {
                        let ceiling = self.ctx.global.stream_ceiling_for_job(
                            &self.ctx.job_id,
                            &self.transfer_url,
                            self.ctx.cfg.per_job_max_requests,
                        );
                        let useful = sched.useful_workers().min(ceiling);
                        ctrl.on_tick(now, self.unique_received, useful);
                    }
                    // Relative stall / laggard (Spec 1.3, ADR 0007): cut at most one stream per
                    // tick and re-lease its remainder to a fresh connection.
                    if let Some(lag) = sched.laggard(now) {
                        if let Some(aw) = workers.remove(&lag) {
                            tracing::debug!(job = %self.ctx.job_id, worker = lag, "cutting slow/stalled stream");
                            aw.cut.cancel();
                            if let Some(w) = &self.writer {
                                w.seal_worker(lag).await;
                            }
                            sched.abort(lag);
                        }
                    }
                    if self.last_ckpt.elapsed() >= self.ctx.cfg.checkpoint_interval && self.unflushed_bytes > 0 {
                        if let Err(e) = self.start_checkpoint().await {
                            Self::abort_all(&mut workers).await;
                            return storage_outcome(&e);
                        }
                    }
                    if spawn_not_before.map(|t| now >= t).unwrap_or(false) {
                        spawn_not_before = None;
                    }
                    self.fill_workers(
                        &mut sched,
                        &ctrl,
                        &mut workers,
                        &mut next_worker_id,
                        &worker_rates,
                        spawn_not_before,
                        &mut h3_candidate,
                        &mut h3_probing,
                        &ev_tx,
                    );
                    self.active_streams = workers.len() as u32;
                    self.progress(false);
                }
                Some(ev) = ev_rx.recv() => {
                    match ev {
                        WorkerEv::Opened { worker, expected_start, body_offset, desc, probed_h3 } => {
                            if !workers.contains_key(&worker) {
                                continue;
                            }
                            if probed_h3 && desc.protocol == Protocol::Http3 {
                                h3_probing = false;
                                self.session.set_protocol(&self.transfer_url, Some(Protocol::Http3));
                            }
                            self.protocol_label = Some(desc.protocol.as_str().to_string());
                            // T05: verify representation consistency across every parallel worker!
                            let id_match = compare_identity(&self.ctx.stored, &desc.identity);
                            if id_match != IdentityMatch::Same || !desc.capabilities.random_access || body_offset != expected_start {
                                if let Some(aw) = workers.remove(&worker) {
                                    aw.cut.cancel();
                                    let _ = aw.join.await;
                                }
                                sched.abort(worker);
                                Self::abort_all(&mut workers).await;
                                let (reason, msg) = if id_match == IdentityMatch::Changed {
                                    (ReasonCode::ResourceChanged, "ETag/validator changed between parallel requests; partial data kept")
                                } else {
                                    (ReasonCode::ResumeNotSupported, "server ignored Range or lost strong validator mid-download")
                                };
                                return self.fail_io(failed(JobState::ActionRequired, reason, msg)).await;
                            }
                            if self.cur_state != JobState::Downloading {
                                self.state(JobState::Downloading, ReasonCode::None);
                            }
                        }
                        WorkerEv::Data { worker, offset, data, permit } => {
                            let Some(limit) = sched.limit(worker) else {
                                drop(permit);
                                if let Some(aw) = workers.get(&worker) {
                                    aw.cut.cancel();
                                }
                                continue;
                            };
                            if offset >= limit {
                                drop(permit);
                                sched.finish(worker);
                                if let Some(w) = &self.writer {
                                    w.seal_worker(worker).await;
                                }
                                if let Some(aw) = workers.remove(&worker) {
                                    aw.cut.cancel();
                                }
                                self.active_streams = workers.len() as u32;
                                self.fill_workers(
                                    &mut sched,
                                    &ctrl,
                                    &mut workers,
                                    &mut next_worker_id,
                                    &worker_rates,
                                    spawn_not_before,
                                    &mut h3_candidate,
                                    &mut h3_probing,
                                    &ev_tx,
                                );
                                continue;
                            }
                            let take = (limit - offset).min(data.len() as u64) as usize;
                            let slice = if take == data.len() { data } else { data.slice(..take) };
                            let w = self.writer.as_ref().expect("writer");
                            if let Err(e) = w.write(worker, offset, slice, Some(permit)).await {
                                Self::abort_all(&mut workers).await;
                                return storage_outcome(&e);
                            }
                            let new_off = offset + take as u64;
                            self.unique_received += take as u64;
                            self.unflushed_bytes += take as u64;
                            sched.progress(worker, new_off);
                            if new_off >= limit {
                                sched.finish(worker);
                                w.seal_worker(worker).await;
                                if let Some(aw) = workers.remove(&worker) {
                                    aw.cut.cancel();
                                }
                                self.active_streams = workers.len() as u32;
                                self.fill_workers(
                                    &mut sched,
                                    &ctrl,
                                    &mut workers,
                                    &mut next_worker_id,
                                    &worker_rates,
                                    spawn_not_before,
                                    &mut h3_candidate,
                                    &mut h3_probing,
                                    &ev_tx,
                                );
                            }
                            if self.last_ckpt.elapsed() >= self.ctx.cfg.checkpoint_interval
                                || self.unflushed_bytes >= self.ctx.cfg.checkpoint_bytes
                            {
                                if let Err(e) = self.start_checkpoint().await {
                                    Self::abort_all(&mut workers).await;
                                    return storage_outcome(&e);
                                }
                            }
                            self.progress(false);
                        }
                        WorkerEv::Eof { worker, rate } => {
                            if workers.remove(&worker).is_none() {
                                continue;
                            }
                            if let Some(r) = rate.filter(|r| r.is_finite() && *r > 0.0) {
                                worker_rates.push(r);
                                if worker_rates.len() > 16 {
                                    worker_rates.remove(0);
                                }
                            }
                            if let Some(w) = &self.writer {
                                w.seal_worker(worker).await;
                            }
                            sched.finish(worker);
                            self.active_streams = workers.len() as u32;
                            self.fill_workers(
                                &mut sched,
                                &ctrl,
                                &mut workers,
                                &mut next_worker_id,
                                &worker_rates,
                                spawn_not_before,
                                &mut h3_candidate,
                                &mut h3_probing,
                                &ev_tx,
                            );
                        }
                        WorkerEv::Error { worker, err, probed_h3 } => {
                            if workers.remove(&worker).is_none() {
                                continue;
                            }
                            if let Some(w) = &self.writer {
                                w.seal_worker(worker).await;
                            }
                            sched.abort(worker);
                            self.active_streams = workers.len() as u32;

                            if err.class == ErrorClass::Cancelled || self.ctx.cancel.is_cancelled() {
                                if self.ctx.cancel.is_cancelled() {
                                    Self::abort_all(&mut workers).await;
                                    return self.stop().await;
                                }
                                continue;
                            }

                            // Failed HTTP/3 probe: fall back cleanly to TCP without penalizing retry budget.
                            if probed_h3 {
                                h3_probing = false;
                                self.session.set_protocol(&self.transfer_url, None);
                                self.fill_workers(
                                    &mut sched,
                                    &ctrl,
                                    &mut workers,
                                    &mut next_worker_id,
                                    &worker_rates,
                                    spawn_not_before,
                                    &mut h3_candidate,
                                    &mut h3_probing,
                                    &ev_tx,
                                );
                                continue;
                            }

                            // Flush durable bytes before deciding on the error.
                            if self.unflushed_bytes > 0 {
                                match self.checkpoint().await {
                                    Ok(true) => {}
                                    Ok(false) => {
                                        Self::abort_all(&mut workers).await;
                                        return Outcome::Stopped;
                                    }
                                    Err(se) => {
                                        Self::abort_all(&mut workers).await;
                                        return storage_outcome(&se);
                                    }
                                }
                            }

                            match self.classify_parallel_error(&err, &mut ctrl, workers.is_empty()) {
                                ParallelErrAction::Terminal(o) => {
                                    Self::abort_all(&mut workers).await;
                                    return self.fail_io(o).await;
                                }
                                ParallelErrAction::NetworkDown => {
                                    Self::abort_all(&mut workers).await;
                                    self.finish_io().await;
                                    return Outcome::NetworkDown;
                                }
                                ParallelErrAction::LongWait { delay, reason, message } => {
                                    Self::abort_all(&mut workers).await;
                                    self.finish_io().await;
                                    return Outcome::LongRetryWait { delay, reason, message };
                                }
                                ParallelErrAction::RetryAfter(delay, reason) => {
                                    // Spec 1.3: a reset/timeout on one connection while others are
                                    // healthy says nothing about the server — re-lease its range to a
                                    // fresh connection at once (the retry budget still counts it).
                                    // Back off the whole job only for server-side signals or when
                                    // every connection failed.
                                    let isolated = !workers.is_empty()
                                        && matches!(err.class, ErrorClass::Network | ErrorClass::ShortBody | ErrorClass::Timeout);
                                    if isolated {
                                        self.fill_workers(
                                            &mut sched,
                                            &ctrl,
                                            &mut workers,
                                            &mut next_worker_id,
                                            &worker_rates,
                                            spawn_not_before,
                                            &mut h3_candidate,
                                            &mut h3_probing,
                                            &ev_tx,
                                        );
                                    } else {
                                        let until = Instant::now() + delay;
                                        spawn_not_before = Some(spawn_not_before.map_or(until, |p| p.max(until)));
                                        if workers.is_empty() {
                                            self.state(JobState::Retrying, reason);
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn fill_workers(
        &mut self,
        sched: &mut ExtentScheduler,
        ctrl: &ConcurrencyController,
        workers: &mut HashMap<u64, ActiveWorker>,
        next_id: &mut u64,
        worker_rates: &[f64],
        spawn_not_before: Option<Instant>,
        h3_candidate: &mut bool,
        h3_probing: &mut bool,
        ev_tx: &mpsc::Sender<WorkerEv>,
    ) {
        if self.ctx.cancel.is_cancelled() {
            return;
        }
        if let Some(until) = spawn_not_before {
            if Instant::now() < until {
                return;
            }
        }
        let ceiling = self.ctx.global.stream_ceiling_for_job(
            &self.ctx.job_id,
            &self.transfer_url,
            self.ctx.cfg.per_job_max_requests,
        );
        let desired = ctrl.effective(sched.useful_workers()).min(ceiling);
        let per_worker_rate = if !worker_rates.is_empty() {
            Some(worker_rates.iter().sum::<f64>() / worker_rates.len() as f64)
        } else {
            self.meter.rate().map(|g| g / (workers.len().max(1) as f64))
        };

        // ADR 0010: a big jump (8 -> 32) opens its connections slightly staggered.
        let burst = desired.saturating_sub(workers.len()) >= STAGGER_FROM;
        let mut spawned = 0u32;
        while workers.len() < desired {
            let wid = *next_id;
            let Some(assign) = sched.next(wid, per_worker_rate, false) else {
                break;
            };
            *next_id += 1;
            let probe_h3 = if *h3_candidate && !*h3_probing {
                *h3_candidate = false;
                *h3_probing = true;
                true
            } else {
                false
            };
            let cut = self.ctx.cancel.child_token();
            let limit = Arc::new(AtomicU64::new(assign.limit));
            let delay = if burst { SPAWN_STAGGER * spawned } else { Duration::ZERO };
            spawned += 1;
            let join = self.spawn_range_worker(
                assign.worker,
                assign.start,
                assign.limit,
                probe_h3,
                delay,
                limit.clone(),
                cut.clone(),
                ev_tx.clone(),
            );
            workers.insert(wid, ActiveWorker { cut, join, limit });
        }
        // Steals lower other workers' limits: publish them to their pumps.
        for (w, aw) in workers.iter() {
            if let Some(l) = sched.limit(*w) {
                aw.limit.store(l, Ordering::Release);
            }
        }
        self.active_streams = workers.len() as u32;
    }

    fn spawn_opened_worker(
        &self,
        worker: u64,
        start: u64,
        stream: ByteStream,
        permit: RequestPermit,
        limit: Arc<AtomicU64>,
        cut: CancellationToken,
        ev_tx: mpsc::Sender<WorkerEv>,
    ) -> JoinHandle<()> {
        let global = self.ctx.global.clone();
        let job_id = self.ctx.job_id.clone();
        let stall_timeout = self.ctx.cfg.stall_timeout;
        tokio::spawn(async move {
            let _req_permit = permit;
            pump_worker_stream(worker, start, stream, limit, global, job_id, stall_timeout, false, cut, ev_tx).await;
        })
    }

    fn spawn_range_worker(
        &self,
        worker: u64,
        start: u64,
        limit: u64,
        probe_h3: bool,
        delay: Duration,
        shared_limit: Arc<AtomicU64>,
        cut: CancellationToken,
        ev_tx: mpsc::Sender<WorkerEv>,
    ) -> JoinHandle<()> {
        let session = self.session.clone();
        let global = self.ctx.global.clone();
        let job_id = self.ctx.job_id.clone();
        let url = self.transfer_url.clone();
        let auth_scope = Some(self.ctx.url.clone());
        let auth = self.ctx.auth.clone();
        let if_range = self.if_range();
        let stall_timeout = self.ctx.cfg.stall_timeout;

        tokio::spawn(async move {
            if !delay.is_zero() {
                tokio::select! {
                    _ = tokio::time::sleep(delay) => {}
                    _ = cut.cancelled() => {
                        let _ = ev_tx.send(WorkerEv::Error { worker, err: TransportError::cancelled(), probed_h3: probe_h3 }).await;
                        return;
                    }
                }
            }
            let Some(req_permit) = global.acquire_request(&job_id, &url, &cut).await else {
                let _ = ev_tx.send(WorkerEv::Error { worker, err: TransportError::cancelled(), probed_h3: probe_h3 }).await;
                return;
            };
            let req = OpenRequest {
                url,
                auth,
                offset: start,
                end: Some(limit),
                if_range,
                auth_scope,
                protocol: if probe_h3 { Some(Protocol::Http3) } else { None },
            };
            let opened: Result<OpenedTransfer, TransportError> = tokio::select! {
                r = session.open(req, cut.child_token()) => r,
                _ = cut.cancelled() => Err(TransportError::cancelled()),
            };
            let opened = match opened {
                Ok(o) => o,
                Err(err) => {
                    drop(req_permit);
                    let _ = ev_tx.send(WorkerEv::Error { worker, err, probed_h3: probe_h3 }).await;
                    return;
                }
            };
            if ev_tx
                .send(WorkerEv::Opened {
                    worker,
                    expected_start: start,
                    body_offset: opened.body_offset,
                    desc: opened.descriptor,
                    probed_h3: probe_h3,
                })
                .await
                .is_err()
            {
                return;
            }
            pump_worker_stream(worker, start, opened.stream, shared_limit, global, job_id, stall_timeout, probe_h3, cut, ev_tx)
                .await;
            drop(req_permit);
        })
    }

    async fn abort_all(workers: &mut HashMap<u64, ActiveWorker>) {
        let handles: Vec<JoinHandle<()>> = workers
            .drain()
            .map(|(_, aw)| {
                aw.cut.cancel();
                aw.join
            })
            .collect();
        for h in handles {
            let _ = h.await;
        }
    }

    fn classify_parallel_error(
        &mut self,
        e: &TransportError,
        ctrl: &mut ConcurrencyController,
        all_stopped: bool,
    ) -> ParallelErrAction {
        use ErrorClass as C;
        let now = Instant::now();
        match &e.class {
            C::AuthRequired { .. } => {
                ParallelErrAction::Terminal(failed(JobState::ActionRequired, ReasonCode::AuthRequired, &e.message))
            }
            C::NotFound { .. } => {
                ParallelErrAction::Terminal(failed(JobState::Failed, ReasonCode::ResourceUnavailable, &e.message))
            }
            C::RangeNotSatisfiable { .. } => {
                ParallelErrAction::Terminal(failed(JobState::ActionRequired, ReasonCode::RangeNotSatisfiable, &e.message))
            }
            C::Tls => ParallelErrAction::Terminal(failed(JobState::Failed, ReasonCode::TlsError, &e.message)),
            C::RedirectLoop | C::TooManyRedirects => {
                ParallelErrAction::Terminal(failed(JobState::Failed, ReasonCode::RedirectLoop, &e.message))
            }
            C::RedirectBlocked => {
                ParallelErrAction::Terminal(failed(JobState::Failed, ReasonCode::RedirectBlocked, &e.message))
            }
            C::UnsupportedProtocol => {
                ParallelErrAction::Terminal(failed(JobState::Failed, ReasonCode::UnsupportedProtocol, &e.message))
            }
            C::ProtocolViolation => {
                ParallelErrAction::Terminal(failed(JobState::ActionRequired, ReasonCode::ProtocolError, &e.message))
            }
            C::InvalidUrl | C::Other => {
                ParallelErrAction::Terminal(failed(JobState::Failed, ReasonCode::ProtocolError, &e.message))
            }
            C::Cancelled => ParallelErrAction::RetryAfter(Duration::ZERO, ReasonCode::None),
            C::Network | C::Timeout | C::ServerTransient { .. } | C::RateLimited { .. } | C::ShortBody => {
                if e.class.may_be_offline() && self.offline() {
                    return ParallelErrAction::NetworkDown;
                }
                let retry_after = match &e.class {
                    C::RateLimited { retry_after } => {
                        self.ctx.global.on_origin_rate_limited(&self.transfer_url, *retry_after);
                        ctrl.on_rate_limited(now);
                        *retry_after
                    }
                    // Server overload signals step down; plain connection resets/timeouts
                    // only retry the unit (Spec 1.3: they say nothing about the right
                    // stream count and shrinking on every reset collapses lossy links).
                    C::ServerTransient { .. } => {
                        ctrl.on_pressure(now);
                        None
                    }
                    _ => None,
                };
                let reason = match &e.class {
                    C::RateLimited { .. } => ReasonCode::RateLimited,
                    C::ServerTransient { .. } => ReasonCode::ServerError,
                    C::Timeout => ReasonCode::Timeout,
                    _ => ReasonCode::NetworkError,
                };
                match self.retry.on_failure(&self.ctx.cfg.retry, retry_after) {
                    RetryDecision::Exhausted => {
                        ParallelErrAction::Terminal(failed(JobState::Failed, ReasonCode::RetryExhausted, &e.message))
                    }
                    RetryDecision::RetryAfter(delay) => {
                        self.send(TransferMsg::Retry {
                            lease: self.ctx.lease,
                            job_id: self.ctx.job_id.clone(),
                            attempt: self.retry.unit_failures,
                            delay,
                            reason,
                            message: e.message.clone(),
                        });
                        if delay > self.ctx.cfg.long_retry_threshold && (all_stopped || matches!(e.class, C::RateLimited { .. })) {
                            ParallelErrAction::LongWait { delay, reason, message: e.message.clone() }
                        } else {
                            ParallelErrAction::RetryAfter(delay, reason)
                        }
                    }
                }
            }
        }
    }

    // --------------------------------------------------- single-stream pump

    async fn fresh_start(&mut self, info: ResolvedInfo, sparse: bool) -> Option<Outcome> {
        let size = info.size;
        let strong = info.strong;
        let identity = info.identity.clone();
        let (tx, rx) = oneshot::channel();
        self.send(TransferMsg::Resolved { lease: self.ctx.lease, job_id: self.ctx.job_id.clone(), info, reply: tx });
        let Ok(Some(ack)) = rx.await else {
            return Some(Outcome::Stopped);
        };
        self.ctx.staging = ack.staging_path;
        self.ctx.stored = identity;
        self.ctx.stored_strong = strong;
        self.stored_size = size;
        self.total = size;
        // Disk space (R09): stop before writing if it cannot fit.
        if let Some(sz) = size {
            let dir = self.ctx.target_dir.clone();
            let cfg = self.ctx.cfg.clone();
            let free = tokio::task::spawn_blocking(move || cfg.free_space(&dir)).await.expect("free space task");
            if let Some(free) = free {
                if free < sz {
                    return Some(failed(
                        JobState::Failed,
                        ReasonCode::DiskFull,
                        format!("not enough free space: need {sz} bytes, {free} available"),
                    ));
                }
            }
        }
        self.close_writer().await;
        self.part = None;
        let path = self.ctx.staging.clone();
        let r = tokio::task::spawn_blocking(move || match PartFile::create_new(&path, sparse) {
            Ok(f) => Ok(f),
            Err(e) if e.kind == StorageErrorKind::AlreadyExists => {
                let f = PartFile::open_existing(&path)?;
                f.set_len(0)?;
                if sparse {
                    let _ = hg_storage::win::set_sparse(f.file());
                }
                Ok(f)
            }
            Err(e) => Err(e),
        })
        .await
        .expect("create part task");
        match r {
            Ok(f) => {
                self.part = Some(f);
                self.done = IntervalSet::new();
                self.durable = 0;
                self.unique_received = 0;
                None
            }
            Err(e) => Some(storage_outcome(&e)),
        }
    }

    fn ensure_writer(&mut self, sparse: bool) -> Result<(), StorageError> {
        if self.writer.is_none() {
            let part = self
                .part
                .take()
                .ok_or_else(|| StorageError::new(StorageErrorKind::Other, "partial file not prepared"))?;
            if sparse {
                let _ = hg_storage::win::set_sparse(part.file());
            }
            self.writer = Some(Writer::spawn(
                part,
                self.durable,
                self.ctx.cfg.writer_queue,
                self.ctx.cfg.max_extent_len,
                self.ctx.cfg.write_fault,
            ));
        }
        Ok(())
    }

    async fn pump_single(&mut self, start_offset: u64, mut stream: ByteStream) -> PumpEnd {
        let mut got = 0u64;
        let mut pos = start_offset;
        loop {
            let next = tokio::select! {
                _ = self.ctx.cancel.cancelled() => return PumpEnd::Cancelled,
                r = tokio::time::timeout(self.ctx.cfg.stall_timeout, stream.next()) => r,
            };
            match next {
                Err(_) => {
                    return PumpEnd::Error(TransportError::new(
                        ErrorClass::Timeout,
                        format!("no data received for {}s", self.ctx.cfg.stall_timeout.as_secs()),
                    ))
                }
                Ok(None) => return PumpEnd::Eof { bytes: got },
                Ok(Some(Err(e))) => {
                    if e.class == ErrorClass::Cancelled || self.ctx.cancel.is_cancelled() {
                        return PumpEnd::Cancelled;
                    }
                    return PumpEnd::Error(e);
                }
                Ok(Some(Ok(first))) => {
                    if first.is_empty() {
                        continue;
                    }
                    let (bytes, pending_end) = coalesce(first, &mut stream);
                    let n = bytes.len() as u64;
                    if let Some(t) = self.total {
                        if pos + n > t {
                            return PumpEnd::Error(TransportError::new(
                                ErrorClass::ProtocolViolation,
                                "server sent more data than announced",
                            ));
                        }
                    }
                    let Some(permit) = self.ctx.global.acquire_buffer(bytes.len(), &self.ctx.cancel).await else {
                        return PumpEnd::Cancelled;
                    };
                    if !self.ctx.global.consume_bandwidth(&self.ctx.job_id, bytes.len(), &self.ctx.cancel).await {
                        return PumpEnd::Cancelled;
                    }
                    let w = self.writer.as_ref().expect("writer");
                    if let Err(e) = w.write(0, pos, bytes, Some(permit)).await {
                        return PumpEnd::Storage(e);
                    }
                    pos += n;
                    self.unique_received += n;
                    self.unflushed_bytes += n;
                    got += n;
                    let due = self.last_ckpt.elapsed() >= self.ctx.cfg.checkpoint_interval
                        || self.unflushed_bytes >= self.ctx.cfg.checkpoint_bytes;
                    if due {
                        // Background checkpoint (Spec 1.3): collect a finished one, else start one.
                        let finished = match self.pending_flush.as_mut().map(|rx| rx.try_recv()) {
                            Some(Ok(r)) => Some(r),
                            Some(Err(oneshot::error::TryRecvError::Closed)) => {
                                Some(Err(StorageError::new(StorageErrorKind::Other, "writer stopped")))
                            }
                            Some(Err(oneshot::error::TryRecvError::Empty)) | None => None,
                        };
                        if let Some(r) = finished {
                            self.pending_flush = None;
                            match self.apply_flush(r).await {
                                Ok(true) => {}
                                Ok(false) => return PumpEnd::Stale,
                                Err(e) => return PumpEnd::Storage(e),
                            }
                        }
                        if self.pending_flush.is_none() {
                            if let Err(e) = self.start_checkpoint().await {
                                return PumpEnd::Storage(e);
                            }
                        }
                    }
                    self.progress(false);
                    match pending_end {
                        None => {}
                        Some(None) => return PumpEnd::Eof { bytes: got },
                        Some(Some(e)) => {
                            if e.class == ErrorClass::Cancelled || self.ctx.cancel.is_cancelled() {
                                return PumpEnd::Cancelled;
                            }
                            return PumpEnd::Error(e);
                        }
                    }
                }
            }
        }
    }

    /// Start a checkpoint in the background (parallel hot path). The result arrives through
    /// `pending_flush` and is applied with [`Self::apply_flush`].
    async fn start_checkpoint(&mut self) -> Result<(), StorageError> {
        if self.pending_flush.is_some() {
            return Ok(());
        }
        self.last_ckpt = Instant::now();
        let Some(w) = &self.writer else { return Ok(()) };
        self.flush_covers = self.unflushed_bytes;
        self.pending_flush = Some(w.begin_flush().await?);
        Ok(())
    }

    /// Synchronous checkpoint: waits for a background one first, then flushes everything.
    async fn checkpoint(&mut self) -> Result<bool, StorageError> {
        if let Some(rx) = self.pending_flush.take() {
            let r = rx.await.unwrap_or_else(|_| Err(StorageError::new(StorageErrorKind::Other, "writer stopped")));
            if !self.apply_flush(r).await? {
                return Ok(false);
            }
        }
        self.last_ckpt = Instant::now();
        let Some(w) = &self.writer else { return Ok(true) };
        self.flush_covers = self.unflushed_bytes;
        let r = w.flush().await;
        self.apply_flush(r).await
    }

    /// Record a finished flush: extents -> DB checkpoint (the supervisor commits it).
    async fn apply_flush(&mut self, r: Result<Option<FlushBatch>, StorageError>) -> Result<bool, StorageError> {
        let covered = std::mem::take(&mut self.flush_covers);
        let Some(batch) = r? else {
            self.unflushed_bytes = self.unflushed_bytes.saturating_sub(covered);
            return Ok(true);
        };
        let mut rows = Vec::with_capacity(batch.extents.len());
        for fe in batch.extents {
            if let Err(e) = self.done.insert(fe.start, fe.end) {
                return Err(StorageError::new(StorageErrorKind::Other, format!("extent overlap: {e}")));
            }
            rows.push(ExtentRow {
                start: fe.start,
                end: fe.end,
                durable_offset: fe.end,
                digest: None,
                status: "durable".into(),
            });
        }
        let new_durable = self.done.total();
        let (tx, rx) = oneshot::channel();
        self.send(TransferMsg::Checkpoint {
            lease: self.ctx.lease,
            job_id: self.ctx.job_id.clone(),
            extents: rows,
            durable: new_durable,
            identity: batch.identity.encode(),
            reply: tx,
        });
        let ok = rx.await.unwrap_or(false);
        if ok {
            if new_durable > self.durable {
                self.retry.on_progress();
            }
            self.durable = new_durable;
            self.unflushed_bytes = self.unflushed_bytes.saturating_sub(covered);
            self.progress(true);
        }
        Ok(ok)
    }

    async fn finish_io(&mut self) {
        if self.writer.is_some() {
            if let Err(e) = self.checkpoint().await {
                tracing::warn!(job = %self.ctx.job_id, "final checkpoint failed: {e}");
            }
        }
        self.close_writer().await;
        self.part = None;
    }

    async fn close_writer(&mut self) {
        if let Some(w) = self.writer.take() {
            if let Some(f) = w.close().await {
                self.part = Some(f);
            }
        }
    }

    async fn stop(&mut self) -> Outcome {
        self.finish_io().await;
        Outcome::Stopped
    }

    async fn fail_io(&mut self, o: Outcome) -> Outcome {
        self.finish_io().await;
        o
    }

    async fn handle_single_error(&mut self, e: TransportError) -> Flow {
        use ErrorClass as C;
        if self.writer.is_some() {
            match self.checkpoint().await {
                Ok(true) => {}
                Ok(false) => return Flow::Done(Outcome::Stopped),
                Err(se) => return Flow::Done(storage_outcome(&se)),
            }
        }
        let fail = |state, reason, msg: &str| Flow::Done(failed(state, reason, msg.to_string()));
        match &e.class {
            C::Cancelled => Flow::Done(self.stop().await),
            C::AuthRequired { .. } => fail(JobState::ActionRequired, ReasonCode::AuthRequired, &e.message),
            C::NotFound { .. } => fail(JobState::Failed, ReasonCode::ResourceUnavailable, &e.message),
            C::RangeNotSatisfiable { total } => {
                let total = *total;
                if self.durable > 0 && total == Some(self.durable) && self.stored_size == Some(self.durable) {
                    return Flow::Verify;
                }
                if self.durable == 0 && total == Some(0) {
                    let info = ResolvedInfo {
                        final_url: self.ctx.url.clone(),
                        size: Some(0),
                        identity: ResourceIdentity { size: Some(0), etag: None, last_modified: None },
                        strong: false,
                        content_type: None,
                        content_disposition: None,
                        capabilities: Capabilities { known_size: true, ..Default::default() },
                        protocol: String::new(),
                    };
                    if let Some(o) = self.fresh_start(info, false).await {
                        return Flow::Done(o);
                    }
                    return Flow::Verify;
                }
                fail(JobState::ActionRequired, ReasonCode::RangeNotSatisfiable, &e.message)
            }
            C::Tls => fail(JobState::Failed, ReasonCode::TlsError, &e.message),
            C::RedirectLoop | C::TooManyRedirects => fail(JobState::Failed, ReasonCode::RedirectLoop, &e.message),
            C::RedirectBlocked => fail(JobState::Failed, ReasonCode::RedirectBlocked, &e.message),
            C::UnsupportedProtocol => fail(JobState::Failed, ReasonCode::UnsupportedProtocol, &e.message),
            C::ProtocolViolation => fail(JobState::ActionRequired, ReasonCode::ProtocolError, &e.message),
            C::InvalidUrl | C::Other => fail(JobState::Failed, ReasonCode::ProtocolError, &e.message),
            C::Network | C::Timeout | C::ServerTransient { .. } | C::RateLimited { .. } | C::ShortBody => {
                if e.class.may_be_offline() && self.offline() {
                    self.finish_io().await;
                    return Flow::Done(Outcome::NetworkDown);
                }
                let retry_after = match &e.class {
                    C::RateLimited { retry_after } => {
                        self.ctx.global.on_origin_rate_limited(&self.transfer_url, *retry_after);
                        *retry_after
                    }
                    _ => None,
                };
                let reason = match &e.class {
                    C::RateLimited { .. } => ReasonCode::RateLimited,
                    C::ServerTransient { .. } => ReasonCode::ServerError,
                    C::Timeout => ReasonCode::Timeout,
                    _ => ReasonCode::NetworkError,
                };
                match self.retry.on_failure(&self.ctx.cfg.retry, retry_after) {
                    RetryDecision::Exhausted => {
                        self.finish_io().await;
                        fail(JobState::Failed, ReasonCode::RetryExhausted, &e.message)
                    }
                    RetryDecision::RetryAfter(delay) => {
                        self.send(TransferMsg::Retry {
                            lease: self.ctx.lease,
                            job_id: self.ctx.job_id.clone(),
                            attempt: self.retry.unit_failures,
                            delay,
                            reason,
                            message: e.message.clone(),
                        });
                        if delay > self.ctx.cfg.long_retry_threshold {
                            self.finish_io().await;
                            return Flow::Done(Outcome::LongRetryWait { delay, reason, message: e.message });
                        }
                        self.state(JobState::Retrying, reason);
                        tokio::select! {
                            _ = tokio::time::sleep(delay) => Flow::Continue,
                            _ = self.ctx.cancel.cancelled() => Flow::Done(self.stop().await),
                        }
                    }
                }
            }
        }
    }

    async fn verify_and_finalize(&mut self) -> Outcome {
        self.active_streams = 0;
        if self.writer.is_some() {
            match self.checkpoint().await {
                Ok(true) => {}
                Ok(false) => return Outcome::Stopped,
                Err(e) => return storage_outcome(&e),
            }
        }
        self.close_writer().await;
        let Some(file) = self.part.take() else {
            return failed(JobState::ActionRequired, ReasonCode::PartialMissing, "partial file not available");
        };
        if self.ctx.cancel.is_cancelled() {
            return Outcome::Stopped;
        }
        self.state(JobState::Verifying, ReasonCode::None);
        let total = self.total.unwrap_or(self.unique_received);
        if self.durable != total || !self.done.covers(total) {
            return failed(
                JobState::ActionRequired,
                ReasonCode::PartialModified,
                format!("coverage incomplete: {} of {} bytes durable (gaps present)", self.durable, total),
            );
        }
        let want_sha = self.ctx.expected_sha256.is_some();
        let cancel = self.ctx.cancel.clone();
        let r = tokio::task::spawn_blocking(move || {
            let len = file.len()?;
            if len < total {
                return Err(StorageError::new(StorageErrorKind::Other, "partial file shorter than expected"));
            }
            if len > total {
                file.set_len(total)?;
            }
            // ADR 0006: only read back the whole file for SHA-256 when the user supplied `expected_sha256`.
            let sha = if want_sha {
                match partial::sha256_cancellable(&file, total, &cancel)? {
                    Some(s) => Some(Some(s)),
                    None => None,
                }
            } else {
                Some(None)
            };
            Ok((file, sha))
        })
        .await
        .expect("verify task");
        let (file, sha_opt) = match r {
            Ok(v) => v,
            Err(e) => return storage_outcome(&e),
        };
        let Some(sha) = sha_opt else {
            return Outcome::Stopped;
        };
        let label = match (&self.ctx.expected_sha256, &sha) {
            (Some(exp), Some(actual)) if !exp.eq_ignore_ascii_case(actual) => {
                return failed(
                    JobState::ActionRequired,
                    ReasonCode::ChecksumMismatch,
                    "SHA-256 does not match the expected checksum; file not published",
                );
            }
            (Some(_), Some(_)) => VerifyLabel::VerifiedChecksum,
            _ => VerifyLabel::TransferCompleteNoChecksum,
        };
        let (tx, rx) = oneshot::channel();
        self.send(TransferMsg::ReadyToFinalize {
            lease: self.ctx.lease,
            job_id: self.ctx.job_id.clone(),
            sha256: sha.clone(),
            label,
            reply: tx,
        });
        let Ok(Some(plan)) = rx.await else {
            return Outcome::Stopped;
        };
        drop(file);
        let staging = self.ctx.staging.clone();
        let r = tokio::task::spawn_blocking(move || {
            hg_storage::publish_no_replace(&staging, &plan.target_dir, &plan.target_name, &|c| {
                plan.reserved.contains(&c.to_lowercase())
            })
        })
        .await
        .expect("publish task");
        match r {
            Ok(final_path) => Outcome::Completed { final_path, sha256: sha, label },
            Err(e) => storage_outcome(&e),
        }
    }
}

enum ParallelErrAction {
    Terminal(Outcome),
    NetworkDown,
    LongWait { delay: Duration, reason: ReasonCode, message: String },
    RetryAfter(Duration, ReasonCode),
}

#[allow(clippy::too_many_arguments)]
async fn pump_worker_stream(
    worker: u64,
    start: u64,
    mut stream: ByteStream,
    limit: Arc<AtomicU64>,
    global: Arc<GlobalController>,
    job_id: String,
    stall_timeout: Duration,
    probed_h3: bool,
    cut: CancellationToken,
    ev_tx: mpsc::Sender<WorkerEv>,
) {
    let t0 = Instant::now();
    let mut pos = start;
    let mut got = 0u64;
    loop {
        let next = tokio::select! {
            _ = cut.cancelled() => return,
            r = tokio::time::timeout(stall_timeout, stream.next()) => r,
        };
        match next {
            Err(_) => {
                let err = TransportError::new(
                    ErrorClass::Timeout,
                    format!("worker stalled for {}s", stall_timeout.as_secs()),
                );
                let _ = ev_tx.send(WorkerEv::Error { worker, err, probed_h3 }).await;
                return;
            }
            Ok(None) => {
                let dt = t0.elapsed().as_secs_f64();
                let rate = (dt >= 0.05 && got > 0).then(|| got as f64 / dt);
                let _ = ev_tx.send(WorkerEv::Eof { worker, rate }).await;
                return;
            }
            Ok(Some(Err(err))) => {
                if err.class == ErrorClass::Cancelled || cut.is_cancelled() {
                    return;
                }
                let _ = ev_tx.send(WorkerEv::Error { worker, err, probed_h3 }).await;
                return;
            }
            Ok(Some(Ok(first))) => {
                if first.is_empty() {
                    continue;
                }
                // Coalesce frames that are already buffered (P: one writer command per
                // ~frame made the 32-deep writer queue look "backpressured" at high speed).
                let (mut bytes, mut pending_end) = coalesce(first, &mut stream);
                // Stop at the (possibly lowered) lease limit: bytes past it belong to
                // another worker and must not consume bandwidth or memory.
                let lim = limit.load(Ordering::Acquire);
                if pos >= lim {
                    return;
                }
                if pos + bytes.len() as u64 > lim {
                    bytes = bytes.slice(..(lim - pos) as usize);
                    pending_end = None;
                }
                let n = bytes.len();
                let Some(permit) = global.acquire_buffer(n, &cut).await else {
                    return;
                };
                if !global.consume_bandwidth(&job_id, n, &cut).await {
                    return;
                }
                if ev_tx
                    .send(WorkerEv::Data { worker, offset: pos, data: bytes, permit })
                    .await
                    .is_err()
                {
                    return;
                }
                pos += n as u64;
                got += n as u64;
                if pos >= limit.load(Ordering::Acquire) {
                    // Lease done (the main loop finishes it on this last Data).
                    return;
                }
                match pending_end {
                    None => {}
                    Some(None) => {
                        let dt = t0.elapsed().as_secs_f64();
                        let rate = (dt >= 0.05 && got > 0).then(|| got as f64 / dt);
                        let _ = ev_tx.send(WorkerEv::Eof { worker, rate }).await;
                        return;
                    }
                    Some(Some(err)) => {
                        if err.class == ErrorClass::Cancelled || cut.is_cancelled() {
                            return;
                        }
                        let _ = ev_tx.send(WorkerEv::Error { worker, err, probed_h3 }).await;
                        return;
                    }
                }
            }
        }
    }
}

/// Max bytes merged into one writer command.
/// ADR 0010: up to 1 MiB per write command (was 512 KiB).
const COALESCE_MAX: usize = 1024 * 1024;
/// ADR 0010: worker event channel depth (was 128), so 32 streams never block on it.
const EV_CHANNEL: usize = 256;
/// ADR 0010: when one fill spawns many connections at once (8 -> 32), open them this far
/// apart (24 x 10 ms < 300 ms) so a CDN/WAF does not see a burst.
const SPAWN_STAGGER: Duration = Duration::from_millis(10);
const STAGGER_FROM: usize = 8;

/// Append frames that are ready *now* (no waiting) to `first`, up to [`COALESCE_MAX`].
/// Returns the data and, if the stream ended/failed while draining, `Some(None)` (EOF) or
/// `Some(Some(err))` so the caller handles it after writing the data.
fn coalesce(first: Bytes, stream: &mut ByteStream) -> (Bytes, Option<Option<TransportError>>) {
    use futures_util::FutureExt;
    let mut buf: Option<bytes::BytesMut> = None;
    let mut end = None;
    let mut len = first.len();
    while len < COALESCE_MAX {
        match stream.next().now_or_never() {
            Some(Some(Ok(b))) => {
                if b.is_empty() {
                    continue;
                }
                let m = buf.get_or_insert_with(|| {
                    let mut m = bytes::BytesMut::with_capacity(COALESCE_MAX + 64 * 1024);
                    m.extend_from_slice(&first);
                    m
                });
                m.extend_from_slice(&b);
                len += b.len();
            }
            Some(Some(Err(e))) => {
                end = Some(Some(e));
                break;
            }
            Some(None) => {
                end = Some(None);
                break;
            }
            None => break,
        }
    }
    (buf.map(|m| m.freeze()).unwrap_or(first), end)
}

type FlushRx = oneshot::Receiver<Result<Option<FlushBatch>, StorageError>>;

async fn recv_flush(rx: &mut Option<FlushRx>) -> Result<Option<FlushBatch>, StorageError> {
    match rx {
        Some(r) => r.await.unwrap_or_else(|_| Err(StorageError::new(StorageErrorKind::Other, "writer stopped"))),
        None => std::future::pending().await,
    }
}

async fn sleep_until_opt(d: Option<Instant>) {
    match d {
        Some(d) => tokio::time::sleep_until(tokio::time::Instant::from_std(d)).await,
        None => std::future::pending().await,
    }
}
