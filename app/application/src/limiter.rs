//! Global resource controller (spec §4.2 step 6, §4.3, §7):
//! 1. Bounded transfer buffer pool (default 128 MiB across the whole app).
//! 2. Global (64) and per-origin (32, Spec 1.3) concurrent request ceilings + origin `Retry-After`.
//! 3. Optional global speed limit (R21) applied to the running download by a receive-side
//!    pacer. Only one job downloads at a time (R12), so it gets the whole bandwidth (R13).

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::CancellationToken;
use url::Url;


const BUFFER_QUANTUM: usize = 16 * 1024;

/// RAII token holding `bytes` of the global transfer memory budget until written to disk.
pub struct BufferPermit {
    _permit: OwnedSemaphorePermit,
    bytes: usize,
    in_use: Arc<AtomicU64>,
}

impl Drop for BufferPermit {
    fn drop(&mut self) {
        self.in_use.fetch_sub(self.bytes as u64, Ordering::Relaxed);
    }
}

/// RAII token for one active HTTP/transport request (global + per-origin).
pub struct RequestPermit {
    _global: OwnedSemaphorePermit,
    origin_key: String,
    origins: Arc<Mutex<HashMap<String, OriginState>>>,
}

impl Drop for RequestPermit {
    fn drop(&mut self) {
        let notify = {
            let mut map = self.origins.lock().unwrap();
            if let Some(st) = map.get_mut(&self.origin_key) {
                st.in_flight = st.in_flight.saturating_sub(1);
                Some(st.notify.clone())
            } else {
                None
            }
        };
        if let Some(n) = notify {
            n.notify_waiters();
        }
    }
}

struct OriginState {
    in_flight: usize,
    ceiling: usize,
    default_ceiling: usize,
    reduced_until: Option<Instant>,
    retry_after_until: Option<Instant>,
    active_jobs: HashSet<String>,
    notify: Arc<Notify>,
}

impl OriginState {
    fn new(default_ceiling: usize) -> Self {
        Self {
            in_flight: 0,
            ceiling: default_ceiling.max(1),
            default_ceiling: default_ceiling.max(1),
            reduced_until: None,
            retry_after_until: None,
            active_jobs: HashSet::new(),
            notify: Arc::new(Notify::new()),
        }
    }

    fn refresh(&mut self, now: Instant) {
        if let Some(until) = self.reduced_until {
            if now >= until && self.ceiling < self.default_ceiling {
                self.ceiling = (self.ceiling + 2).min(self.default_ceiling);
                if self.ceiling < self.default_ceiling {
                    self.reduced_until = Some(now + Duration::from_secs(10));
                } else {
                    self.reduced_until = None;
                }
            }
        }
    }
}

/// Receive-side pacer of one job. Virtual-time reservation: every byte gets its own
/// slot, so N parallel workers of the job share its rate (a shared token debt with a
/// capped sleep would let many-worker jobs exceed the limit).
struct JobPacer {
    rate_bps: Option<f64>,
    next_free: Instant,
}

/// Burst allowance of the pacer.
const PACER_BURST: Duration = Duration::from_millis(50);

pub struct GlobalController {
    // 1. Memory buffer budget
    mem_sem: Arc<Semaphore>,
    mem_total_permits: u32,
    mem_budget_bytes: usize,
    mem_in_use: Arc<AtomicU64>,
    // 2. Request concurrency
    global_req_sem: Arc<Semaphore>,
    global_max_requests: usize,
    per_origin_default: usize,
    origins: Arc<Mutex<HashMap<String, OriginState>>>,
    // 3. Speed-limit pacer
    speed_limit_bps: AtomicU64,
    pacers: Mutex<HashMap<String, JobPacer>>,
}

pub fn origin_key(url: &Url) -> String {
    let host = url.host_str().unwrap_or("");
    let port = url.port_or_known_default().unwrap_or(0);
    format!("{}://{}:{}", url.scheme(), host.to_ascii_lowercase(), port)
}

impl GlobalController {
    pub fn new(
        memory_budget_bytes: usize,
        global_max_requests: usize,
        per_origin_max_requests: usize,
        speed_limit_bps: u64,
    ) -> Arc<Self> {
        let budget = memory_budget_bytes.max(BUFFER_QUANTUM * 8);
        let permits = (budget / BUFFER_QUANTUM).clamp(8, Semaphore::MAX_PERMITS) as u32;
        Arc::new(Self {
            mem_sem: Arc::new(Semaphore::new(permits as usize)),
            mem_total_permits: permits,
            mem_budget_bytes: budget,
            mem_in_use: Arc::new(AtomicU64::new(0)),
            global_req_sem: Arc::new(Semaphore::new(global_max_requests.max(1))),
            global_max_requests: global_max_requests.max(1),
            per_origin_default: per_origin_max_requests.max(1),
            origins: Arc::new(Mutex::new(HashMap::new())),
            speed_limit_bps: AtomicU64::new(speed_limit_bps),
            pacers: Mutex::new(HashMap::new()),
        })
    }

    pub fn memory_budget_bytes(&self) -> usize {
        self.mem_budget_bytes
    }

    pub fn memory_in_use_bytes(&self) -> u64 {
        self.mem_in_use.load(Ordering::Relaxed)
    }

    /// True when >= 80% of the transfer buffer budget is currently queued/in-flight.
    pub fn memory_pressure(&self) -> bool {
        let avail = self.mem_sem.available_permits() as u64;
        let total = self.mem_total_permits as u64;
        avail * 5 <= total
    }

    /// Acquire transfer buffer budget for `bytes` (backpressures socket reads when full).
    pub async fn acquire_buffer(&self, bytes: usize, cancel: &CancellationToken) -> Option<BufferPermit> {
        let needed = bytes.div_ceil(BUFFER_QUANTUM).max(1) as u32;
        // Cap single-chunk request to half the pool so a huge frame cannot deadlock a small test budget.
        let want = needed.min((self.mem_total_permits / 2).max(1));
        let fut = self.mem_sem.clone().acquire_many_owned(want);
        let permit = tokio::select! {
            r = fut => r.ok()?,
            _ = cancel.cancelled() => return None,
        };
        self.mem_in_use.fetch_add(bytes as u64, Ordering::Relaxed);
        Some(BufferPermit { _permit: permit, bytes, in_use: self.mem_in_use.clone() })
    }

    // --------------------------------------------------------- job lifecycle

    pub fn register_job(&self, job_id: &str) {
        let mut p = self.pacers.lock().unwrap();
        p.entry(job_id.to_string()).or_insert(JobPacer { rate_bps: None, next_free: Instant::now() });
        Self::apply_limit(&mut p, self.speed_limit_bps.load(Ordering::Relaxed));
    }

    pub fn unregister_job(&self, job_id: &str) {
        {
            let mut map = self.origins.lock().unwrap();
            for st in map.values_mut() {
                if st.active_jobs.remove(job_id) {
                    st.notify.notify_waiters();
                }
            }
        }
        let mut p = self.pacers.lock().unwrap();
        p.remove(job_id);
        Self::apply_limit(&mut p, self.speed_limit_bps.load(Ordering::Relaxed));
    }

    pub fn active_job_count(&self) -> usize {
        self.pacers.lock().unwrap().len().max(1)
    }

    /// Fair per-job stream ceiling considering global and per-origin limits.
    pub fn stream_ceiling_for_job(&self, job_id: &str, url: &Url, per_job_max: usize) -> usize {
        let active_jobs = self.active_job_count();
        let global_share = (self.global_max_requests / active_jobs).max(1);
        let key = origin_key(url);
        let origin_cap = {
            let mut map = self.origins.lock().unwrap();
            let st = map.entry(key).or_insert_with(|| OriginState::new(self.per_origin_default));
            st.refresh(Instant::now());
            st.active_jobs.insert(job_id.to_string());
            st.ceiling
        };
        per_job_max.min(origin_cap).min(global_share.max(4).min(self.global_max_requests)).max(1)
    }

    // --------------------------------------------------- origin concurrency

    pub fn on_origin_rate_limited(&self, url: &Url, retry_after: Option<Duration>) {
        let key = origin_key(url);
        let now = Instant::now();
        let notify = {
            let mut map = self.origins.lock().unwrap();
            let st = map.entry(key).or_insert_with(|| OriginState::new(self.per_origin_default));
            st.ceiling = (st.ceiling / 2).max(1);
            let hold = retry_after.unwrap_or(Duration::from_secs(10)).max(Duration::from_secs(10));
            st.reduced_until = Some(now + hold);
            if let Some(ra) = retry_after.filter(|d| !d.is_zero()) {
                let until = now + ra;
                st.retry_after_until = Some(st.retry_after_until.map_or(until, |prev| prev.max(until)));
            }
            st.notify.clone()
        };
        notify.notify_waiters();
    }

    pub fn origin_ceiling(&self, url: &Url) -> usize {
        let key = origin_key(url);
        let mut map = self.origins.lock().unwrap();
        let st = map.entry(key).or_insert_with(|| OriginState::new(self.per_origin_default));
        st.refresh(Instant::now());
        st.ceiling
    }

    pub async fn acquire_request(&self, job_id: &str, url: &Url, cancel: &CancellationToken) -> Option<RequestPermit> {
        let key = origin_key(url);
        loop {
            let notify = {
                let mut map = self.origins.lock().unwrap();
                map.entry(key.clone())
                    .or_insert_with(|| OriginState::new(self.per_origin_default))
                    .notify
                    .clone()
            };
            let notified = notify.notified();
            let mut wait_until = None;
            {
                let mut map = self.origins.lock().unwrap();
                let st = map.entry(key.clone()).or_insert_with(|| OriginState::new(self.per_origin_default));
                let now = Instant::now();
                st.refresh(now);
                st.active_jobs.insert(job_id.to_string());
                if let Some(until) = st.retry_after_until {
                    if now < until {
                        wait_until = Some(until);
                    } else {
                        st.retry_after_until = None;
                    }
                }
                if wait_until.is_none() && st.in_flight < st.ceiling {
                    st.in_flight += 1;
                    break;
                }
            }
            if let Some(until) = wait_until {
                tokio::select! {
                    _ = tokio::time::sleep_until(tokio::time::Instant::from_std(until)) => {}
                    _ = cancel.cancelled() => return None,
                }
                continue;
            }
            tokio::select! {
                _ = notified => {}
                _ = cancel.cancelled() => return None,
            }
        }

        let fut = self.global_req_sem.clone().acquire_owned();
        let global = tokio::select! {
            r = fut => match r {
                Ok(p) => p,
                Err(_) => {
                    self.release_origin_slot(&key);
                    return None;
                }
            },
            _ = cancel.cancelled() => {
                self.release_origin_slot(&key);
                return None;
            }
        };
        Some(RequestPermit { _global: global, origin_key: key, origins: self.origins.clone() })
    }

    fn release_origin_slot(&self, key: &str) {
        let notify = {
            let mut map = self.origins.lock().unwrap();
            if let Some(st) = map.get_mut(key) {
                st.in_flight = st.in_flight.saturating_sub(1);
                Some(st.notify.clone())
            } else {
                None
            }
        };
        if let Some(n) = notify {
            n.notify_waiters();
        }
    }

    // ------------------------------------------------------ speed-limit pacer

    pub fn speed_limit(&self) -> u64 {
        self.speed_limit_bps.load(Ordering::Relaxed)
    }

    pub fn set_speed_limit(&self, bps: u64) {
        self.speed_limit_bps.store(bps, Ordering::Relaxed);
        let mut p = self.pacers.lock().unwrap();
        Self::apply_limit(&mut p, bps);
    }

    /// Pace `bytes` received by `job_id` against the global speed limit (no-op when
    /// unlimited). Returns `false` only if `cancel` fired while waiting.
    pub async fn consume_bandwidth(&self, job_id: &str, bytes: usize, cancel: &CancellationToken) -> bool {
        if bytes == 0 {
            return true;
        }
        let wait = {
            let mut p = self.pacers.lock().unwrap();
            let Some(b) = p.get_mut(job_id) else { return true };
            let Some(rate) = b.rate_bps.filter(|r| *r > 0.0) else { return true };
            let now = Instant::now();
            let earliest = now.checked_sub(PACER_BURST).unwrap_or(now);
            let start = b.next_free.max(earliest);
            b.next_free = start + Duration::from_secs_f64(bytes as f64 / rate);
            b.next_free.saturating_duration_since(now)
        };
        if wait <= Duration::from_millis(1) {
            return true;
        }
        tokio::select! {
            _ = tokio::time::sleep(wait) => true,
            _ = cancel.cancelled() => false,
        }
    }

    /// Split the limit over registered jobs (normally exactly one: R12).
    fn apply_limit(p: &mut HashMap<String, JobPacer>, cap_bps: u64) {
        let n = p.len().max(1) as f64;
        let now = Instant::now();
        for b in p.values_mut() {
            let new = (cap_bps > 0).then(|| (cap_bps as f64 / n).max(16_384.0));
            if let (Some(old), Some(rate)) = (b.rate_bps, new) {
                // Re-scale outstanding reservations to the new rate.
                let backlog = b.next_free.saturating_duration_since(now).as_secs_f64() * old;
                b.next_free = now + Duration::from_secs_f64((backlog / rate).min(2.0));
            } else {
                b.next_free = now;
            }
            b.rate_bps = new;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The global limit (R21) holds for a job no matter how many parallel workers it
    /// runs (the old shared-debt bucket leaked with many workers).
    #[tokio::test(flavor = "multi_thread")]
    async fn speed_limit_holds_with_many_workers() {
        let g = GlobalController::new(64 << 20, 64, 16, 4 << 20);
        g.register_job("a");
        let count = Arc::new(AtomicU64::new(0));
        let stop = CancellationToken::new();
        let mut tasks = vec![];
        for _ in 0..16 {
            let (g, c, stop) = (g.clone(), count.clone(), stop.clone());
            tasks.push(tokio::spawn(async move {
                while !stop.is_cancelled() {
                    if !g.consume_bandwidth("a", 32 * 1024, &stop).await {
                        break;
                    }
                    c.fetch_add(32 * 1024, Ordering::Relaxed);
                }
            }));
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
        count.store(0, Ordering::Relaxed);
        tokio::time::sleep(Duration::from_secs(3)).await;
        let rate = count.load(Ordering::Relaxed) as f64 / 3.0 / 1048576.0;
        stop.cancel();
        for t in tasks {
            let _ = t.await;
        }
        assert!((3.6..=4.4).contains(&rate), "{rate:.2} MiB/s vs 4 MiB/s limit");
        // Unlimited: no pacing at all.
        g.set_speed_limit(0);
        let t0 = Instant::now();
        for _ in 0..1000 {
            assert!(g.consume_bandwidth("a", 1 << 20, &CancellationToken::new()).await);
        }
        assert!(t0.elapsed() < Duration::from_millis(200));
    }

    #[tokio::test]
    async fn buffer_pool_enforces_backpressure() {
        let g = GlobalController::new(256 * 1024, 64, 16, 0);
        let c = CancellationToken::new();
        let p1 = g.acquire_buffer(128 * 1024, &c).await.unwrap();
        let p2 = g.acquire_buffer(128 * 1024, &c).await.unwrap();
        assert!(g.memory_pressure());
        assert_eq!(g.memory_in_use_bytes(), 256 * 1024);
        // Third 128 KiB acquisition blocks until a permit is dropped.
        let g2 = g.clone();
        let c2 = c.clone();
        let waiter = tokio::spawn(async move { g2.acquire_buffer(64 * 1024, &c2).await.is_some() });
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(!waiter.is_finished());
        drop(p1);
        assert!(waiter.await.unwrap());
        drop(p2);
        assert_eq!(g.memory_in_use_bytes(), 0);
    }

    #[tokio::test]
    async fn origin_limit_and_rate_limit_halving() {
        let g = GlobalController::new(8 << 20, 64, 4, 0);
        let u = Url::parse("https://cdn.example.com/a.bin").unwrap();
        let c = CancellationToken::new();
        assert_eq!(g.origin_ceiling(&u), 4);
        g.on_origin_rate_limited(&u, Some(Duration::from_millis(80)));
        assert_eq!(g.origin_ceiling(&u), 2, "429 halves origin ceiling");
        let _p1 = g.acquire_request("j1", &u, &c).await.unwrap();
        let _p2 = g.acquire_request("j1", &u, &c).await.unwrap();
        // 3rd concurrent request to same origin blocks because ceiling is now 2.
        let r3 = tokio::time::timeout(Duration::from_millis(40), g.acquire_request("j1", &u, &c)).await;
        assert!(r3.is_err());
    }
}
