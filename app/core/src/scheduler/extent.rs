//! Shared interval queue for parallel transfers (spec §4.2 step 4, §2.1 of the plan).
//!
//! - Workers lease half-open ranges `[start, limit)` from the unassigned set, lowest
//!   offset first (missing regions are prioritised).
//! - When nothing is unassigned, an idle worker may *steal* the upper half of the
//!   largest in-flight remainder: the victim's request is never modified, its limit is
//!   lowered and it stops (cuts its stream) when it reaches that offset.
//! - Near the end no redundant requests are created: stealing requires at least two
//!   minimum chunks of remaining work, and (once the victim's speed is known) that the
//!   victim would still need `steal_min_remaining` (D: 500 ms; 300 ms for a slow stream
//!   `< slow_stream_rate`) to finish alone, and never when the whole file is estimated to
//!   finish within `steal_min_file_remaining` (D: 500 ms) — ADR 0010, K3. A victim
//!   whose speed is not known yet is only cut while it still holds a large remainder
//!   (start of a download: all streams open at once, Spec 1.3 / ADR 0007).
//! - [`ExtentScheduler::split_upfront`] (ADR 0010, IDM-style): at the start of a parallel
//!   download the pending bytes are cut into `initial_streams` equal contiguous ranges.
//! - [`ExtentScheduler::laggard`] names a stream that is far slower than the others or
//!   stalled, so the transfer can cut it and re-lease its remainder.

use std::collections::BTreeMap;
use std::time::Instant;

use super::chunk::ChunkConfig;
use super::interval::IntervalSet;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Assignment {
    pub worker: u64,
    pub start: u64,
    pub limit: u64,
}

#[derive(Debug, Clone, Copy)]
struct Inflight {
    start: u64,
    cur: u64,
    limit: u64,
    /// First progress report (time, offset) — used to estimate this stream's speed.
    first: Option<(Instant, u64)>,
    rate: Option<f64>,
    /// Lease time and time of the last progress (relative stall detection).
    leased: Instant,
    last: Instant,
}

impl Inflight {
    fn new(start: u64, limit: u64) -> Self {
        let now = Instant::now();
        Self { start, cur: start, limit, first: None, rate: None, leased: now, last: now }
    }

    /// Estimated seconds to finish alone; `None` = speed unknown yet.
    fn eta_secs(&self) -> Option<f64> {
        let r = self.rate?;
        (r > 0.0).then(|| (self.limit - self.cur) as f64 / r)
    }
}

#[derive(Debug, Clone)]
pub struct ExtentScheduler {
    total: u64,
    cfg: ChunkConfig,
    unassigned: IntervalSet,
    inflight: BTreeMap<u64, Inflight>,
    /// Leases still to hand out at `upfront_size` (see [`Self::split_upfront`]).
    upfront: usize,
    upfront_size: u64,
}

impl ExtentScheduler {
    /// `done` = ranges already durable (resume); everything else is to be fetched.
    pub fn new(total: u64, done: &IntervalSet, cfg: ChunkConfig) -> Self {
        let mut unassigned = IntervalSet::new();
        for (a, b) in done.gaps(total) {
            unassigned.insert(a, b).expect("gaps never overlap");
        }
        Self { total, cfg, unassigned, inflight: BTreeMap::new(), upfront: 0, upfront_size: 0 }
    }

    pub fn total(&self) -> u64 {
        self.total
    }

    pub fn config(&self) -> &ChunkConfig {
        &self.cfg
    }

    /// Bytes not yet received (unassigned + in-flight remainders).
    pub fn pending(&self) -> u64 {
        self.unassigned.total() + self.inflight.values().map(|f| f.limit - f.cur).sum::<u64>()
    }

    pub fn is_complete(&self) -> bool {
        self.unassigned.is_empty() && self.inflight.is_empty()
    }

    pub fn inflight_count(&self) -> usize {
        self.inflight.len()
    }

    /// How many workers can usefully run (tail handling).
    pub fn useful_workers(&self) -> usize {
        let p = self.pending();
        if p == 0 {
            return 0;
        }
        (p.div_ceil(self.cfg.min.max(1)) as usize).max(1)
    }

    /// Lease the next range for `worker`. `goodput` = this worker's recent bytes/s.
    /// `whole_gap`: take the entire first gap (single-stream / first request).
    pub fn next(&mut self, worker: u64, goodput: Option<f64>, whole_gap: bool) -> Option<Assignment> {
        debug_assert!(!self.inflight.contains_key(&worker));
        let mut size = if whole_gap { u64::MAX } else { self.cfg.size_for(goodput) };
        if self.upfront > 0 && !whole_gap {
            size = self.upfront_size;
            self.upfront -= 1;
        }
        if let Some(&(a, b)) = self.unassigned.ranges().first() {
            let mut end = if size == u64::MAX { b } else { a.saturating_add(size).min(b) };
            // Don't leave a sliver smaller than the minimum chunk behind.
            if b - end < self.cfg.min {
                end = b;
            }
            self.unassigned.remove(a, end);
            self.inflight.insert(worker, Inflight::new(a, end));
            return Some(Assignment { worker, start: a, limit: end });
        }
        self.steal(worker, size)
    }

    /// Estimated seconds until the whole file is done at the current aggregate speed of
    /// the measured streams (`None` = no stream measured yet).
    fn file_eta_secs(&self) -> Option<f64> {
        let agg: f64 = self.inflight.values().filter_map(|f| f.rate).sum();
        (agg > 0.0).then(|| self.pending() as f64 / agg)
    }

    /// IDM-style upfront split (ADR 0010): the first request (`owner`) holds an open-ended
    /// lease; cut everything still pending into `n` equal, `align`-ed contiguous ranges —
    /// the owner keeps the first one, the next `n - 1` calls to [`Self::next`] each get one.
    pub fn split_upfront(&mut self, owner: u64, n: usize) {
        if n < 2 {
            return;
        }
        let Some(f) = self.inflight.get(&owner).copied() else {
            return;
        };
        let align = self.cfg.align.max(1);
        let size = self.pending().div_ceil(n as u64).div_ceil(align) * align;
        if size < self.cfg.min {
            return;
        }
        let new_limit = f.cur.saturating_add(size);
        if new_limit + self.cfg.min >= f.limit {
            return;
        }
        self.inflight.get_mut(&owner).unwrap().limit = new_limit;
        self.unassigned.insert(new_limit, f.limit).expect("owner's tail is free");
        self.upfront = n - 1;
        self.upfront_size = size;
    }

    fn steal(&mut self, worker: u64, size: u64) -> Option<Assignment> {
        let min = self.cfg.min;
        // ADR 0010: link already saturated / file about to finish -> no steal (K3).
        if let Some(t) = self.file_eta_secs() {
            if t < self.cfg.steal_min_file_remaining.as_secs_f64() {
                return None;
            }
        }
        let slow_rate = self.cfg.slow_stream_rate;
        let fast_secs = self.cfg.steal_min_remaining.as_secs_f64();
        let slow_secs = self.cfg.steal_min_remaining_slow.as_secs_f64();
        let min_secs_for = move |f: &Inflight| match f.rate {
            Some(r) if r < slow_rate => slow_secs,
            _ => fast_secs,
        };
        // Victim = the stream that would take longest to finish alone. Streams whose
        // speed is not measured yet (< ~200 ms of data) are not cut: on a fast link they
        // may be about to finish and cutting them only wastes in-flight bytes.
        // Unknown speed: only cut a large remainder (>= 2 initial chunks).
        let big = 2 * self.cfg.initial.max(min);
        let (&victim, f) = self
            .inflight
            .iter()
            .filter(|(_, f)| f.limit - f.cur >= 2 * min)
            .filter(|(_, f)| match f.eta_secs() {
                Some(t) => t >= min_secs_for(f),
                None => f.rate.is_none() && f.limit - f.cur >= big,
            })
            .max_by(|(_, a), (_, b)| {
                let ka = a.eta_secs().unwrap_or(f64::INFINITY);
                let kb = b.eta_secs().unwrap_or(f64::INFINITY);
                ka.partial_cmp(&kb).unwrap_or(std::cmp::Ordering::Equal).then((a.limit - a.cur).cmp(&(b.limit - b.cur)))
            })?;
        let remaining = f.limit - f.cur;
        let align = self.cfg.align.max(1);
        let mut split = f.cur + remaining / 2;
        split = (split / align) * align;
        if split <= f.cur || split >= f.limit {
            return None;
        }
        let old_limit = f.limit;
        self.inflight.get_mut(&victim).unwrap().limit = split;
        let mut end = if size == u64::MAX { old_limit } else { split.saturating_add(size).min(old_limit) };
        if old_limit - end < min {
            end = old_limit;
        }
        if end < old_limit {
            self.unassigned.insert(end, old_limit).expect("stolen tail is free");
        }
        self.inflight.insert(worker, Inflight::new(split, end));
        Some(Assignment { worker, start: split, limit: end })
    }

    /// Current limit of a worker's lease (may shrink when stolen from).
    pub fn limit(&self, worker: u64) -> Option<u64> {
        self.inflight.get(&worker).map(|f| f.limit)
    }

    /// Record bytes received by `worker` up to `cur` (exclusive).
    pub fn progress(&mut self, worker: u64, cur: u64) {
        self.progress_at(worker, cur, Instant::now());
    }

    /// `progress` with an explicit clock (tests).
    pub fn progress_at(&mut self, worker: u64, cur: u64, now: Instant) {
        if let Some(f) = self.inflight.get_mut(&worker) {
            debug_assert!(cur >= f.cur && cur <= f.limit);
            if cur > f.cur {
                f.last = now;
            }
            f.cur = cur.min(f.limit);
            match f.first {
                None => f.first = Some((now, f.cur)),
                Some((t0, c0)) => {
                    let dt = now.saturating_duration_since(t0).as_secs_f64();
                    if dt >= 0.2 {
                        f.rate = Some((f.cur - c0) as f64 / dt);
                    }
                }
            }
        }
    }

    /// Worker reached its limit.
    pub fn finish(&mut self, worker: u64) {
        if let Some(f) = self.inflight.remove(&worker) {
            if f.cur < f.limit {
                self.unassigned.insert(f.cur, f.limit).expect("released range is free");
            }
        }
    }

    /// Worker stopped early (error/cancel): the remainder becomes unassigned again.
    pub fn abort(&mut self, worker: u64) {
        self.finish(worker);
    }

    /// Unknown-length transfers end at EOF: drop everything past `end`.
    pub fn truncate_total(&mut self, end: u64) {
        self.total = end;
        self.unassigned.remove(end, u64::MAX);
        for f in self.inflight.values_mut() {
            f.limit = f.limit.min(end).max(f.cur);
        }
    }

    pub fn lease_start(&self, worker: u64) -> Option<u64> {
        self.inflight.get(&worker).map(|f| f.start)
    }

    /// A worker worth cutting (Spec 1.3 / ADR 0007): with at least 3 streams running, one
    /// that (a) has received nothing for `stall_after` while another stream progressed in
    /// that time, or (b) after `laggard_min_age` runs below `laggard_ratio` x the median
    /// stream speed and would still need more than `steal_min_remaining` to finish.
    /// Its remainder goes back to the unassigned set when the caller aborts it.
    pub fn laggard(&self, now: Instant) -> Option<u64> {
        if self.inflight.len() < 3 {
            return None;
        }
        let stall = self.cfg.stall_after;
        let recent = |f: &Inflight| now.saturating_duration_since(f.last) < stall;
        if self.inflight.values().any(recent) {
            let stalled = self
                .inflight
                .iter()
                .filter(|(_, f)| !recent(f) && now.saturating_duration_since(f.leased) >= stall)
                .max_by_key(|(_, f)| now.saturating_duration_since(f.last));
            if let Some((&w, _)) = stalled {
                return Some(w);
            }
        }
        let mut rates: Vec<f64> = self.inflight.values().filter_map(|f| f.rate).collect();
        if rates.len() < 3 {
            return None;
        }
        rates.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        let median = rates[rates.len() / 2];
        let min_age = self.cfg.laggard_min_age;
        let min_secs = self.cfg.steal_min_remaining.as_secs_f64();
        self.inflight
            .iter()
            .filter(|(_, f)| now.saturating_duration_since(f.leased) >= min_age)
            .filter(|(_, f)| f.rate.map(|r| r < median * self.cfg.laggard_ratio).unwrap_or(false))
            .filter(|(_, f)| f.eta_secs().map(|t| t > min_secs).unwrap_or(true))
            .min_by(|(_, a), (_, b)| a.rate.partial_cmp(&b.rate).unwrap_or(std::cmp::Ordering::Equal))
            .map(|(&w, _)| w)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIB: u64 = 1 << 20;

    fn cfg() -> ChunkConfig {
        ChunkConfig { initial: 4 * MIB, min: MIB / 2, max: 64 * MIB, align: 64 * 1024, ..Default::default() }
    }

    #[test]
    fn leases_cover_file_exactly_once() {
        let mut s = ExtentScheduler::new(20 * MIB + 7, &IntervalSet::new(), cfg());
        let mut got = IntervalSet::new();
        let mut w = 0;
        while let Some(a) = s.next(w, None, false) {
            got.insert(a.start, a.limit).unwrap();
            s.progress(w, a.limit);
            s.finish(w);
            w += 1;
        }
        assert!(s.is_complete());
        assert!(got.covers(20 * MIB + 7));
        assert_eq!(got.total(), 20 * MIB + 7);
    }

    #[test]
    fn steal_splits_largest_remaining_without_overlap() {
        let mut s = ExtentScheduler::new(100 * MIB, &IntervalSet::new(), cfg());
        let a = s.next(0, None, true).unwrap();
        assert_eq!((a.start, a.limit), (0, 100 * MIB));
        let t0 = Instant::now();
        s.progress_at(0, 0, t0);
        s.progress_at(0, 10 * MIB, t0 + std::time::Duration::from_secs(1));
        let b = s.next(1, None, false).unwrap();
        assert_eq!(b.start, 55 * MIB);
        assert_eq!(s.limit(0), Some(55 * MIB));
        assert_eq!(b.limit, 59 * MIB, "stealer gets one dynamic chunk");
        // The rest of the stolen half is unassigned for others.
        let c = s.next(2, None, false).unwrap();
        assert_eq!(c.start, 59 * MIB);
        // No overlaps between leases.
        let mut set = IntervalSet::new();
        set.insert(0, 55 * MIB).unwrap();
        set.insert(b.start, b.limit).unwrap();
        set.insert(c.start, c.limit).unwrap();
    }

    #[test]
    fn no_steal_from_a_stream_that_is_about_to_finish() {
        use std::time::Duration;
        let t0 = Instant::now();
        let mut s = ExtentScheduler::new(100 * MIB, &IntervalSet::new(), cfg());
        // Worker 0 holds 0..100 MiB and runs at 1 GB/s: ~0.1 s left after 1 s -> not worth cutting.
        s.next(0, None, true).unwrap();
        s.progress_at(0, 0, t0);
        s.progress_at(0, 90 * MIB, t0 + Duration::from_millis(900));
        assert_eq!(s.next(1, None, false), None, "fast victim with < 1 s left is not cut");
        // A slow victim (1 MiB/s, many seconds left) is split.
        let mut s = ExtentScheduler::new(100 * MIB, &IntervalSet::new(), cfg());
        s.next(0, None, true).unwrap();
        s.progress_at(0, 0, t0);
        s.progress_at(0, MIB, t0 + Duration::from_secs(1));
        assert!(s.next(1, None, false).is_some());
    }

    #[test]
    fn opens_wide_before_speed_is_known_but_not_on_small_remainders() {
        // Start of a download: worker 0 holds the whole file, nothing measured yet.
        let mut s = ExtentScheduler::new(100 * MIB, &IntervalSet::new(), cfg());
        s.next(0, None, true).unwrap();
        let mut n = 1;
        while n < 8 {
            assert!(s.next(n, None, false).is_some(), "worker {n} should get work at once");
            n += 1;
        }
        // Small remainder with unknown speed: not cut.
        let mut s = ExtentScheduler::new(6 * MIB, &IntervalSet::new(), cfg());
        s.next(0, None, true).unwrap();
        assert_eq!(s.next(1, None, false), None);
    }

    #[test]
    fn laggard_and_stall_detection() {
        use std::time::Duration;
        let t0 = Instant::now();
        let mut s = ExtentScheduler::new(400 * MIB, &IntervalSet::new(), cfg());
        let mut starts = vec![];
        for w in 0..4 {
            let a = s.next(w, Some(4e6), false).unwrap();
            starts.push(a.start);
            s.progress_at(w, a.start, t0);
        }
        // Workers 0..2 run at ~4 MiB/s, worker 3 at ~0.1 MiB/s.
        let t1 = t0 + Duration::from_secs(4);
        for w in 0..3u64 {
            s.progress_at(w, starts[w as usize] + 8 * MIB, t1);
        }
        s.progress_at(3, starts[3] + MIB / 4, t1);
        assert_eq!(s.laggard(t1), Some(3));
        // Too young to judge.
        assert_eq!(s.laggard(t0 + Duration::from_millis(100)), None);

        // Stalled worker: no data for > 5 s while others progress.
        let mut s = ExtentScheduler::new(400 * MIB, &IntervalSet::new(), cfg());
        for w in 0..3 {
            let a = s.next(w, Some(4e6), false).unwrap();
            starts[w as usize] = a.start;
        }
        let t2 = Instant::now() + Duration::from_secs(6);
        s.progress_at(0, starts[0] + MIB, t2);
        s.progress_at(1, starts[1] + MIB, t2);
        assert_eq!(s.laggard(t2), Some(2));
    }

    #[test]
    fn upfront_split_gives_equal_contiguous_ranges() {
        // ADR 0010: 128 MiB, 8 streams -> 8 x 16 MiB, worker 0 keeps the first one.
        let mut s = ExtentScheduler::new(128 * MIB, &IntervalSet::new(), cfg());
        s.next(0, None, true).unwrap();
        s.split_upfront(0, 8);
        assert_eq!(s.limit(0), Some(16 * MIB));
        let mut got = IntervalSet::new();
        got.insert(0, 16 * MIB).unwrap();
        for w in 1..8u64 {
            let a = s.next(w, None, false).unwrap();
            assert_eq!((a.start, a.limit), (w * 16 * MIB, (w + 1) * 16 * MIB), "worker {w}");
            got.insert(a.start, a.limit).unwrap();
        }
        assert!(got.covers(128 * MIB));
        // Back to dynamic chunks afterwards (here: stealing, nothing unassigned).
        assert_eq!(s.pending(), 128 * MIB);
        // Odd sizes: aligned, no overlap, no hole.
        let total = 100 * MIB + 12345;
        let mut s = ExtentScheduler::new(total, &IntervalSet::new(), cfg());
        s.next(0, None, true).unwrap();
        s.split_upfront(0, 8);
        let mut got = IntervalSet::new();
        got.insert(0, s.limit(0).unwrap()).unwrap();
        assert_eq!(s.limit(0).unwrap() % (64 * 1024), 0);
        for w in 1..8u64 {
            let a = s.next(w, None, false).unwrap();
            got.insert(a.start, a.limit).unwrap();
        }
        assert!(got.covers(total));
    }

    #[test]
    fn no_steal_when_the_whole_file_is_about_to_finish() {
        use std::time::Duration;
        // ADR 0010 / K3: worker 0 still needs 1.4 s alone (7 MiB at 5 MiB/s) but the file
        // as a whole ends in ~40 ms at the aggregate speed -> cutting only wastes bytes.
        let t0 = Instant::now();
        let setup = |cfg: ChunkConfig| {
            let mut s = ExtentScheduler::new(64 * MIB, &IntervalSet::new(), cfg);
            s.next(0, None, true).unwrap();
            s.split_upfront(0, 8);
            for w in 1..8u64 {
                s.next(w, None, false).unwrap();
            }
            for w in 0..8u64 {
                let st = s.lease_start(w).unwrap();
                s.progress_at(w, st, t0);
                let got = if w == 0 { MIB } else { 15 * MIB / 2 };
                s.progress_at(w, st + got, t0 + Duration::from_millis(200));
            }
            s
        };
        assert_eq!(setup(cfg()).next(8, None, false), None);
        // Same state without the whole-file guard would split worker 0.
        let no_guard = ChunkConfig { steal_min_file_remaining: Duration::ZERO, ..cfg() };
        assert!(setup(no_guard).next(8, None, false).is_some());
    }


    #[test]
    fn tail_does_not_create_redundant_requests() {
        let mut s = ExtentScheduler::new(MIB / 2 + 100, &IntervalSet::new(), cfg());
        let a = s.next(0, None, false).unwrap();
        assert_eq!(a.limit, MIB / 2 + 100);
        assert_eq!(s.next(1, None, false), None, "nothing worth stealing");
        assert_eq!(s.useful_workers(), 2);
    }

    #[test]
    fn abort_returns_remainder_and_resume_uses_gaps() {
        let done = IntervalSet::from_pieces([(0, 10 * MIB), (20 * MIB, 30 * MIB)], None).unwrap();
        let mut s = ExtentScheduler::new(40 * MIB, &done, cfg());
        assert_eq!(s.pending(), 20 * MIB);
        let a = s.next(0, None, false).unwrap();
        assert_eq!(a.start, 10 * MIB);
        s.progress(0, 11 * MIB);
        s.abort(0);
        assert_eq!(s.pending(), 19 * MIB);
        let b = s.next(1, None, true).unwrap();
        assert_eq!((b.start, b.limit), (11 * MIB, 20 * MIB));
    }

    #[test]
    fn randomized_no_overlap_no_hole() {
        use rand::{Rng, SeedableRng};
        let mut rng = rand::rngs::StdRng::seed_from_u64(3);
        for _ in 0..50 {
            let total = rng.random_range(1..200 * MIB);
            let mut s = ExtentScheduler::new(total, &IntervalSet::new(), cfg());
            let mut received = IntervalSet::new();
            let mut active: Vec<(u64, u64)> = vec![]; // (worker, cur)
            let mut next_w = 0;
            for _ in 0..10_000 {
                if s.is_complete() {
                    break;
                }
                if active.len() < 6 && rng.random_bool(0.3) {
                    if let Some(a) = s.next(next_w, Some(rng.random_range(1e5..5e7)), false) {
                        active.push((next_w, a.start));
                    }
                    next_w += 1;
                    continue;
                }
                if active.is_empty() {
                    if let Some(a) = s.next(next_w, None, false) {
                        active.push((next_w, a.start));
                    }
                    next_w += 1;
                    continue;
                }
                let i = rng.random_range(0..active.len());
                let (w, cur) = active[i];
                let limit = s.limit(w).unwrap();
                if rng.random_bool(0.05) {
                    s.abort(w);
                    active.remove(i);
                    continue;
                }
                let step = rng.random_range(1..4 * MIB).min(limit - cur);
                if step > 0 {
                    received.insert(cur, cur + step).expect("no byte fetched twice");
                }
                let n = cur + step;
                s.progress(w, n);
                if n >= limit {
                    s.finish(w);
                    active.remove(i);
                } else {
                    active[i].1 = n;
                }
            }
            assert!(s.is_complete());
            assert!(received.covers(total), "no hole");
        }
    }
}
