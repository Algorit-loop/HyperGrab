//! Per-job concurrency controller (spec §4.2 step 1 & 3, §7; Spec 1.3 / ADR 0007):
//! **start wide, then climb fast or prune**.
//!
//! - Large files that are safe to parallelise start with `initial_streams` (D: 8) right away;
//!   small files start with 1.
//! - Goodput is measured over a *window* (bytes delta / time) that starts `settle` after the
//!   last change, so new connections have time to ramp up and EWMA lag cannot fake a
//!   "no gain" verdict.
//! - The first probe jumps straight by `first_probe_factor` (D: x4, 8 -> 32); later probes
//!   double. If a probe improved goodput by >= `gain_threshold` it is kept (and the climb
//!   continues); otherwise step back to the previous level and hold, then re-probe after
//!   `reprobe_after`.
//! - Back off on 429 (halve + hold), sustained sharp drops, 5xx or disk/memory pressure.
//! - Only one parameter (the stream count) changes per measurement window.

use std::time::{Duration, Instant};

#[derive(Debug, Clone)]
pub struct ControllerConfig {
    pub max_streams: usize,
    /// Streams opened immediately for large, parallel-safe files.
    pub initial_streams: usize,
    /// Length of one measurement window.
    pub tuning_interval: Duration,
    /// Multiplier of the very first probe (later probes double).
    pub first_probe_factor: usize,
    /// Time after a change before the measurement window starts (connection ramp-up).
    pub settle: Duration,
    /// Minimum relative gain for a probe (doubling) to be kept.
    pub gain_threshold: f64,
    /// Hold after pressure / a sharp drop before probing again.
    pub cooldown: Duration,
    /// After settling on a plateau, re-probe upwards after this long.
    pub reprobe_after: Duration,
    /// After a rate-limit signal, do not increase for this long.
    pub rate_limit_hold: Duration,
}

impl Default for ControllerConfig {
    fn default() -> Self {
        Self {
            max_streams: 32,
            initial_streams: 8,
            tuning_interval: Duration::from_millis(500),
            first_probe_factor: 4,
            settle: Duration::from_millis(200),
            gain_threshold: 0.10,
            cooldown: Duration::from_secs(2),
            reprobe_after: Duration::from_secs(10),
            rate_limit_hold: Duration::from_secs(30),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Phase {
    /// Just increased from `from` (goodput then: `base`); evaluate after the next window.
    Probing { from: usize, base: f64 },
    /// Stable; may probe up after `until`, or step down if goodput drops sharply below `base`.
    Holding { until: Instant, base: Option<f64> },
}

#[derive(Debug, Clone)]
pub struct ConcurrencyController {
    cfg: ControllerConfig,
    target: usize,
    phase: Phase,
    /// Measurement starts at this instant (change time + settle).
    measure_from: Instant,
    /// Start of the current window: (time, cumulative unique bytes).
    mark: Option<(Instant, u64)>,
    ceiling: usize,
    no_increase_until: Option<Instant>,
    probed_once: bool,
}

impl ConcurrencyController {
    pub fn new(cfg: ControllerConfig, parallel_ok: bool, large: bool, now: Instant) -> Self {
        let ceiling = if parallel_ok { cfg.max_streams.max(1) } else { 1 };
        let target = if parallel_ok && large { cfg.initial_streams.clamp(1, ceiling) } else { 1 };
        Self {
            phase: Phase::Holding { until: now, base: None },
            measure_from: now + cfg.settle,
            cfg,
            target,
            mark: None,
            ceiling,
            no_increase_until: None,
            probed_once: false,
        }
    }

    pub fn target(&self) -> usize {
        self.target
    }

    /// Hard limit from outside (tail handling, per-origin budget...).
    pub fn effective(&self, useful: usize) -> usize {
        self.target.min(useful.max(1))
    }

    fn step_up(&mut self, useful: usize) -> usize {
        let f = if self.probed_once { 2 } else { self.cfg.first_probe_factor.max(2) };
        self.probed_once = true;
        self.target.saturating_mul(f).max(self.target + 1).min(self.ceiling).min(useful.max(self.target + 1))
    }

    /// Called every sample (D: 250 ms) with the cumulative unique bytes of the job.
    /// `useful` = how many workers could still get work (tail cap).
    /// Returns the (possibly new) target.
    pub fn on_tick(&mut self, now: Instant, bytes: u64, useful: usize) -> usize {
        if self.ceiling <= 1 || now < self.measure_from {
            return self.target;
        }
        let Some((t0, b0)) = self.mark else {
            self.mark = Some((now, bytes));
            return self.target;
        };
        let dt = now.saturating_duration_since(t0);
        if dt < self.cfg.tuning_interval {
            return self.target;
        }
        let goodput = bytes.saturating_sub(b0) as f64 / dt.as_secs_f64();
        // Next window starts now (unless a change below restarts it).
        self.mark = Some((now, bytes));

        let may_increase = self.no_increase_until.map(|t| now >= t).unwrap_or(true)
            && self.target < self.ceiling
            && useful > self.target;
        match self.phase {
            Phase::Probing { from, base } => {
                if goodput >= base * (1.0 + self.cfg.gain_threshold) {
                    // Worth it: keep climbing.
                    if may_increase {
                        { let to = self.step_up(useful); self.change(now, to, goodput); }
                    } else {
                        self.hold(now, self.cfg.reprobe_after, Some(goodput));
                    }
                } else {
                    // No significant gain: step back and hold (hysteresis).
                    self.set_target(now, from);
                    self.hold(now, self.cfg.reprobe_after, Some(base));
                }
            }
            Phase::Holding { until, base } => {
                if let Some(b) = base {
                    // Sustained sharp drop (>30%) while holding: step down by 1 (spec §4.2 step 3).
                    if self.target > 1 && b > 0.0 && goodput < b * 0.70 {
                        self.set_target(now, self.target - 1);
                        self.hold(now, self.cfg.cooldown, Some(goodput));
                        return self.target;
                    }
                }
                if now >= until && may_increase {
                    { let to = self.step_up(useful); self.change(now, to, goodput); }
                } else {
                    // Track the plateau level.
                    self.phase = Phase::Holding { until, base: Some(goodput) };
                }
            }
        }
        self.target
    }

    fn set_target(&mut self, now: Instant, to: usize) {
        self.target = to.max(1);
        self.measure_from = now + self.cfg.settle;
        self.mark = None;
    }

    fn change(&mut self, now: Instant, to: usize, base: f64) {
        self.phase = Phase::Probing { from: self.target, base };
        self.set_target(now, to);
    }

    fn hold(&mut self, now: Instant, d: Duration, base: Option<f64>) {
        self.phase = Phase::Holding { until: now + d, base };
    }

    /// 429/503: halve and don't increase for a while (never fight the server).
    pub fn on_rate_limited(&mut self, now: Instant) {
        self.set_target(now, self.target / 2);
        self.no_increase_until = Some(now + self.cfg.rate_limit_hold);
        self.hold(now, self.cfg.cooldown, None);
    }

    /// Server errors (5xx) or disk/memory backpressure: step down by one.
    pub fn on_pressure(&mut self, now: Instant) {
        self.set_target(now, self.target.saturating_sub(1));
        self.hold(now, self.cfg.cooldown, None);
    }

    /// Network context changed / resume: start over.
    pub fn reset(&mut self, now: Instant, large: bool) {
        let t = if self.ceiling > 1 && large { self.cfg.initial_streams.clamp(1, self.ceiling) } else { 1 };
        self.set_target(now, t);
        self.no_increase_until = None;
        self.hold(now, Duration::ZERO, None);
    }

    pub fn disable_parallel(&mut self) {
        self.ceiling = 1;
        self.target = 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Simulated server: each stream capped at `per`, link capped at `link`.
    fn goodput(n: usize, per: f64, link: f64) -> f64 {
        (n as f64 * per).min(link)
    }

    /// Returns the target history (one entry per 500 ms tick).
    fn run_cfg(cfg: ControllerConfig, per: f64, link: f64, secs: u64) -> Vec<usize> {
        let t0 = Instant::now();
        let mut c = ConcurrencyController::new(cfg, true, true, t0);
        let mut hist = vec![];
        let mut bytes = 0f64;
        for s in 1..=secs * 4 {
            bytes += goodput(c.target(), per, link) * 0.25;
            let now = t0 + Duration::from_millis(250 * s);
            hist.push(c.on_tick(now, bytes as u64, 1000));
        }
        hist
    }

    fn run(per: f64, link: f64, secs: u64) -> Vec<usize> {
        run_cfg(ControllerConfig::default(), per, link, secs)
    }

    #[test]
    fn starts_wide_for_large_files() {
        let c = ConcurrencyController::new(ControllerConfig::default(), true, true, Instant::now());
        assert_eq!(c.target(), 8);
        let c = ConcurrencyController::new(ControllerConfig::default(), true, false, Instant::now());
        assert_eq!(c.target(), 1);
    }

    #[test]
    fn per_connection_cap_reaches_ceiling_fast() {
        // 2 MB/s per stream, 1 Gbit/s link -> wants every stream it can get.
        let h = run(2e6, 125e6, 20);
        // 8 -> 32 after the first window (< 1 s).
        let first32 = h.iter().position(|&n| n == 32).expect("reaches 32");
        assert!(first32 <= 3, "too slow to climb: {h:?}");
        assert_eq!(*h.last().unwrap(), 32);
    }

    #[test]
    fn climbs_while_gain_then_settles_near_knee() {
        // 1 MB/s per stream, 12 MB/s link: 8 -> 32 gains 50% and is kept (more streams cost
        // little; the link is the limit). 4 MB/s link: 8 streams already saturate -> back to 8.
        let h = run(1e6, 12e6, 60);
        assert!(h[h.len() - 40..].iter().all(|&n| n >= 12), "must stay above the knee: {h:?}");
        let h = run(1e6, 4e6, 60);
        let tail = &h[h.len() - 80..];
        let at8 = tail.iter().filter(|&&n| n == 8).count();
        assert!(at8 * 10 >= tail.len() * 8, "plateau not at 8: {h:?}");
    }

    #[test]
    fn does_not_keep_useless_streams_when_link_saturated() {
        // A single stream already saturates the link: doubling never pays off.
        let h = run(50e6, 50e6, 60);
        assert!(h.iter().all(|&n| n <= 32), "{h:?}");
        // Mostly at the initial level; only brief periodic re-probes.
        let probing = h.iter().filter(|&&n| n > 8).count();
        assert!(probing * 8 <= h.len(), "too much time probing: {h:?}");
    }

    #[test]
    fn rate_limit_halves_and_holds() {
        let t0 = Instant::now();
        let mut c = ConcurrencyController::new(ControllerConfig::default(), true, true, t0);
        let mut bytes = 0u64;
        for s in 1..40 {
            bytes += c.target() as u64 * 1_000_000;
            c.on_tick(t0 + Duration::from_millis(500 * s), bytes, 1000);
        }
        let before = c.target();
        assert!(before > 8);
        let t1 = t0 + Duration::from_secs(21);
        c.on_rate_limited(t1);
        assert_eq!(c.target(), (before / 2).max(1));
        let after = c.target();
        for s in 1..50 {
            bytes += 100_000_000;
            c.on_tick(t1 + Duration::from_millis(500 * s), bytes, 1000);
        }
        assert_eq!(c.target(), after, "no increase during the rate-limit hold");
    }

    #[test]
    fn tail_and_non_parallel_caps() {
        let t0 = Instant::now();
        let mut c = ConcurrencyController::new(ControllerConfig::default(), false, true, t0);
        assert_eq!(c.target(), 1);
        assert_eq!(c.on_tick(t0 + Duration::from_secs(10), 1_000_000, 100), 1);
        let mut c = ConcurrencyController::new(ControllerConfig::default(), true, false, t0);
        assert_eq!(c.target(), 1);
        let mut bytes = 0u64;
        for s in 1..40 {
            bytes += (s as u64 + 1) * 1_000_000;
            c.on_tick(t0 + Duration::from_millis(500 * s), bytes, 2);
        }
        assert!(c.target() <= 2, "never more than useful workers");
        assert_eq!(c.effective(1), 1);
    }
}
