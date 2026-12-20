//! Metrics primitives (spec §4.2). Phase 1: goodput EWMA for progress/ETA.

use std::time::{Duration, Instant};

#[derive(Debug, Clone)]
pub struct Ewma {
    alpha: f64,
    value: Option<f64>,
}

impl Ewma {
    pub fn new(alpha: f64) -> Self {
        Self { alpha, value: None }
    }
    pub fn update(&mut self, sample: f64) -> f64 {
        let v = match self.value {
            None => sample,
            Some(v) => v + self.alpha * (sample - v),
        };
        self.value = Some(v);
        v
    }
    pub fn get(&self) -> Option<f64> {
        self.value
    }
    pub fn reset(&mut self) {
        self.value = None;
    }
}

/// Goodput meter: unique accepted bytes per second, sampled every `interval`.
#[derive(Debug, Clone)]
pub struct GoodputMeter {
    interval: Duration,
    last_at: Instant,
    last_bytes: u64,
    ewma: Ewma,
}

impl GoodputMeter {
    pub fn new(interval: Duration, now: Instant, bytes: u64) -> Self {
        Self { interval, last_at: now, last_bytes: bytes, ewma: Ewma::new(0.3) }
    }

    /// Feed the current unique byte count; returns the smoothed rate when a sample is taken.
    pub fn observe(&mut self, now: Instant, bytes: u64) -> Option<f64> {
        let dt = now.saturating_duration_since(self.last_at);
        if dt < self.interval {
            return None;
        }
        let rate = bytes.saturating_sub(self.last_bytes) as f64 / dt.as_secs_f64();
        self.last_at = now;
        self.last_bytes = bytes;
        Some(self.ewma.update(rate))
    }

    pub fn rate(&self) -> Option<f64> {
        self.ewma.get()
    }

    /// ETA in seconds, `None` when unknown (UI shows `--`).
    pub fn eta(&self, remaining: Option<u64>) -> Option<u64> {
        let r = self.ewma.get()?;
        let rem = remaining?;
        if r < 1.0 {
            return None;
        }
        Some((rem as f64 / r).ceil() as u64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ewma_converges() {
        let mut e = Ewma::new(0.5);
        assert_eq!(e.update(10.0), 10.0);
        assert_eq!(e.update(20.0), 15.0);
    }

    #[test]
    fn meter_rate_and_eta() {
        let t0 = Instant::now();
        let mut m = GoodputMeter::new(Duration::from_millis(500), t0, 0);
        assert!(m.observe(t0 + Duration::from_millis(100), 100).is_none());
        let r = m.observe(t0 + Duration::from_secs(1), 1000).unwrap();
        assert!((r - 1000.0).abs() < 1e-6);
        assert_eq!(m.eta(Some(5000)), Some(5));
        assert_eq!(m.eta(None), None);
    }
}
