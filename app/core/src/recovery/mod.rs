//! Retry / backoff policy (spec §6.2, §7).

use std::time::{Duration, SystemTime};

use rand::Rng;

#[derive(Debug, Clone)]
pub struct RetryPolicy {
    /// Consecutive failures allowed per unit/phase (D: 5).
    pub max_per_unit: u32,
    /// Consecutive failures allowed per job (D: 20).
    pub max_per_job: u32,
    /// Backoff schedule base: 1, 2, 4, 8, 16 s.
    pub base: Duration,
    pub max_backoff: Duration,
    /// Upper bound of random jitter added, as a fraction of the delay.
    pub jitter: f64,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_per_unit: 5,
            max_per_job: 20,
            base: Duration::from_secs(1),
            max_backoff: Duration::from_secs(16),
            jitter: 0.2,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum RetryDecision {
    RetryAfter(Duration),
    Exhausted,
}

#[derive(Debug, Clone, Default)]
pub struct RetryState {
    pub unit_failures: u32,
    pub job_failures: u32,
}

impl RetryPolicy {
    /// Backoff for the n-th consecutive failure (1-based), without jitter.
    pub fn backoff(&self, n: u32) -> Duration {
        let exp = n.saturating_sub(1).min(16);
        self.base.saturating_mul(1u32 << exp).min(self.max_backoff)
    }

    fn with_jitter(&self, d: Duration) -> Duration {
        if self.jitter <= 0.0 || d.is_zero() {
            return d;
        }
        let f = rand::rng().random_range(0.0..self.jitter);
        d + d.mul_f64(f)
    }
}

impl RetryState {
    /// Record a failure; `retry_after` (server provided) takes precedence over backoff.
    pub fn on_failure(&mut self, policy: &RetryPolicy, retry_after: Option<Duration>) -> RetryDecision {
        self.unit_failures += 1;
        self.job_failures += 1;
        if self.unit_failures > policy.max_per_unit || self.job_failures > policy.max_per_job {
            return RetryDecision::Exhausted;
        }
        let d = match retry_after {
            Some(ra) => ra,
            None => policy.with_jitter(policy.backoff(self.unit_failures)),
        };
        RetryDecision::RetryAfter(d)
    }

    /// Useful durable progress resets the consecutive-failure counters.
    pub fn on_progress(&mut self) {
        self.unit_failures = 0;
        self.job_failures = 0;
    }
}

/// Parse `Retry-After`: delta-seconds or HTTP-date.
pub fn parse_retry_after(value: &str, now: SystemTime) -> Option<Duration> {
    let v = value.trim();
    if let Ok(secs) = v.parse::<u64>() {
        return Some(Duration::from_secs(secs));
    }
    let t = httpdate::parse_http_date(v).ok()?;
    Some(t.duration_since(now).unwrap_or(Duration::ZERO))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_schedule() {
        let p = RetryPolicy::default();
        let s: Vec<u64> = (1..=6).map(|n| p.backoff(n).as_secs()).collect();
        assert_eq!(s, vec![1, 2, 4, 8, 16, 16]);
    }

    #[test]
    fn per_unit_cap_and_reset() {
        let p = RetryPolicy { jitter: 0.0, ..Default::default() };
        let mut st = RetryState::default();
        for i in 1..=5 {
            assert_eq!(st.on_failure(&p, None), RetryDecision::RetryAfter(p.backoff(i)));
        }
        assert_eq!(st.on_failure(&p, None), RetryDecision::Exhausted);
        st.on_progress();
        assert!(matches!(st.on_failure(&p, None), RetryDecision::RetryAfter(_)));
    }

    #[test]
    fn per_job_cap() {
        let p = RetryPolicy { jitter: 0.0, max_per_unit: 100, ..Default::default() };
        let mut st = RetryState::default();
        for _ in 0..20 {
            assert!(matches!(st.on_failure(&p, None), RetryDecision::RetryAfter(_)));
        }
        assert_eq!(st.on_failure(&p, None), RetryDecision::Exhausted);
    }

    #[test]
    fn jitter_bounded() {
        let p = RetryPolicy::default();
        for _ in 0..100 {
            let mut st = RetryState::default();
            if let RetryDecision::RetryAfter(d) = st.on_failure(&p, None) {
                assert!(d >= Duration::from_secs(1) && d < Duration::from_millis(1200));
            }
        }
    }

    #[test]
    fn retry_after_precedence_and_parsing() {
        let p = RetryPolicy::default();
        let mut st = RetryState::default();
        assert_eq!(st.on_failure(&p, Some(Duration::from_secs(7))), RetryDecision::RetryAfter(Duration::from_secs(7)));
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000_000);
        assert_eq!(parse_retry_after("120", now), Some(Duration::from_secs(120)));
        let later = httpdate::fmt_http_date(now + Duration::from_secs(30));
        assert_eq!(parse_retry_after(&later, now), Some(Duration::from_secs(30)));
        assert_eq!(parse_retry_after("garbage", now), None);
    }
}
