//! Dynamic chunk sizing (spec §4.2 step 4, §7):
//! `size = clamp(worker_goodput * target_duration, min_chunk, max_chunk)`.

use std::time::Duration;

#[derive(Debug, Clone)]
pub struct ChunkConfig {
    pub initial: u64,
    pub min: u64,
    pub max: u64,
    pub target_duration: Duration,
    /// Requests are aligned to this many bytes (except at the end of the file).
    pub align: u64,
    /// Only cut a running request ("steal") if its owner would still need at least
    /// this long to finish it alone. Cutting a nearly finished stream wastes the bytes
    /// already in flight for little gain (spec §4.2 step 4: "chỉ cắt ... nếu đáng lợi").
    pub steal_min_remaining: Duration,
    /// ADR 0010: lower steal threshold used when the victim is a slow stream
    /// (`< slow_stream_rate`, e.g. server caps each connection): many slow streams.
    pub steal_min_remaining_slow: Duration,
    pub slow_stream_rate: f64,
    /// ADR 0010: never steal when the whole file is estimated to finish within this time
    /// (link already saturated: cutting only wastes in-flight bytes — K3).
    pub steal_min_file_remaining: Duration,
    /// A stream slower than `laggard_ratio` x the median stream (after `laggard_min_age`)
    /// is cut and its remainder re-leased (Spec 1.3, ADR 0007).
    pub laggard_ratio: f64,
    pub laggard_min_age: Duration,
    /// A stream with no data for this long while others progress is cut (relative stall).
    pub stall_after: Duration,
}

impl Default for ChunkConfig {
    fn default() -> Self {
        Self {
            initial: 4 * 1024 * 1024,
            min: 512 * 1024,
            max: 64 * 1024 * 1024,
            target_duration: Duration::from_secs(3),
            align: 64 * 1024,
            steal_min_remaining: Duration::from_millis(500),
            steal_min_remaining_slow: Duration::from_millis(300),
            slow_stream_rate: 4.0 * 1024.0 * 1024.0,
            steal_min_file_remaining: Duration::from_millis(500),
            laggard_ratio: 0.15,
            laggard_min_age: Duration::from_secs(3),
            stall_after: Duration::from_secs(5),
        }
    }
}

impl ChunkConfig {
    /// Chunk size for a worker with the given goodput (bytes/s); `None` = no sample yet.
    pub fn size_for(&self, goodput: Option<f64>) -> u64 {
        let raw = match goodput {
            Some(g) if g.is_finite() && g > 0.0 => (g * self.target_duration.as_secs_f64()) as u64,
            _ => self.initial,
        };
        let c = raw.clamp(self.min, self.max);
        if self.align > 1 {
            (c / self.align).max(1) * self.align
        } else {
            c
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clamp_and_initial() {
        let c = ChunkConfig::default();
        assert_eq!(c.size_for(None), 4 << 20);
        assert_eq!(c.size_for(Some(1.0)), 512 << 10);
        assert_eq!(c.size_for(Some(1e12)), 64 << 20);
        // 10 MiB/s * 3 s = 30 MiB
        assert_eq!(c.size_for(Some(10.0 * 1048576.0)), 30 << 20);
        assert_eq!(c.size_for(Some(f64::NAN)), 4 << 20);
    }
}
