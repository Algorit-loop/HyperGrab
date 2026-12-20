//! Interval map of half-open byte ranges `[start, end)` (spec §4.4, §8.1).

use std::fmt;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum IntervalError {
    #[error("empty or inverted interval [{0}, {1})")]
    Invalid(u64, u64),
    #[error("interval [{0}, {1}) overlaps existing data")]
    Overlap(u64, u64),
    #[error("interval [{0}, {1}) is beyond the resource length {2}")]
    OutOfBounds(u64, u64, u64),
}

/// Sorted, non-overlapping, coalesced set of half-open intervals.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct IntervalSet {
    ranges: Vec<(u64, u64)>,
}

impl fmt::Debug for IntervalSet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_list().entries(self.ranges.iter().map(|(a, b)| format!("[{a},{b})"))).finish()
    }
}

impl IntervalSet {
    pub fn new() -> Self {
        Self::default()
    }

    /// Build from possibly unsorted pieces, rejecting overlaps and out-of-bounds.
    pub fn from_pieces<I: IntoIterator<Item = (u64, u64)>>(pieces: I, len: Option<u64>) -> Result<Self, IntervalError> {
        let mut s = Self::new();
        for (a, b) in pieces {
            if let Some(l) = len {
                if b > l {
                    return Err(IntervalError::OutOfBounds(a, b, l));
                }
            }
            s.insert(a, b)?;
        }
        Ok(s)
    }

    /// Insert `[start, end)`. Adjacent ranges coalesce; overlaps are an error
    /// (writing the same bytes twice is never intended).
    pub fn insert(&mut self, start: u64, end: u64) -> Result<(), IntervalError> {
        if start >= end {
            return Err(IntervalError::Invalid(start, end));
        }
        // Ranges in [lo, hi) touch or overlap [start, end).
        let lo = self.ranges.partition_point(|&(_, e)| e < start);
        let hi = self.ranges.partition_point(|&(s, _)| s <= end);
        let mut new = (start, end);
        for &(a, b) in &self.ranges[lo..hi] {
            if a < end && start < b {
                return Err(IntervalError::Overlap(start, end));
            }
            new.0 = new.0.min(a);
            new.1 = new.1.max(b);
        }
        self.ranges.splice(lo..hi, std::iter::once(new));
        Ok(())
    }

    pub fn ranges(&self) -> &[(u64, u64)] {
        &self.ranges
    }

    pub fn is_empty(&self) -> bool {
        self.ranges.is_empty()
    }

    /// Total bytes covered (64-bit, no overflow for > 4 GiB).
    pub fn total(&self) -> u64 {
        self.ranges.iter().map(|(a, b)| b - a).sum()
    }

    /// End of the contiguous prefix starting at 0.
    pub fn contiguous_prefix(&self) -> u64 {
        match self.ranges.first() {
            Some(&(0, e)) => e,
            _ => 0,
        }
    }

    pub fn contains_range(&self, start: u64, end: u64) -> bool {
        if start >= end {
            return true;
        }
        let idx = self.ranges.partition_point(|&(_, e)| e <= start);
        matches!(self.ranges.get(idx), Some(&(a, b)) if a <= start && end <= b)
    }

    /// Fully covers `[0, len)` with no holes.
    pub fn covers(&self, len: u64) -> bool {
        len == 0 || self.contains_range(0, len)
    }

    /// Missing ranges inside `[0, len)`.
    pub fn gaps(&self, len: u64) -> Vec<(u64, u64)> {
        let mut out = Vec::new();
        let mut cur = 0;
        for &(a, b) in &self.ranges {
            if a >= len {
                break;
            }
            if a > cur {
                out.push((cur, a));
            }
            cur = cur.max(b);
        }
        if cur < len {
            out.push((cur, len));
        }
        out
    }

    /// Remove `[start, end)` from the set (parts not present are ignored).
    pub fn remove(&mut self, start: u64, end: u64) {
        if start >= end {
            return;
        }
        let mut out = Vec::with_capacity(self.ranges.len() + 1);
        for &(a, b) in &self.ranges {
            if b <= start || a >= end {
                out.push((a, b));
                continue;
            }
            if a < start {
                out.push((a, start));
            }
            if b > end {
                out.push((end, b));
            }
        }
        self.ranges = out;
    }

    /// Take up to `max_len` bytes from the start of the lowest range.
    pub fn take_front(&mut self, max_len: u64) -> Option<(u64, u64)> {
        let &(a, b) = self.ranges.first()?;
        let e = b.min(a.saturating_add(max_len.max(1)));
        self.remove(a, e);
        Some((a, e))
    }

    pub fn max_end(&self) -> u64 {
        self.ranges.last().map(|r| r.1).unwrap_or(0)
    }
}

/// Convert half-open `[start, end)` to an HTTP inclusive `Range` header value.
pub fn http_range_header(start: u64, end: Option<u64>) -> String {
    match end {
        Some(e) => {
            debug_assert!(e > start);
            format!("bytes={}-{}", start, e - 1)
        }
        None => format!("bytes={start}-"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn insert_coalesces_and_rejects_overlap() {
        let mut s = IntervalSet::new();
        s.insert(10, 20).unwrap();
        s.insert(0, 10).unwrap();
        s.insert(30, 40).unwrap();
        assert_eq!(s.ranges(), &[(0, 20), (30, 40)]);
        s.insert(20, 30).unwrap();
        assert_eq!(s.ranges(), &[(0, 40)]);
        assert_eq!(s.insert(39, 41), Err(IntervalError::Overlap(39, 41)));
        assert_eq!(s.insert(5, 6), Err(IntervalError::Overlap(5, 6)));
        assert_eq!(s.insert(5, 5), Err(IntervalError::Invalid(5, 5)));
        s.insert(40, 41).unwrap();
        assert_eq!(s.ranges(), &[(0, 41)]);
    }

    #[test]
    fn overlap_spanning_multiple() {
        let mut s = IntervalSet::new();
        s.insert(0, 5).unwrap();
        s.insert(10, 15).unwrap();
        assert!(s.insert(3, 12).is_err());
        assert!(s.insert(6, 9).is_ok());
        assert_eq!(s.ranges(), &[(0, 5), (6, 9), (10, 15)]);
    }

    #[test]
    fn coverage_and_gaps() {
        let s = IntervalSet::from_pieces([(0, 4), (6, 8)], Some(10)).unwrap();
        assert!(!s.covers(10));
        assert!(s.covers(4));
        assert!(s.covers(0));
        assert_eq!(s.gaps(10), vec![(4, 6), (8, 10)]);
        assert_eq!(s.contiguous_prefix(), 4);
        assert_eq!(s.total(), 6);
        assert!(s.contains_range(6, 8));
        assert!(!s.contains_range(3, 7));
    }

    #[test]
    fn out_of_bounds_rejected() {
        assert_eq!(
            IntervalSet::from_pieces([(0, 11)], Some(10)),
            Err(IntervalError::OutOfBounds(0, 11, 10))
        );
    }

    #[test]
    fn large_offsets_no_overflow() {
        let g = 1u64 << 30;
        let mut s = IntervalSet::new();
        for i in 0..12 {
            s.insert(i * g, (i + 1) * g).unwrap();
        }
        assert_eq!(s.total(), 12 * g);
        assert!(s.covers(12 * g));
        assert_eq!(http_range_header(5 * g, Some(6 * g)), format!("bytes={}-{}", 5 * g, 6 * g - 1));
    }

    #[test]
    fn remove_and_take_front() {
        let mut s = IntervalSet::from_pieces([(0, 10), (20, 30)], None).unwrap();
        s.remove(5, 25);
        assert_eq!(s.ranges(), &[(0, 5), (25, 30)]);
        assert_eq!(s.take_front(3), Some((0, 3)));
        assert_eq!(s.take_front(100), Some((3, 5)));
        assert_eq!(s.ranges(), &[(25, 30)]);
        s.remove(0, 100);
        assert!(s.is_empty());
        assert_eq!(s.take_front(1), None);
    }

    #[test]
    fn range_header_inclusive_conversion() {
        assert_eq!(http_range_header(0, Some(1)), "bytes=0-0");
        assert_eq!(http_range_header(100, None), "bytes=100-");
    }

    #[test]
    fn randomized_against_bitmap() {
        use rand::{Rng, SeedableRng};
        let mut rng = rand::rngs::StdRng::seed_from_u64(7);
        for _ in 0..200 {
            let mut s = IntervalSet::new();
            let mut bm = [false; 64];
            for _ in 0..30 {
                let a = rng.random_range(0..63u64);
                let b = rng.random_range(a + 1..=64u64);
                let overlap = (a..b).any(|i| bm[i as usize]);
                let r = s.insert(a, b);
                assert_eq!(r.is_err(), overlap);
                if !overlap {
                    for i in a..b {
                        bm[i as usize] = true;
                    }
                }
            }
            assert_eq!(s.total(), bm.iter().filter(|x| **x).count() as u64);
            for w in s.ranges().windows(2) {
                assert!(w[0].1 < w[1].0, "coalesced and sorted");
            }
        }
    }
}
