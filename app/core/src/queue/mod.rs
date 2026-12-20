//! Global FIFO queue (spec §4.3, R12): exactly one job downloads at a time; every
//! other job waits as QUEUED and starts in FIFO order when the slot frees up.

use crate::JobState;


/// R12 (changed 17/12/2026): one active download; the rest are queued. Not configurable.
pub const MAX_ACTIVE: usize = 1;

#[derive(Debug, Clone)]
pub struct QueueEntry<'a> {
    pub id: &'a str,
    pub state: JobState,
    pub queue_order: i64,
    /// Auto-dispatch blocked (after network loss / app restart) until user Resume.
    pub dispatch_hold: bool,
}

/// Jobs to start now, in FIFO order, respecting the slot limit.
pub fn select_dispatch<'a>(entries: &[QueueEntry<'a>], max_active: usize, network_online: bool) -> Vec<&'a str> {
    let active = entries.iter().filter(|e| e.state.holds_slot()).count();
    if !network_online || active >= max_active {
        return Vec::new();
    }
    let mut queued: Vec<&QueueEntry<'a>> =
        entries.iter().filter(|e| e.state == JobState::Queued && !e.dispatch_hold).collect();
    queued.sort_by_key(|e| e.queue_order);
    queued.into_iter().take(max_active - active).map(|e| e.id).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn e(id: &str, state: JobState, order: i64, hold: bool) -> QueueEntry<'_> {
        QueueEntry { id, state, queue_order: order, dispatch_hold: hold }
    }

    #[test]
    fn fifo_with_limit() {
        let v = vec![
            e("c", JobState::Queued, 3, false),
            e("a", JobState::Queued, 1, false),
            e("b", JobState::Queued, 2, false),
            e("d", JobState::Queued, 4, false),
            e("x", JobState::Downloading, 0, false),
        ];
        assert_eq!(select_dispatch(&v, 3, true), vec!["a", "b"]);
    }

    #[test]
    fn holds_and_offline_block_dispatch() {
        let v = vec![e("a", JobState::Queued, 1, true), e("b", JobState::Queued, 2, false)];
        assert_eq!(select_dispatch(&v, 3, true), vec!["b"]);
        assert!(select_dispatch(&v, 3, false).is_empty());
    }

    #[test]
    fn paused_failed_interrupted_free_their_slot() {
        let v = vec![
            e("p", JobState::Paused, 0, false),
            e("f", JobState::Failed, 0, false),
            e("i", JobState::Interrupted, 0, false),
            e("v", JobState::Verifying, 0, false),
            e("q", JobState::Queued, 1, false),
            e("r", JobState::Queued, 2, false),
            e("s", JobState::Queued, 3, false),
        ];
        assert_eq!(select_dispatch(&v, 3, true), vec!["q", "r"]);
    }
}
