pub mod state;

pub use state::{JobState, ReasonCode};

/// Identifies one dispatch of a job's transfer. Results carrying a stale lease are
/// ignored (spec §4.2 step 4, T24).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Lease {
    /// Incremented on Restart (persisted).
    pub generation: u64,
    /// Incremented on every dispatch (in memory).
    pub lease_id: u64,
}
