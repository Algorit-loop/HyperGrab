//! HyperGrab core domain (spec §5, §6, §8 `core/`). Pure logic, no I/O.

pub mod adaptive;
pub mod job;
pub mod queue;
pub mod recovery;
pub mod resource;
pub mod scheduler;

pub use job::{JobState, Lease, ReasonCode};
pub use scheduler::interval::{IntervalError, IntervalSet};
