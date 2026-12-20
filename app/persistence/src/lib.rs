//! SQLite persistence (spec §4.4, §8.1).
//!
//! - WAL journal, foreign keys on, `synchronous=NORMAL` (Spec 1.3 / ADR 0007): commits
//!   survive a process crash/kill; on power loss only the newest commits can roll back.
//!   Data is always fsynced *before* its checkpoint is committed, so a lost commit only
//!   means re-downloading bytes that are already on disk — never trusting bytes that are not.
//! - Schema versioned with `PRAGMA user_version`; a backup (`VACUUM INTO`) is taken before
//!   any migration of an existing database.
//! - All sizes/offsets are stored as 64-bit integers.
//!
//! This crate is synchronous; the application layer runs it on a dedicated thread.

mod migrations;
mod rows;
mod store;

pub use migrations::{LATEST_VERSION, MIGRATIONS};
pub use rows::{CheckpointCommit, CheckpointRow, ExtentRow, HistoryRow, JobRow, ResourceRow};
pub use store::{DbError, Store};
