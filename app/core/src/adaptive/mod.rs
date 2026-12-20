//! Adaptive control (spec §4.2): goodput metrics and the per-job concurrency controller.

pub mod controller;
pub mod metrics;

pub use controller::{ConcurrencyController, ControllerConfig};
pub use metrics::{Ewma, GoodputMeter};
