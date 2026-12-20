//! Test kit: a controllable local HTTP/1.1 (+TLS) server used **only for tests**
//! (spec §11.2), deterministic fixtures and an engine harness.

pub mod bench_server;
pub mod harness;
pub mod server;

pub use bench_server::{BenchServer, ShapingConfig, SharedLink};
pub use harness::Harness;
pub use server::{fixture, sha256_hex, Fault, Reply, Route, TestServer};
