//! Windows platform services (spec §8 `platform/windows`).

pub mod credman;
pub mod dpapi;
pub mod network;
pub mod paths;
pub mod single_instance;

pub use network::{ManualNetworkMonitor, NetworkMonitor, NetworkStatus, WindowsNetworkMonitor};
pub use single_instance::{AlreadyRunning, SingleInstance};

pub(crate) fn wide(s: &str) -> Vec<u16> {
    s.encode_utf16().chain(std::iter::once(0)).collect()
}
