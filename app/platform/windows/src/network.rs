//! OS-level connectivity monitor (spec §6.1).
//!
//! Distinguishes "the OS has no usable default route" from origin stalls. Uses
//! `NotifyRouteChange2` / `NotifyIpInterfaceChange` events plus a periodic fallback
//! check, with a short debounce before publishing a change.

use std::ffi::c_void;
use std::sync::mpsc::{sync_channel, Receiver, RecvTimeoutError, SyncSender};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use windows_sys::Win32::Foundation::{HANDLE, NO_ERROR};
use windows_sys::Win32::NetworkManagement::IpHelper::{
    CancelMibChangeNotify2, GetBestRoute2, NotifyIpInterfaceChange, NotifyRouteChange2, MIB_IPFORWARD_ROW2,
    MIB_IPINTERFACE_ROW, MIB_NOTIFICATION_TYPE,
};
use windows_sys::Win32::Networking::WinSock::{AF_INET, AF_INET6, AF_UNSPEC, SOCKADDR_INET};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NetworkStatus {
    Online,
    Offline,
}

pub trait NetworkMonitor: Send + Sync + 'static {
    fn subscribe(&self) -> watch::Receiver<NetworkStatus>;
    fn current(&self) -> NetworkStatus {
        *self.subscribe().borrow()
    }
}

/// Test double: status set explicitly.
#[derive(Clone)]
pub struct ManualNetworkMonitor {
    tx: Arc<watch::Sender<NetworkStatus>>,
}

impl Default for ManualNetworkMonitor {
    fn default() -> Self {
        Self::new()
    }
}

impl ManualNetworkMonitor {
    pub fn new() -> Self {
        Self { tx: Arc::new(watch::channel(NetworkStatus::Online).0) }
    }
    pub fn set(&self, s: NetworkStatus) {
        self.tx.send_replace(s);
    }
}

impl NetworkMonitor for ManualNetworkMonitor {
    fn subscribe(&self) -> watch::Receiver<NetworkStatus> {
        self.tx.subscribe()
    }
}

/// Real monitor backed by Windows IP Helper notifications.
pub struct WindowsNetworkMonitor {
    tx: Arc<watch::Sender<NetworkStatus>>,
    ev_tx: SyncSender<()>,
    stop: Option<SyncSender<()>>,
}

impl Drop for WindowsNetworkMonitor {
    fn drop(&mut self) {
        // Close stop_rx first, then wake ev_rx so the background thread exits immediately.
        self.stop.take();
        let _ = self.ev_tx.try_send(());
    }
}

struct NotifyCtx {
    tx: SyncSender<()>,
}

unsafe extern "system" fn route_cb(ctx: *const c_void, _row: *const MIB_IPFORWARD_ROW2, _t: MIB_NOTIFICATION_TYPE) {
    // SAFETY: ctx is the leaked NotifyCtx kept alive until CancelMibChangeNotify2.
    let c = unsafe { &*(ctx as *const NotifyCtx) };
    let _ = c.tx.try_send(());
}

unsafe extern "system" fn iface_cb(ctx: *const c_void, _row: *const MIB_IPINTERFACE_ROW, _t: MIB_NOTIFICATION_TYPE) {
    let c = unsafe { &*(ctx as *const NotifyCtx) };
    let _ = c.tx.try_send(());
}

fn sockaddr_v4(a: [u8; 4]) -> SOCKADDR_INET {
    let mut s: SOCKADDR_INET = unsafe { std::mem::zeroed() };
    s.Ipv4.sin_family = AF_INET;
    s.Ipv4.sin_addr.S_un.S_addr = u32::from_ne_bytes(a);
    s
}

fn sockaddr_v6(a: [u8; 16]) -> SOCKADDR_INET {
    let mut s: SOCKADDR_INET = unsafe { std::mem::zeroed() };
    s.Ipv6.sin6_family = AF_INET6;
    s.Ipv6.sin6_addr.u.Byte = a;
    s
}

fn has_route(dest: &SOCKADDR_INET) -> bool {
    let mut row: MIB_IPFORWARD_ROW2 = unsafe { std::mem::zeroed() };
    let mut src: SOCKADDR_INET = unsafe { std::mem::zeroed() };
    // SAFETY: all pointers valid; LUID/source optional (null).
    let r = unsafe { GetBestRoute2(std::ptr::null(), 0, std::ptr::null(), dest, 0, &mut row, &mut src) };
    r == NO_ERROR
}

/// True if the OS has a route towards the public Internet (no packets are sent).
pub fn os_has_default_route() -> bool {
    has_route(&sockaddr_v4([1, 1, 1, 1]))
        || has_route(&sockaddr_v6([0x26, 0x06, 0x47, 0x00, 0x47, 0x00, 0, 0, 0, 0, 0, 0, 0, 0, 0x11, 0x11]))
}

fn sample() -> NetworkStatus {
    if os_has_default_route() {
        NetworkStatus::Online
    } else {
        NetworkStatus::Offline
    }
}

impl WindowsNetworkMonitor {
    /// `debounce`: change must persist this long (D: 1s). `fallback`: periodic check (D: 2–5s).
    pub fn start(debounce: Duration, fallback: Duration) -> Self {
        let tx = Arc::new(watch::channel(sample()).0);
        let (ev_tx, ev_rx) = sync_channel::<()>(1);
        let ev_tx_wake = ev_tx.clone();
        let (stop_tx, stop_rx) = sync_channel::<()>(0);
        let txc = tx.clone();
        std::thread::Builder::new()
            .name("hg-netmon".into())
            .spawn(move || run(txc, ev_tx, ev_rx, stop_rx, debounce, fallback))
            .expect("spawn network monitor");
        Self { tx, ev_tx: ev_tx_wake, stop: Some(stop_tx) }
    }
}

fn run(
    tx: Arc<watch::Sender<NetworkStatus>>,
    ev_tx: SyncSender<()>,
    ev_rx: Receiver<()>,
    stop_rx: Receiver<()>,
    debounce: Duration,
    fallback: Duration,
) {
    let ctx = Box::into_raw(Box::new(NotifyCtx { tx: ev_tx }));
    let mut h_route: HANDLE = std::ptr::null_mut();
    let mut h_iface: HANDLE = std::ptr::null_mut();
    // SAFETY: ctx outlives the registrations (cancelled below before freeing).
    unsafe {
        if NotifyRouteChange2(AF_UNSPEC, Some(route_cb), ctx as *const c_void, false, &mut h_route) != NO_ERROR {
            tracing::warn!("NotifyRouteChange2 failed; relying on periodic checks");
            h_route = std::ptr::null_mut();
        }
        if NotifyIpInterfaceChange(AF_UNSPEC, Some(iface_cb), ctx as *const c_void, false, &mut h_iface) != NO_ERROR {
            h_iface = std::ptr::null_mut();
        }
    }
    loop {
        match stop_rx.try_recv() {
            Err(std::sync::mpsc::TryRecvError::Empty) => {}
            _ => break, // stop requested or monitor dropped
        }
        match ev_rx.recv_timeout(fallback) {
            Ok(()) | Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => break,
        }
        match stop_rx.try_recv() {
            Err(std::sync::mpsc::TryRecvError::Empty) => {}
            _ => break, // woken by Drop
        }
        let s = sample();
        if s != *tx.borrow() {
            // Debounce: require the new state to persist.
            std::thread::sleep(debounce);
            while ev_rx.try_recv().is_ok() {}
            if sample() == s {
                tracing::info!(?s, "network status changed");
                tx.send_replace(s);
            }
        }
    }
    unsafe {
        if !h_route.is_null() {
            CancelMibChangeNotify2(h_route);
        }
        if !h_iface.is_null() {
            CancelMibChangeNotify2(h_iface);
        }
        drop(Box::from_raw(ctx));
    }
}

impl NetworkMonitor for WindowsNetworkMonitor {
    fn subscribe(&self) -> watch::Receiver<NetworkStatus> {
        self.tx.subscribe()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manual_monitor_publishes() {
        let m = ManualNetworkMonitor::new();
        let rx = m.subscribe();
        assert_eq!(*rx.borrow(), NetworkStatus::Online);
        m.set(NetworkStatus::Offline);
        assert_eq!(*rx.borrow(), NetworkStatus::Offline);
    }

    #[test]
    fn windows_monitor_starts() {
        let m = WindowsNetworkMonitor::start(Duration::from_millis(100), Duration::from_millis(200));
        // Whatever the machine state is, the call must not panic and report a value.
        let _ = m.current();
        std::thread::sleep(Duration::from_millis(300));
    }
}
