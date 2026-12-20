//! HTTP/3 client (quinn + h3). Used only when the origin advertised `h3` via Alt-Svc
//! and the engine selected it (spec §4.2 step 5: H3 is a compatible option, not
//! assumed to be faster). Spec 1.3 / ADR 0007: a QUIC connection carries at most
//! `max_per_conn` (D: 1) concurrent requests, so each download stream has its own
//! congestion window.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::{Buf, Bytes};
use futures_util::stream;
use http::{HeaderMap, Request, StatusCode};
use tokio_util::sync::CancellationToken;
use url::{Host, Url};

use hg_transport_contract::{ByteStream, ErrorClass, TransportError};

use crate::ConnLease;

pub type H3Sender = h3::client::SendRequest<h3_quinn::OpenStreams, Bytes>;

fn err(class: ErrorClass, m: impl Into<String>) -> TransportError {
    TransportError::new(class, m)
}

/// Per-session HTTP/3 connections.
#[derive(Default)]
pub struct H3Pool {
    conns: Mutex<HashMap<String, Vec<(H3Sender, Arc<AtomicUsize>)>>>,
}

impl H3Pool {
    pub fn clear(&self) {
        self.conns.lock().unwrap().clear();
    }
}

pub struct H3Client {
    cfg: quinn::ClientConfig,
}

impl H3Client {
    pub fn new(tls: rustls::ClientConfig) -> Result<Self, TransportError> {
        let qc = quinn::crypto::rustls::QuicClientConfig::try_from(tls)
            .map_err(|e| err(ErrorClass::Tls, format!("QUIC TLS config: {e}")))?;
        let mut cfg = quinn::ClientConfig::new(Arc::new(qc));
        let mut t = quinn::TransportConfig::default();
        t.keep_alive_interval(Some(Duration::from_secs(10)));
        // ADR 0010: large receive windows so flow control does not cap high-RTT paths.
        t.stream_receive_window(quinn::VarInt::from_u32(crate::H3_STREAM_WINDOW));
        t.receive_window(quinn::VarInt::from_u32(crate::H3_CONN_WINDOW));
        cfg.transport_config(Arc::new(t));
        Ok(Self { cfg })
    }

    /// A fresh UDP endpoint per QUIC connection (Spec 1.3 / ADR 0007): one quinn endpoint
    /// drives all its connections from a single task, so sharing one would put every
    /// parallel download stream's packet processing and crypto on one core.
    fn endpoint(&self, v6: bool) -> Result<quinn::Endpoint, TransportError> {
        let bind: SocketAddr = if v6 { "[::]:0".parse().unwrap() } else { "0.0.0.0:0".parse().unwrap() };
        let mut ep = quinn::Endpoint::client(bind).map_err(|e| err(ErrorClass::Network, format!("UDP bind: {e}")))?;
        ep.set_default_client_config(self.cfg.clone());
        Ok(ep)
    }

    async fn connect(
        &self,
        url: &Url,
        port: u16,
        addrs: &[SocketAddr],
        cancel: &CancellationToken,
    ) -> Result<H3Sender, TransportError> {
        let server_name = match url.host() {
            Some(Host::Domain(d)) => d.to_string(),
            Some(Host::Ipv4(a)) => a.to_string(),
            Some(Host::Ipv6(a)) => a.to_string(),
            None => return Err(err(ErrorClass::InvalidUrl, "URL has no host")),
        };
        // Happy Eyeballs over QUIC: UDP gives no "connection refused", so a dead
        // address family would otherwise cost the full handshake timeout.
        use futures_util::stream::{FuturesUnordered, StreamExt};
        let order = crate::net::interleave_families(addrs);
        let mut pending = order.into_iter().map(|a| SocketAddr::new(a.ip(), port));
        let mut running = FuturesUnordered::new();
        let mut last = err(ErrorClass::Network, "no address");
        if let Some(a) = pending.next() {
            running.push(self.attempt(a, server_name.clone()));
        }
        while !running.is_empty() {
            let stagger = tokio::time::sleep(Duration::from_millis(250));
            tokio::pin!(stagger);
            tokio::select! {
                _ = cancel.cancelled() => return Err(TransportError::cancelled()),
                r = running.next() => match r {
                    Some(Ok(conn)) => {
                        let (mut driver, sender) = h3::client::new(h3_quinn::Connection::new(conn))
                            .await
                            .map_err(|e| err(ErrorClass::Network, format!("HTTP/3 setup: {e}")))?;
                        tokio::spawn(async move {
                            let _ = futures_util::future::poll_fn(|cx| driver.poll_close(cx)).await;
                        });
                        return Ok(sender);
                    }
                    Some(Err(e)) => {
                        last = e;
                        if let Some(n) = pending.next() {
                            running.push(self.attempt(n, server_name.clone()));
                        }
                    }
                    None => break,
                },
                _ = &mut stagger, if pending.len() > 0 => {
                    if let Some(n) = pending.next() {
                        running.push(self.attempt(n, server_name.clone()));
                    }
                }
            }
        }
        Err(last)
    }

    async fn attempt(&self, target: SocketAddr, server_name: String) -> Result<quinn::Connection, TransportError> {
        let ep = self.endpoint(target.is_ipv6())?;
        let connecting = ep
            .connect(target, &server_name)
            .map_err(|e| err(ErrorClass::Network, format!("QUIC connect: {e}")))?;
        match tokio::time::timeout(Duration::from_secs(10), connecting).await {
            Err(_) => Err(err(ErrorClass::Timeout, "QUIC handshake timed out")),
            Ok(Err(e)) => {
                let s = e.to_string();
                let class = if s.contains("certificate") || s.contains("crypto") || s.contains("TLS") {
                    ErrorClass::Tls
                } else {
                    ErrorClass::Network
                };
                Err(err(class, format!("QUIC connection failed: {s}")))
            }
            Ok(Ok(conn)) => Ok(conn),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn send(
        &self,
        pool: &H3Pool,
        url: &Url,
        port: u16,
        addrs: &[SocketAddr],
        req: Request<()>,
        max_per_conn: usize,
        cancel: CancellationToken,
    ) -> Result<(StatusCode, HeaderMap, ByteStream), TransportError> {
        let key = format!("{}:{}", url.host_str().unwrap_or(""), port);
        let existing = {
            let conns = pool.conns.lock().unwrap();
            conns.get(&key).and_then(|v| {
                v.iter().find_map(|(s, load)| ConnLease::try_take(load, max_per_conn.max(1)).map(|l| (s.clone(), load.clone(), l)))
            })
        };
        let (mut sender, load, lease) = match existing {
            Some(x) => x,
            None => {
                let s = self.connect(url, port, addrs, &cancel).await?;
                let load = Arc::new(AtomicUsize::new(0));
                let lease = ConnLease::try_take(&load, usize::MAX).expect("fresh connection");
                pool.conns.lock().unwrap().entry(key.clone()).or_default().push((s.clone(), load.clone()));
                (s, load, lease)
            }
        };
        let mut stream = match sender.send_request(req).await {
            Ok(s) => s,
            Err(e) => {
                if let Some(v) = pool.conns.lock().unwrap().get_mut(&key) {
                    v.retain(|(_, l)| !Arc::ptr_eq(l, &load));
                }
                return Err(err(ErrorClass::Network, format!("HTTP/3 request: {e}")));
            }
        };
        stream.finish().await.map_err(|e| err(ErrorClass::Network, format!("HTTP/3 request: {e}")))?;
        let resp = tokio::select! {
            r = stream.recv_response() => r.map_err(|e| err(ErrorClass::Network, format!("HTTP/3 response: {e}")))?,
            _ = cancel.cancelled() => return Err(TransportError::cancelled()),
        };
        let status = resp.status();
        let headers = resp.headers().clone();
        let body: ByteStream = Box::pin(stream::unfold((stream, cancel, false, lease), |(mut s, cancel, done, lease)| async move {
            if done {
                return None;
            }
            let r = tokio::select! {
                r = s.recv_data() => r,
                _ = cancel.cancelled() => {
                    s.stop_sending(h3::error::Code::H3_REQUEST_CANCELLED);
                    return Some((Err(TransportError::cancelled()), (s, cancel, true, lease)));
                }
            };
            match r {
                Ok(Some(mut buf)) => {
                    let b = buf.copy_to_bytes(buf.remaining());
                    Some((Ok(b), (s, cancel, false, lease)))
                }
                Ok(None) => None,
                Err(e) => Some((Err(err(ErrorClass::Network, format!("HTTP/3 body: {e}"))), (s, cancel, true, lease))),
            }
        }));
        Ok((status, headers, body))
    }
}
