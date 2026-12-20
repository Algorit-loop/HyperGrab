//! Minimal, fully scriptable HTTP/1.1 server (one request per connection).

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::watch;

/// Deterministic pseudo-random content.
pub fn fixture(len: usize, seed: u64) -> Bytes {
    let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    let mut v = Vec::with_capacity(len);
    while v.len() < len {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        v.extend_from_slice(&x.to_le_bytes());
    }
    v.truncate(len);
    Bytes::from(v)
}

pub fn sha256_hex(b: &[u8]) -> String {
    hex::encode(Sha256::digest(b))
}

/// Per-request fault (consumed in order).
#[derive(Debug, Clone)]
pub enum Fault {
    /// Send N body bytes, then drop the connection.
    DropAfter(u64),
    /// Send N body bytes, then hang.
    StallAfter(u64),
    /// Answer Range requests with 200 + full body.
    IgnoreRange,
    /// Return a Content-Range that does not start at the requested offset.
    WrongContentRange,
    /// Add `Content-Encoding: gzip`.
    Gzip,
}

/// Scripted reply (consumed in order before normal handling).
#[derive(Debug, Clone)]
pub enum Reply {
    Status { code: u16, headers: Vec<(String, String)> },
    Redirect { code: u16, location: String },
}

#[derive(Debug, Clone)]
pub struct Route {
    pub body: Bytes,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    pub ranges: bool,
    pub announce_length: bool,
    pub content_disposition: Option<String>,
    /// Bytes per second (None = unthrottled).
    pub rate: Option<u64>,
    pub require_auth: Option<String>,
    pub replies: VecDeque<Reply>,
    pub faults: VecDeque<Fault>,
}

impl Route {
    pub fn new(body: Bytes) -> Self {
        Self {
            body,
            etag: Some("\"v1\"".into()),
            last_modified: None,
            ranges: true,
            announce_length: true,
            content_disposition: None,
            rate: None,
            require_auth: None,
            replies: VecDeque::new(),
            faults: VecDeque::new(),
        }
    }
    pub fn rate(mut self, bps: u64) -> Self {
        self.rate = Some(bps);
        self
    }
    pub fn no_ranges(mut self) -> Self {
        self.ranges = false;
        self
    }
    pub fn etag(mut self, e: Option<&str>) -> Self {
        self.etag = e.map(Into::into);
        self
    }
}

#[derive(Debug, Clone)]
pub struct Recorded {
    pub path: String,
    pub headers: Vec<(String, String)>,
}

impl Recorded {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v.as_str())
    }
}

#[derive(Default)]
struct State {
    routes: HashMap<String, Route>,
    requests: Vec<Recorded>,
}

pub struct TestServer {
    pub addr: SocketAddr,
    pub tls: bool,
    state: Arc<Mutex<State>>,
    stop: watch::Sender<bool>,
}

impl Drop for TestServer {
    fn drop(&mut self) {
        let _ = self.stop.send(true);
    }
}

impl TestServer {
    pub async fn start() -> Self {
        Self::start_on("127.0.0.1:0", None).await
    }

    /// TLS server with a self-signed certificate for `localhost` (NOT trusted by the OS).
    pub async fn start_tls_self_signed() -> Self {
        let ck = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
        let cert = rustls::pki_types::CertificateDer::from(ck.cert.der().to_vec());
        let key = rustls::pki_types::PrivateKeyDer::try_from(ck.signing_key.serialize_der()).unwrap();
        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let cfg = rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![cert], key)
            .unwrap();
        Self::start_on("127.0.0.1:0", Some(tokio_rustls::TlsAcceptor::from(Arc::new(cfg)))).await
    }

    pub async fn start_on(bind: &str, tls: Option<tokio_rustls::TlsAcceptor>) -> Self {
        let listener = TcpListener::bind(bind).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let state = Arc::new(Mutex::new(State::default()));
        let (stop, mut stop_rx) = watch::channel(false);
        let st = state.clone();
        let is_tls = tls.is_some();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    a = listener.accept() => {
                        let Ok((sock, _)) = a else { continue };
                        let st = st.clone();
                        let stop_rx = stop_rx.clone();
                        let tls = tls.clone();
                        tokio::spawn(async move {
                            match tls {
                                Some(acc) => {
                                    if let Ok(s) = acc.accept(sock).await {
                                        handle(s, st, stop_rx).await;
                                    }
                                }
                                None => handle(sock, st, stop_rx).await,
                            }
                        });
                    }
                    _ = stop_rx.changed() => return,
                }
            }
        });
        Self { addr, tls: is_tls, state, stop }
    }

    pub fn url(&self, path: &str) -> String {
        let scheme = if self.tls { "https" } else { "http" };
        format!("{scheme}://127.0.0.1:{}{}", self.addr.port(), path)
    }

    pub fn localhost_url(&self, path: &str) -> String {
        let scheme = if self.tls { "https" } else { "http" };
        format!("{scheme}://localhost:{}{}", self.addr.port(), path)
    }

    pub fn add(&self, path: &str, route: Route) {
        self.state.lock().unwrap().routes.insert(path.into(), route);
    }

    pub fn update<F: FnOnce(&mut Route)>(&self, path: &str, f: F) {
        f(self.state.lock().unwrap().routes.get_mut(path).expect("route"));
    }

    pub fn requests(&self) -> Vec<Recorded> {
        self.state.lock().unwrap().requests.clone()
    }

    pub fn requests_for(&self, path: &str) -> Vec<Recorded> {
        self.requests().into_iter().filter(|r| r.path == path).collect()
    }
}

async fn read_head<S: AsyncRead + Unpin>(s: &mut S) -> Option<String> {
    let mut buf = Vec::new();
    let mut b = [0u8; 1024];
    loop {
        let n = s.read(&mut b).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&b[..n]);
        if buf.windows(4).any(|w| w == b"\r\n\r\n") || buf.len() > 64 * 1024 {
            break;
        }
    }
    Some(String::from_utf8_lossy(&buf).into_owned())
}

fn parse_range(v: &str, len: u64) -> Option<(u64, Option<u64>)> {
    let r = v.trim().strip_prefix("bytes=")?;
    let (a, b) = r.split_once('-')?;
    let a: u64 = a.trim().parse().ok()?;
    let b = if b.trim().is_empty() { None } else { Some(b.trim().parse::<u64>().ok()?.min(len.saturating_sub(1))) };
    Some((a, b))
}

async fn handle<S: AsyncRead + AsyncWrite + Unpin>(mut s: S, st: Arc<Mutex<State>>, mut stop: watch::Receiver<bool>) {
    let Some(head) = read_head(&mut s).await else { return };
    let mut lines = head.split("\r\n");
    let req_line = lines.next().unwrap_or("");
    let target = req_line.split_whitespace().nth(1).unwrap_or("/").to_string();
    let path = target.split('?').next().unwrap_or("/").to_string();
    let headers: Vec<(String, String)> = lines
        .take_while(|l| !l.is_empty())
        .filter_map(|l| l.split_once(':').map(|(k, v)| (k.trim().to_string(), v.trim().to_string())))
        .collect();
    let rec = Recorded { path: path.clone(), headers: headers.clone() };
    let h = |n: &str| rec.header(n).map(|s| s.to_string());

    let (route, reply, fault) = {
        let mut g = st.lock().unwrap();
        g.requests.push(rec.clone());
        match g.routes.get_mut(&path) {
            None => (None, None, None),
            Some(r) => {
                let reply = r.replies.pop_front();
                let fault = if reply.is_none() { r.faults.pop_front() } else { None };
                (Some(r.clone()), reply, fault)
            }
        }
    };
    let date = httpdate::fmt_http_date(std::time::SystemTime::now());
    let Some(route) = route else {
        let _ = s.write_all(format!("HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nDate: {date}\r\nConnection: close\r\n\r\n").as_bytes()).await;
        return;
    };
    match reply {
        Some(Reply::Status { code, headers }) => {
            let mut r = format!("HTTP/1.1 {code} X\r\nContent-Length: 0\r\nDate: {date}\r\nConnection: close\r\n");
            for (k, v) in headers {
                r.push_str(&format!("{k}: {v}\r\n"));
            }
            r.push_str("\r\n");
            let _ = s.write_all(r.as_bytes()).await;
            return;
        }
        Some(Reply::Redirect { code, location }) => {
            let r = format!("HTTP/1.1 {code} Redirect\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
            let _ = s.write_all(r.as_bytes()).await;
            return;
        }
        None => {}
    }
    if let Some(a) = &route.require_auth {
        if h("Authorization").as_deref() != Some(a.as_str()) {
            let _ = s.write_all(b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await;
            return;
        }
    }
    let len = route.body.len() as u64;
    let mut range = if route.ranges { h("Range").and_then(|v| parse_range(&v, len)) } else { None };
    if matches!(fault, Some(Fault::IgnoreRange)) {
        range = None;
    }
    if let (Some(ir), Some(et)) = (h("If-Range"), &route.etag) {
        if &ir != et {
            range = None;
        }
    }
    let mut head = String::new();
    let (start, end) = match range {
        Some((a, _)) if a >= len => {
            let r = format!("HTTP/1.1 416 Range Not Satisfiable\r\nContent-Range: bytes */{len}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
            let _ = s.write_all(r.as_bytes()).await;
            return;
        }
        Some((a, b)) => {
            let e = b.map(|b| b + 1).unwrap_or(len);
            let cr_start = if matches!(fault, Some(Fault::WrongContentRange)) { a + 1 } else { a };
            head.push_str("HTTP/1.1 206 Partial Content\r\n");
            head.push_str(&format!("Content-Range: bytes {}-{}/{}\r\n", cr_start, e - 1, len));
            (a, e)
        }
        None => {
            head.push_str("HTTP/1.1 200 OK\r\n");
            (0, len)
        }
    };
    if route.announce_length {
        head.push_str(&format!("Content-Length: {}\r\n", end - start));
    }
    if route.ranges {
        head.push_str("Accept-Ranges: bytes\r\n");
    }
    if let Some(e) = &route.etag {
        head.push_str(&format!("ETag: {e}\r\n"));
    }
    if let Some(lm) = &route.last_modified {
        head.push_str(&format!("Last-Modified: {lm}\r\n"));
    }
    if let Some(cd) = &route.content_disposition {
        head.push_str(&format!("Content-Disposition: {cd}\r\n"));
    }
    if matches!(fault, Some(Fault::Gzip)) {
        head.push_str("Content-Encoding: gzip\r\n");
    }
    head.push_str(&format!("Date: {date}\r\nContent-Type: application/octet-stream\r\nConnection: close\r\n\r\n"));
    if s.write_all(head.as_bytes()).await.is_err() {
        return;
    }
    let limit = match fault {
        Some(Fault::DropAfter(n)) | Some(Fault::StallAfter(n)) => Some(n),
        _ => None,
    };
    let mut pos = start;
    let chunk = 16 * 1024u64;
    let t0 = std::time::Instant::now();
    let mut sent = 0u64;
    while pos < end {
        if let Some(l) = limit {
            if sent >= l {
                break;
            }
        }
        let mut n = chunk.min(end - pos);
        if let Some(l) = limit {
            n = n.min(l - sent);
        }
        if s.write_all(&route.body[pos as usize..(pos + n) as usize]).await.is_err() {
            return;
        }
        pos += n;
        sent += n;
        if let Some(rate) = route.rate {
            let due = Duration::from_secs_f64(sent as f64 / rate as f64);
            let el = t0.elapsed();
            if due > el {
                tokio::select! {
                    _ = tokio::time::sleep(due - el) => {}
                    _ = stop.changed() => return,
                }
            }
        }
    }
    let _ = s.flush().await;
    if let Some(Fault::StallAfter(_)) = fault {
        let _ = stop.changed().await;
        return;
    }
    if let Some(Fault::DropAfter(_)) = fault {
        return; // dropping the socket closes the connection mid-body
    }
    let _ = s.shutdown().await;
}
