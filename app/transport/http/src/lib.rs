//! HTTP/HTTPS transport adapter (spec §4.1, §4.2 step 5, §6.2, §10).
//!
//! - HTTP/1.1 and HTTP/2 (ALPN) over hyper, HTTP/3 over quinn when the origin
//!   advertises it with `Alt-Svc` (see [`h3client`]).
//! - Every job gets its own [`HttpSession`] with its own connection pool: connections
//!   are reused inside a job (keep-alive) but never shared between jobs.
//! - Spec 1.3 / ADR 0007: a download stream gets its **own physical connection** on every
//!   protocol. HTTP/2 and HTTP/3 connections carry at most `max_streams_per_connection`
//!   (D: 1) concurrent requests, so parallel ranges are not squeezed into one TCP/QUIC
//!   congestion window (per-connection server caps and loss hit each connection alone).
//! - One `GET` with `Range: bytes=<offset>-` + `Accept-Encoding: identity` acts as
//!   resolve + probe + open, so no request is wasted.
//!
//! Security: TLS + hostname verification is mandatory (Windows certificate store via
//! `rustls-platform-verifier`); redirects are bounded and loop-checked; credentials are
//! never sent to another origin; HTTPS->HTTP downgrades with credentials and unexpected
//! public->private redirects are refused.

mod alt_svc;
pub mod h3client;
pub(crate) mod net;
mod parse;

use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::stream;
use http::header::{self, HeaderMap, HeaderValue};
use http::{Request, StatusCode};
use http_body_util::{BodyExt, Empty};
use hyper::body::Incoming;
use hyper::client::conn::{http1, http2};
use hyper_util::rt::{TokioExecutor, TokioIo};
use rustls::pki_types::CertificateDer;
use rustls::ClientConfig;
use tokio_util::sync::CancellationToken;
use url::Url;

use hg_core::recovery::parse_retry_after;
use hg_core::resource::{is_strong_etag, last_modified_is_strong};
use hg_transport_contract::redact::redact_url;
use hg_transport_contract::{
    ByteStream, Capabilities, ErrorClass, OpenRequest, OpenedTransfer, Protocol, ResourceDescriptor,
    ResourceIdentity, TransportAdapter, TransportError, TransportSession,
};

pub use net::{default_scope, NetScope};
pub use parse::{parse_content_range, ContentRange};

/// Classifies an IP address as public or private (overridable for tests).
pub type ScopeFn = Arc<dyn Fn(IpAddr) -> NetScope + Send + Sync>;

#[derive(Clone)]
pub enum TlsRoots {
    /// Windows certificate store (production).
    Platform,
    /// Windows store plus extra roots (tests with a local CA).
    PlatformWithExtra(Vec<CertificateDer<'static>>),
}

#[derive(Clone)]
pub struct HttpConfig {
    pub connect_timeout: Duration,
    /// Time allowed for response headers.
    pub response_timeout: Duration,
    pub max_redirects: u32,
    pub user_agent: String,
    pub tls_roots: TlsRoots,
    pub scope: ScopeFn,
    /// Offer `h2` via ALPN on HTTPS.
    pub enable_h2: bool,
    /// Use HTTP/3 when the origin advertises it (Alt-Svc) and the engine asks for it.
    pub enable_h3: bool,
    /// Concurrent requests per HTTP/2 or HTTP/3 connection (D: 1 = one connection per
    /// download stream, Spec 1.3).
    pub max_streams_per_connection: usize,
}

impl Default for HttpConfig {
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(10),
            response_timeout: Duration::from_secs(30),
            max_redirects: 10,
            user_agent: concat!("HyperGrab/", env!("CARGO_PKG_VERSION")).to_string(),
            tls_roots: TlsRoots::Platform,
            scope: Arc::new(default_scope),
            enable_h2: true,
            enable_h3: true,
            max_streams_per_connection: 1,
        }
    }
}

fn err(class: ErrorClass, msg: impl Into<String>) -> TransportError {
    TransportError::new(class, msg)
}

// ADR 0010 / docs/spec/01-network-transport.md §5: large receive windows for high-BDP paths.
/// HTTP/2 initial stream window (bytes).
pub const H2_STREAM_WINDOW: u32 = 4 << 20;
/// HTTP/2 initial connection window (bytes).
pub const H2_CONN_WINDOW: u32 = 16 << 20;
/// HTTP/2 max frame size (bytes).
pub const H2_MAX_FRAME: u32 = 64 << 10;
/// HTTP/1.1 read buffer upper bound (bytes).
pub const H1_MAX_BUF: usize = 2 << 20;
/// HTTP/3 per-stream / per-connection receive window (bytes).
pub const H3_STREAM_WINDOW: u32 = 8 << 20;
pub const H3_CONN_WINDOW: u32 = 16 << 20;
/// Session DNS + winning address family cache lifetime.
pub const DNS_CACHE_TTL: Duration = Duration::from_secs(60);
/// TLS client session cache entries (shared by all sessions).
pub const TLS_SESSION_CACHE: usize = 256;

pub(crate) struct Shared {
    cfg: HttpConfig,
    tls_h1: Arc<ClientConfig>,
    tls_h2: Arc<ClientConfig>,
    alt_svc: alt_svc::AltSvcCache,
    h3: Option<h3client::H3Client>,
}

/// The adapter. Cheap to share; per-job state lives in [`HttpSession`].
pub struct HttpTransport {
    shared: Arc<Shared>,
}

fn tls_config(cfg: &HttpConfig, alpn: &[&[u8]]) -> Result<ClientConfig, TransportError> {
    // ring provider: builds with the bundled MinGW toolchain (aws-lc-rs needs cmake/nasm).
    // See docs/adr/0002-rustls-ring-provider.md.
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let verifier = match &cfg.tls_roots {
        TlsRoots::Platform => rustls_platform_verifier::Verifier::new(provider.clone()),
        TlsRoots::PlatformWithExtra(r) => {
            rustls_platform_verifier::Verifier::new_with_extra_roots(r.iter().cloned(), provider.clone())
        }
    }
    .map_err(|e| err(ErrorClass::Tls, format!("TLS verifier init: {e}")))?;
    let mut tls = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| err(ErrorClass::Tls, format!("TLS config: {e}")))?
        .dangerous() // only to plug in the *verifying* platform verifier; never disables checks
        .with_custom_certificate_verifier(Arc::new(verifier))
        .with_no_client_auth();
    tls.alpn_protocols = alpn.iter().map(|p| p.to_vec()).collect();
    // ADR 0010: parallel connections 2..32 to the same host resume the TLS session (1-RTT)
    // instead of a full handshake. The config is shared by every session of the adapter.
    tls.resumption = rustls::client::Resumption::in_memory_sessions(TLS_SESSION_CACHE);
    Ok(tls)
}

impl HttpTransport {
    pub fn new(cfg: HttpConfig) -> Result<Self, TransportError> {
        let tls_h1 = Arc::new(tls_config(&cfg, &[b"http/1.1"])?);
        let tls_h2 = Arc::new(tls_config(&cfg, &[b"h2", b"http/1.1"])?);
        let h3 = if cfg.enable_h3 { Some(h3client::H3Client::new(tls_config(&cfg, &[b"h3"])?)?) } else { None };
        Ok(Self { shared: Arc::new(Shared { cfg, tls_h1, tls_h2, alt_svc: Default::default(), h3 }) })
    }
}

#[async_trait]
impl TransportAdapter for HttpTransport {
    fn name(&self) -> &'static str {
        "http"
    }

    fn schemes(&self) -> &'static [&'static str] {
        &["http", "https"]
    }

    async fn open(&self, req: OpenRequest, cancel: CancellationToken) -> Result<OpenedTransfer, TransportError> {
        HttpSession::new(self.shared.clone()).open(req, cancel).await
    }

    fn create_session(&self) -> Option<Arc<dyn TransportSession>> {
        Some(Arc::new(HttpSession::new(self.shared.clone())))
    }
}

// ------------------------------------------------------------------ session

/// Counts in-flight requests on a multiplexed connection; released on drop.
#[derive(Debug)]
pub(crate) struct ConnLease(Arc<AtomicUsize>);

impl ConnLease {
    pub(crate) fn try_take(load: &Arc<AtomicUsize>, max: usize) -> Option<Self> {
        load.try_update(Ordering::AcqRel, Ordering::Acquire, |n| (n < max).then_some(n + 1))
            .ok()
            .map(|_| Self(load.clone()))
    }
}

impl Drop for ConnLease {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

struct H2Conn {
    sender: http2::SendRequest<Empty<Bytes>>,
    load: Arc<AtomicUsize>,
}

#[derive(Default)]
struct OriginPool {
    h1_idle: Vec<http1::SendRequest<Empty<Bytes>>>,
    h2: Vec<H2Conn>,
    /// Scope of the addresses this origin resolved to (SSRF checks for pooled reuse).
    scope: Option<NetScope>,
}

#[derive(Default)]
struct SessionState {
    pools: HashMap<String, OriginPool>,
    prefs: HashMap<String, Protocol>,
    /// ADR 0010: `host:port` -> (resolved at, addresses). Dropped on connect failure.
    dns: HashMap<String, (Instant, Vec<SocketAddr>)>,
    /// ADR 0010: `host:port` -> last winning family (true = IPv6).
    winner_v6: HashMap<String, bool>,
}

fn dns_key(u: &Url) -> String {
    format!("{}:{}", u.host_str().unwrap_or(""), u.port_or_known_default().unwrap_or(0))
}

/// Per-job HTTP session with its own connection pool.
pub struct HttpSession {
    shared: Arc<Shared>,
    state: Arc<Mutex<SessionState>>,
    h3_pool: h3client::H3Pool,
}

fn origin_key(u: &Url) -> String {
    format!("{}://{}", u.scheme(), net::host_header(u))
}

enum Sender {
    H1(http1::SendRequest<Empty<Bytes>>),
    H2(http2::SendRequest<Empty<Bytes>>, ConnLease),
}

/// Response head + body source, independent of the protocol.
struct RawResponse {
    status: StatusCode,
    headers: HeaderMap,
    protocol: Protocol,
    body: RawBody,
    /// Keeps the multiplexed connection's slot busy until the body is dropped.
    lease: Option<ConnLease>,
}

enum RawBody {
    Hyper { body: Incoming, on_eof: Option<Box<dyn FnOnce() + Send>> },
    Stream(ByteStream),
}

fn header_str(h: &HeaderMap, name: header::HeaderName) -> Option<String> {
    h.get(name).and_then(|v| v.to_str().ok()).map(|s| s.trim().to_string())
}

fn has_credentials(req: &OpenRequest) -> bool {
    req.auth.as_ref().map(|a| !a.is_empty()).unwrap_or(false) || !req.url.username().is_empty()
}

fn classify_hyper(e: &hyper::Error) -> TransportError {
    if e.is_incomplete_message() {
        return err(ErrorClass::ShortBody, "connection closed before message completed");
    }
    if e.is_timeout() {
        return err(ErrorClass::Timeout, "timeout");
    }
    if e.is_parse() || e.is_parse_status() {
        return err(ErrorClass::ProtocolViolation, format!("malformed HTTP response: {e}"));
    }
    err(ErrorClass::Network, format!("HTTP: {e}"))
}

impl HttpSession {
    fn new(shared: Arc<Shared>) -> Self {
        Self { shared, state: Arc::new(Mutex::new(SessionState::default())), h3_pool: Default::default() }
    }

    /// Resolve through the session DNS cache (TTL 60 s, ADR 0010), ordered so the address
    /// family that won the last connection is tried first.
    async fn resolve_cached(&self, url: &Url) -> Result<Vec<SocketAddr>, TransportError> {
        let key = dns_key(url);
        let cached = {
            let st = self.state.lock().unwrap();
            st.dns
                .get(&key)
                .filter(|(t, _)| t.elapsed() < DNS_CACHE_TTL)
                .map(|(_, v)| net::prefer_family(v, st.winner_v6.get(&key).copied()))
        };
        if let Some(v) = cached {
            return Ok(v);
        }
        let v = net::resolve(url, self.shared.cfg.connect_timeout).await?;
        let mut st = self.state.lock().unwrap();
        st.dns.insert(key.clone(), (Instant::now(), v.clone()));
        Ok(net::prefer_family(&v, st.winner_v6.get(&key).copied()))
    }

    fn dns_connected(&self, url: &Url, peer: SocketAddr) {
        self.state.lock().unwrap().winner_v6.insert(dns_key(url), peer.is_ipv6());
    }

    fn dns_failed(&self, url: &Url) {
        let key = dns_key(url);
        let mut st = self.state.lock().unwrap();
        st.dns.remove(&key);
        st.winner_v6.remove(&key);
    }

    fn preferred(&self, url: &Url, req: &OpenRequest) -> Option<Protocol> {
        req.protocol.or_else(|| self.state.lock().unwrap().prefs.get(&origin_key(url)).copied())
    }

    fn build_headers(
        &self,
        b: http::request::Builder,
        req: &OpenRequest,
        send_auth: bool,
    ) -> Result<http::request::Builder, TransportError> {
        let mut b = b
            .header(header::USER_AGENT, &self.shared.cfg.user_agent)
            .header(header::ACCEPT, "*/*")
            .header(header::ACCEPT_ENCODING, "identity")
            .header(header::RANGE, hg_core::scheduler::interval::http_range_header(req.offset, req.end));
        if req.offset > 0 || req.end.is_some() {
            if let Some(v) = &req.if_range {
                b = b.header(header::IF_RANGE, v);
            }
        }
        if send_auth {
            if let Some(a) = &req.auth {
                if let Some(v) = &a.authorization {
                    let mut hv = HeaderValue::from_str(v.expose())
                        .map_err(|_| err(ErrorClass::InvalidUrl, "invalid authorization value"))?;
                    hv.set_sensitive(true);
                    b = b.header(header::AUTHORIZATION, hv);
                }
                if let Some(v) = &a.cookie {
                    let mut hv =
                        HeaderValue::from_str(v.expose()).map_err(|_| err(ErrorClass::InvalidUrl, "invalid cookie value"))?;
                    hv.set_sensitive(true);
                    b = b.header(header::COOKIE, hv);
                }
            }
        }
        Ok(b)
    }

    /// Reuse a pooled connection or open a new one. Enforces the SSRF rule.
    async fn sender(
        &self,
        url: &Url,
        pref: Option<Protocol>,
        initial_scope: &mut Option<NetScope>,
        cancel: &CancellationToken,
    ) -> Result<Sender, TransportError> {
        let key = origin_key(url);
        let https = url.scheme() == "https";
        let want_h2 = https && self.shared.cfg.enable_h2 && pref != Some(Protocol::Http1);
        // 1) Pooled.
        let pooled_scope = {
            let mut st = self.state.lock().unwrap();
            let pool = st.pools.entry(key.clone()).or_default();
            let scope = pool.scope;
            let mut found = None;
            if want_h2 {
                pool.h2.retain(|c| !c.sender.is_closed());
                let max = self.shared.cfg.max_streams_per_connection.max(1);
                for c in &pool.h2 {
                    if let Some(lease) = ConnLease::try_take(&c.load, max) {
                        found = Some(Sender::H2(c.sender.clone(), lease));
                        break;
                    }
                }
            }
            if found.is_none() && pref != Some(Protocol::Http2) {
                while let Some(s) = pool.h1_idle.pop() {
                    if s.is_ready() {
                        found = Some(Sender::H1(s));
                        break;
                    }
                }
            }
            found.map(|f| (f, scope))
        };
        if let Some((s, scope)) = pooled_scope {
            self.check_scope(url, scope.unwrap_or(NetScope::Public), initial_scope)?;
            return Ok(s);
        }
        // 2) New connection.
        let addrs = self.resolve_cached(url).await?;
        let scope = if addrs.iter().any(|a| (self.shared.cfg.scope)(a.ip()) == NetScope::Private) {
            NetScope::Private
        } else {
            NetScope::Public
        };
        self.check_scope(url, scope, initial_scope)?;
        let tls = if want_h2 { &self.shared.tls_h2 } else { &self.shared.tls_h1 };
        let (io, is_h2, peer) = match net::connect(url, &addrs, self.shared.cfg.connect_timeout, tls, cancel).await {
            Ok(x) => x,
            Err(e) => {
                self.dns_failed(url);
                return Err(e);
            }
        };
        self.dns_connected(url, peer);
        let io = TokioIo::new(io);
        if is_h2 {
            // ADR 0010: never the RFC 64 KiB default window (caps ~640 KiB/s at 100 ms RTT).
            // hyper 1.x: `adaptive_window(true)` resets both windows to 64 KiB and grows them
            // by BDP pings, and setting a window size turns adaptive off — they are mutually
            // exclusive. Fixed 4 / 16 MiB windows are used (full speed from the first RTT).
            let (sender, conn) = http2::Builder::new(TokioExecutor::new())
                .initial_stream_window_size(H2_STREAM_WINDOW)
                .initial_connection_window_size(H2_CONN_WINDOW)
                .max_frame_size(H2_MAX_FRAME)
                .handshake(io)
                .await
                .map_err(|e| err(ErrorClass::Network, format!("HTTP/2 handshake: {e}")))?;
            tokio::spawn(async move {
                let _ = conn.await;
            });
            let load = Arc::new(AtomicUsize::new(0));
            let lease = ConnLease::try_take(&load, usize::MAX).expect("fresh connection");
            let mut st = self.state.lock().unwrap();
            let pool = st.pools.entry(key).or_default();
            pool.scope = Some(scope);
            pool.h2.push(H2Conn { sender: sender.clone(), load });
            Ok(Sender::H2(sender, lease))
        } else {
            let (sender, conn) = http1::Builder::new()
                .max_buf_size(H1_MAX_BUF)
                .handshake(io)
                .await
                .map_err(|e| err(ErrorClass::Network, format!("HTTP handshake: {e}")))?;
            tokio::spawn(async move {
                let _ = conn.await;
            });
            self.state.lock().unwrap().pools.entry(key).or_default().scope = Some(scope);
            Ok(Sender::H1(sender))
        }
    }

    fn check_scope(&self, url: &Url, scope: NetScope, initial: &mut Option<NetScope>) -> Result<(), TransportError> {
        match initial {
            None => *initial = Some(scope),
            Some(NetScope::Public) if scope == NetScope::Private => {
                return Err(err(
                    ErrorClass::RedirectBlocked,
                    format!("redirect from a public origin to a private/loopback address blocked ({})", redact_url(url)),
                ));
            }
            _ => {}
        }
        Ok(())
    }

    async fn send_once(
        &self,
        url: &Url,
        req: &OpenRequest,
        send_auth: bool,
        initial_scope: &mut Option<NetScope>,
        cancel: &CancellationToken,
    ) -> Result<RawResponse, TransportError> {
        let pref = self.preferred(url, req);
        // HTTP/3 only when asked for and advertised by the origin.
        if pref == Some(Protocol::Http3) && url.scheme() == "https" {
            if let (Some(h3), Some(port)) = (&self.shared.h3, self.shared.alt_svc.h3_port(&origin_key(url))) {
                let b = self.build_headers(Request::builder().method("GET").uri(url.as_str()), req, send_auth)?;
                let request = b.body(()).map_err(|e| err(ErrorClass::InvalidUrl, format!("request build: {e}")))?;
                // Same SSRF rule as TCP.
                let addrs = self.resolve_cached(url).await?;
                let scope = if addrs.iter().any(|a| (self.shared.cfg.scope)(a.ip()) == NetScope::Private) {
                    NetScope::Private
                } else {
                    NetScope::Public
                };
                self.check_scope(url, scope, initial_scope)?;
                let max = self.shared.cfg.max_streams_per_connection.max(1);
                let fut = h3.send(&self.h3_pool, url, port, &addrs, request, max, cancel.clone());
                let r = tokio::select! {
                    r = tokio::time::timeout(self.shared.cfg.response_timeout, fut) => r
                        .map_err(|_| err(ErrorClass::Timeout, "timed out waiting for HTTP/3 response headers"))
                        .and_then(|r| r),
                    _ = cancel.cancelled() => return Err(TransportError::cancelled()),
                };
                let r = match r {
                    Ok(r) => r,
                    Err(e) => {
                        if e.class != ErrorClass::Cancelled {
                            self.dns_failed(url);
                        }
                        return Err(e);
                    }
                };
                return Ok(RawResponse {
                    status: r.0,
                    headers: r.1,
                    protocol: Protocol::Http3,
                    body: RawBody::Stream(r.2),
                    lease: None,
                });
            }
        }
        let sender = self.sender(url, pref, initial_scope, cancel).await?;
        let target = &url[url::Position::BeforePath..url::Position::AfterQuery];
        let target = if target.is_empty() { "/" } else { target };
        let fut: std::pin::Pin<Box<dyn std::future::Future<Output = _> + Send>>;
        let protocol;
        let mut h1_back = None;
        let mut lease = None;
        match sender {
            Sender::H1(mut s) => {
                let b = Request::builder().method("GET").uri(target).header(header::HOST, net::host_header(url));
                let request = self
                    .build_headers(b, req, send_auth)?
                    .body(Empty::new())
                    .map_err(|e| err(ErrorClass::InvalidUrl, format!("request build: {e}")))?;
                let (tx, rx) = tokio::sync::oneshot::channel();
                fut = Box::pin(async move {
                    let r = s.send_request(request).await;
                    let _ = tx.send(s);
                    r
                });
                h1_back = Some(rx);
                protocol = Protocol::Http1;
            }
            Sender::H2(mut s, l) => {
                lease = Some(l);
                let b = Request::builder().method("GET").uri(url.as_str()).version(http::Version::HTTP_2);
                let request = self
                    .build_headers(b, req, send_auth)?
                    .body(Empty::new())
                    .map_err(|e| err(ErrorClass::InvalidUrl, format!("request build: {e}")))?;
                fut = Box::pin(async move { s.send_request(request).await });
                protocol = Protocol::Http2;
            }
        }
        let resp = tokio::select! {
            r = tokio::time::timeout(self.shared.cfg.response_timeout, fut) => match r {
                Err(_) => return Err(err(ErrorClass::Timeout, "timed out waiting for response headers")),
                Ok(Err(e)) => return Err(classify_hyper(&e)),
                Ok(Ok(resp)) => resp,
            },
            _ = cancel.cancelled() => return Err(TransportError::cancelled()),
        };
        if let Some(v) = resp.headers().get("alt-svc").and_then(|v| v.to_str().ok()) {
            self.shared.alt_svc.record(&origin_key(url), v);
        }
        // Return an HTTP/1.1 connection to this job's pool once the body is fully read.
        let on_eof: Option<Box<dyn FnOnce() + Send>> = match h1_back {
            Some(mut rx) => {
                let reusable = !resp
                    .headers()
                    .get(header::CONNECTION)
                    .and_then(|v| v.to_str().ok())
                    .map(|v| v.eq_ignore_ascii_case("close"))
                    .unwrap_or(false);
                let state = self.state.clone();
                let key = origin_key(url);
                Some(Box::new(move || {
                    if let (true, Ok(s)) = (reusable, rx.try_recv()) {
                        let mut st = state.lock().unwrap();
                        st.pools.entry(key).or_default().h1_idle.push(s);
                    }
                }))
            }
            None => None,
        };
        let (parts, body) = resp.into_parts();
        Ok(RawResponse {
            status: parts.status,
            headers: parts.headers,
            protocol,
            body: RawBody::Hyper { body, on_eof },
            lease,
        })
    }
}

#[async_trait]
impl TransportSession for HttpSession {
    async fn open(&self, req: OpenRequest, cancel: CancellationToken) -> Result<OpenedTransfer, TransportError> {
        let auth_origin = req.auth_scope.as_ref().unwrap_or(&req.url).origin();
        let carries_creds = has_credentials(&req);
        let mut url = req.url.clone();
        let mut visited: HashSet<String> = HashSet::from([url.as_str().to_string()]);
        let mut hops = 0u32;
        let mut initial_scope: Option<NetScope> = None;
        let mut auth_allowed = true;

        loop {
            if !matches!(url.scheme(), "http" | "https") {
                return Err(err(ErrorClass::UnsupportedProtocol, format!("redirect to unsupported scheme `{}`", url.scheme())));
            }
            let send_auth = auth_allowed && url.origin() == auth_origin;
            let resp = self.send_once(&url, &req, send_auth, &mut initial_scope, &cancel).await?;
            let status = resp.status;
            let headers = &resp.headers;

            if status.is_redirection() && status != StatusCode::NOT_MODIFIED {
                let loc = header_str(headers, header::LOCATION)
                    .ok_or_else(|| err(ErrorClass::ProtocolViolation, format!("{status} without Location")))?;
                let next = url.join(&loc).map_err(|_| err(ErrorClass::ProtocolViolation, "invalid redirect Location"))?;
                hops += 1;
                if hops > self.shared.cfg.max_redirects {
                    return Err(err(
                        ErrorClass::TooManyRedirects,
                        format!("more than {} redirects", self.shared.cfg.max_redirects),
                    ));
                }
                if !visited.insert(next.as_str().to_string()) {
                    return Err(err(ErrorClass::RedirectLoop, format!("redirect loop at {}", redact_url(&next))));
                }
                if url.scheme() == "https" && next.scheme() == "http" && carries_creds {
                    return Err(err(ErrorClass::RedirectBlocked, "HTTPS to HTTP downgrade with credentials refused"));
                }
                if next.origin() != auth_origin {
                    // Never forward Authorization/Cookie to another origin, even if we come back.
                    auth_allowed = false;
                }
                tracing::debug!(from = %redact_url(&url), to = %redact_url(&next), "redirect");
                url = next;
                continue;
            }

            return match status.as_u16() {
                200 | 206 => {
                    let alt = if self.shared.h3.is_some() && self.shared.alt_svc.h3_port(&origin_key(&url)).is_some() {
                        vec![Protocol::Http3]
                    } else {
                        vec![]
                    };
                    build_transfer(&req, &url, resp, alt, cancel)
                }
                401 | 403 => Err(err(ErrorClass::AuthRequired { status: status.as_u16() }, format!("HTTP {status}"))),
                404 | 410 => Err(err(ErrorClass::NotFound { status: status.as_u16() }, format!("HTTP {status}"))),
                416 => {
                    let total = header_str(headers, header::CONTENT_RANGE)
                        .and_then(|v| parse_content_range(&v))
                        .and_then(|cr| cr.total);
                    Err(err(ErrorClass::RangeNotSatisfiable { total }, "HTTP 416 Range Not Satisfiable"))
                }
                429 | 503 => {
                    let ra = header_str(headers, header::RETRY_AFTER)
                        .and_then(|v| parse_retry_after(&v, std::time::SystemTime::now()));
                    if status.as_u16() == 503 && ra.is_none() {
                        Err(err(ErrorClass::ServerTransient { status: Some(503) }, "HTTP 503"))
                    } else {
                        Err(err(ErrorClass::RateLimited { retry_after: ra }, format!("HTTP {status}")))
                    }
                }
                408 | 500 | 502 | 504 => {
                    Err(err(ErrorClass::ServerTransient { status: Some(status.as_u16()) }, format!("HTTP {status}")))
                }
                s if s >= 500 => Err(err(ErrorClass::ServerTransient { status: Some(s) }, format!("HTTP {status}"))),
                _ => Err(err(ErrorClass::Other, format!("unexpected HTTP status {status}"))),
            };
        }
    }

    fn candidate_protocols(&self, url: &Url) -> Vec<Protocol> {
        if url.scheme() != "https" {
            return vec![Protocol::Http1];
        }
        let mut v = Vec::new();
        if self.shared.cfg.enable_h2 {
            v.push(Protocol::Http2);
        }
        v.push(Protocol::Http1);
        if self.shared.h3.is_some() && self.shared.alt_svc.h3_port(&origin_key(url)).is_some() {
            v.push(Protocol::Http3);
        }
        v
    }

    fn set_protocol(&self, url: &Url, p: Option<Protocol>) {
        let mut st = self.state.lock().unwrap();
        match p {
            Some(p) => st.prefs.insert(origin_key(url), p),
            None => st.prefs.remove(&origin_key(url)),
        };
    }

    fn close(&self) {
        self.state.lock().unwrap().pools.clear();
        self.h3_pool.clear();
    }
}

fn build_transfer(
    req: &OpenRequest,
    final_url: &Url,
    resp: RawResponse,
    alt_protocols: Vec<Protocol>,
    cancel: CancellationToken,
) -> Result<OpenedTransfer, TransportError> {
    let h = &resp.headers;
    let status = resp.status;
    let content_encoding = header_str(h, header::CONTENT_ENCODING).filter(|v| !v.eq_ignore_ascii_case("identity"));
    if let Some(ce) = &content_encoding {
        // We asked for identity; a transformed body cannot be safely written or resumed (T04).
        return Err(err(ErrorClass::ProtocolViolation, format!("unexpected Content-Encoding `{ce}`")));
    }
    let content_length = match header_str(h, header::CONTENT_LENGTH) {
        Some(v) => Some(v.parse::<u64>().map_err(|_| err(ErrorClass::ProtocolViolation, "invalid Content-Length"))?),
        None => None,
    };
    let etag = header_str(h, header::ETAG);
    let last_modified = header_str(h, header::LAST_MODIFIED);
    let date = header_str(h, header::DATE);
    let etag_is_strong = etag.as_deref().map(is_strong_etag).unwrap_or(false);
    let lm_strong = last_modified.as_deref().map(|lm| last_modified_is_strong(lm, date.as_deref())).unwrap_or(false);

    let (body_offset, body_len, size, ranged) = if status == StatusCode::PARTIAL_CONTENT {
        let cr = header_str(h, header::CONTENT_RANGE)
            .and_then(|v| parse_content_range(&v))
            .ok_or_else(|| err(ErrorClass::ProtocolViolation, "206 without a valid Content-Range"))?;
        let (first, last) = cr.range.ok_or_else(|| err(ErrorClass::ProtocolViolation, "206 with unsatisfied Content-Range"))?;
        if first != req.offset {
            return Err(err(
                ErrorClass::ProtocolViolation,
                format!("Content-Range starts at {first}, requested {}", req.offset),
            ));
        }
        if let Some(end) = req.end {
            if last + 1 > end {
                return Err(err(ErrorClass::ProtocolViolation, "Content-Range exceeds requested range"));
            }
        }
        if let Some(t) = cr.total {
            if last >= t {
                return Err(err(ErrorClass::ProtocolViolation, "Content-Range beyond total length"));
            }
        }
        let len = last - first + 1;
        if let Some(cl) = content_length {
            if cl != len {
                return Err(err(ErrorClass::ProtocolViolation, "Content-Length disagrees with Content-Range"));
            }
        }
        (first, Some(len), cr.total, true)
    } else {
        (0, content_length, content_length, false)
    };

    let strong = etag_is_strong || lm_strong;
    let capabilities = Capabilities {
        known_size: size.is_some(),
        random_access: ranged,
        resumable: ranged && strong,
        parallelizable: ranged && strong && size.is_some(),
        stable_identity: strong,
        expected_hashes: false,
        multi_file: false,
        live: false,
    };
    let descriptor = ResourceDescriptor {
        requested_url: req.url.clone(),
        final_url: final_url.clone(),
        size,
        identity: ResourceIdentity { size, etag, last_modified },
        etag_is_strong,
        last_modified_is_strong: lm_strong,
        content_type: header_str(h, header::CONTENT_TYPE),
        content_disposition: header_str(h, header::CONTENT_DISPOSITION),
        content_encoding: None,
        expected_hash: None,
        capabilities,
        protocol: resp.protocol,
        alt_protocols,
    };
    let stream = match resp.body {
        RawBody::Hyper { body, on_eof } => body_stream(body, body_len, on_eof, cancel),
        RawBody::Stream(s) => length_checked(s, body_len),
    };
    let stream = match resp.lease {
        Some(lease) => hold_lease(stream, lease),
        None => stream,
    };
    Ok(OpenedTransfer { descriptor, body_offset, body_len, stream })
}

fn body_stream(
    body: Incoming,
    expected: Option<u64>,
    on_eof: Option<Box<dyn FnOnce() + Send>>,
    cancel: CancellationToken,
) -> ByteStream {
    struct St {
        body: Incoming,
        got: u64,
        expected: Option<u64>,
        cancel: CancellationToken,
        done: bool,
        on_eof: Option<Box<dyn FnOnce() + Send>>,
    }
    let st = St { body, got: 0, expected, cancel, done: false, on_eof };
    Box::pin(stream::unfold(st, |mut st| async move {
        if st.done {
            return None;
        }
        loop {
            let frame = tokio::select! {
                f = st.body.frame() => f,
                _ = st.cancel.cancelled() => {
                    st.done = true;
                    return Some((Err(TransportError::cancelled()), st));
                }
            };
            match frame {
                None => {
                    st.done = true;
                    if let Some(e) = st.expected {
                        if st.got < e {
                            let m = format!("body ended after {} of {} bytes", st.got, e);
                            return Some((Err(err(ErrorClass::ShortBody, m)), st));
                        }
                    }
                    if let Some(f) = st.on_eof.take() {
                        f();
                    }
                    return None;
                }
                Some(Err(e)) => {
                    st.done = true;
                    return Some((Err(classify_hyper(&e)), st));
                }
                Some(Ok(f)) => {
                    if let Ok(data) = f.into_data() {
                        if data.is_empty() {
                            continue;
                        }
                        st.got += data.len() as u64;
                        return Some((Ok(data), st));
                    }
                }
            }
        }
    }))
}

/// Keep `lease` alive for as long as the body stream exists.
fn hold_lease(inner: ByteStream, lease: ConnLease) -> ByteStream {
    use futures_util::StreamExt;
    Box::pin(inner.map(move |item| {
        let _keep = &lease;
        item
    }))
}

/// Enforce the announced length on a protocol-agnostic stream.
fn length_checked(inner: ByteStream, expected: Option<u64>) -> ByteStream {
    use futures_util::StreamExt;
    let st = (inner, 0u64, false);
    Box::pin(stream::unfold(st, move |(mut s, mut got, done)| async move {
        if done {
            return None;
        }
        match s.next().await {
            Some(Ok(b)) => {
                got += b.len() as u64;
                Some((Ok(b), (s, got, false)))
            }
            Some(Err(e)) => Some((Err(e), (s, got, true))),
            None => match expected {
                Some(e) if got < e => {
                    let m = format!("body ended after {got} of {e} bytes");
                    Some((Err(err(ErrorClass::ShortBody, m)), (s, got, true)))
                }
                _ => None,
            },
        }
    }))
}

#[allow(dead_code)]
fn _assert_send() {
    fn is_send<T: Send + Sync>() {}
    is_send::<HttpSession>();
    let _ = Instant::now();
}
