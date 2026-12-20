//! Controllable multi-protocol (HTTP/1.1, HTTP/2 TLS, HTTP/3 QUIC) server **strictly for
//! tests and benchmarks** (spec §11.2, Phase 2.5).
//!
//! Supports:
//! - Deterministic fixtures with known SHA-256
//! - HTTP/1.1 Keep-Alive, HTTP/2 (`h2` ALPN), and HTTP/3 (`quinn` + `h3` advertised via `Alt-Svc`)
//! - Per-stream rate cap (`per_stream_bps`), per-**connection** cap (`per_conn_bps`, shared by
//!   every request multiplexed on one TCP/QUIC connection), shared global link cap (`global_bps`),
//!   artificial RTT (`rtt`), deterministic/probabilistic stream drop (`drop_every_n`),
//!   and `429 Too Many Requests` with `Retry-After` when concurrent requests exceed `rate_limit_above`.

use std::convert::Infallible;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures_util::stream;
use futures_util::Stream;
use http::header;
use http::{Request, Response, StatusCode};
use http_body_util::{BodyExt, StreamBody};
use hyper::body::{Body, Frame, Incoming};
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use tokio::net::TcpListener;
use tokio::sync::watch;

#[derive(Clone)]
pub struct ShapingConfig {
    pub body: Bytes,
    pub etag: Option<String>,
    pub ranges: bool,
    /// Per-stream throughput ceiling in bytes/s (`None` = unlimited).
    pub per_stream_bps: Option<u64>,
    /// Per-connection ceiling in bytes/s, shared by all requests on one TCP/QUIC connection
    /// (models servers/CDNs that throttle per connection, and a single TCP flow limited by
    /// RTT/loss). `None` = unlimited.
    pub per_conn_bps: Option<u64>,
    /// Shared global throughput ceiling across all active streams (`None` = unlimited).
    pub global_bps: Option<u64>,
    /// Simulated round-trip delay before response headers.
    pub rtt: Duration,
    /// Return `429 Retry-After: 1` when active streams exceed this threshold.
    pub rate_limit_above: Option<usize>,
    /// Drop every Nth range stream mid-transfer (simulates loss / reset).
    pub drop_every_n: Option<u64>,
    /// A bottleneck shared with other servers (e.g. the user's Internet link). When set,
    /// it replaces `global_bps`.
    pub link: Option<SharedLink>,
}

/// Bandwidth shared by several test servers: a virtual-time reservation queue.
#[derive(Clone)]
pub struct SharedLink {
    pub bps: u64,
    next_free: Arc<Mutex<Instant>>,
}

impl SharedLink {
    pub fn new(bps: u64) -> Self {
        Self { bps, next_free: Arc::new(Mutex::new(Instant::now())) }
    }

    async fn pace(&self, bytes: usize) {
        let wait = {
            let now = Instant::now();
            let mut nf = self.next_free.lock().unwrap();
            let burst = Duration::from_millis(20);
            let start = if *nf + burst < now { now - burst } else { *nf };
            *nf = start + Duration::from_secs_f64(bytes as f64 / self.bps as f64);
            nf.saturating_duration_since(now)
        };
        if !wait.is_zero() {
            tokio::time::sleep(wait).await;
        }
    }
}

impl ShapingConfig {
    pub fn new(body: Bytes) -> Self {
        Self {
            body,
            etag: Some("\"bench-v1\"".into()),
            ranges: true,
            per_stream_bps: None,
            per_conn_bps: None,
            global_bps: None,
            rtt: Duration::ZERO,
            rate_limit_above: None,
            drop_every_n: None,
            link: None,
        }
    }
}

struct GlobalBucket {
    last: Instant,
}

pub struct ServerStats {
    pub requests: AtomicU64,
    pub h1_requests: AtomicU64,
    pub h2_requests: AtomicU64,
    pub h3_requests: AtomicU64,
    pub active_streams: AtomicUsize,
    pub peak_streams: AtomicUsize,
    pub bytes_sent: AtomicU64,
    pub rate_limited_429: AtomicU64,
    /// Served byte ranges `[start, end)` in request order (for re-download checks).
    pub served_ranges: std::sync::Mutex<Vec<(u64, u64)>>,
}

impl Default for ServerStats {
    fn default() -> Self {
        Self {
            requests: AtomicU64::new(0),
            h1_requests: AtomicU64::new(0),
            h2_requests: AtomicU64::new(0),
            h3_requests: AtomicU64::new(0),
            active_streams: AtomicUsize::new(0),
            peak_streams: AtomicUsize::new(0),
            bytes_sent: AtomicU64::new(0),
            rate_limited_429: AtomicU64::new(0),
            served_ranges: Default::default(),
        }
    }
}

struct Shared {
    cfg: Mutex<ShapingConfig>,
    bucket: Mutex<GlobalBucket>,
    pub stats: ServerStats,
    h3_port: Option<u16>,
}

impl Shared {
    /// Shared link: reserve `bytes` on a virtual timeline and wait until they fit.
    /// (Each byte gets exactly one slot, so N streams share `rate` instead of all
    /// sleeping on the same accumulated debt.)
    async fn pace_global(&self, bytes: usize, rate: u64) {
        let wait = {
            let now = Instant::now();
            let mut b = self.bucket.lock().unwrap();
            let burst = Duration::from_millis(20);
            // `last` = time at which the link becomes free.
            let start = if b.last + burst < now { now - burst } else { b.last };
            b.last = start + Duration::from_secs_f64(bytes as f64 / rate as f64);
            b.last.saturating_duration_since(now)
        };
        if !wait.is_zero() {
            tokio::time::sleep(wait).await;
        }
    }
}

struct StreamGuard(Arc<Shared>);
impl Drop for StreamGuard {
    fn drop(&mut self) {
        self.0.stats.active_streams.fetch_sub(1, Ordering::SeqCst);
    }
}

pub struct BenchServer {
    pub tcp_addr: SocketAddr,
    pub h3_port: Option<u16>,
    pub ca_cert: Option<CertificateDer<'static>>,
    pub tls: bool,
    shared: Arc<Shared>,
    stop: watch::Sender<bool>,
    h3_endpoint: Option<quinn::Endpoint>,
}

impl Drop for BenchServer {
    fn drop(&mut self) {
        let _ = self.stop.send(true);
        if let Some(ep) = &self.h3_endpoint {
            ep.close(0u32.into(), b"done");
        }
    }
}

/// Test-only PKI: a private CA (passed to the client as an extra root) and a
/// `localhost` leaf signed by it. A self-signed leaf is not accepted as a trust anchor
/// by the Windows chain engine, so the CA/leaf split mirrors real deployments.
/// Returns (ca_der, leaf_der, leaf_key).
fn gen_localhost_cert() -> (CertificateDer<'static>, CertificateDer<'static>, PrivateKeyDer<'static>) {
    use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair, KeyUsagePurpose};
    let ca_key = KeyPair::generate().unwrap();
    let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
    ca_params.distinguished_name.push(DnType::CommonName, "HyperGrab Test CA");
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign, KeyUsagePurpose::DigitalSignature];
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();
    let issuer = Issuer::new(ca_params, ca_key);

    let leaf_key = KeyPair::generate().unwrap();
    let mut leaf_params = CertificateParams::new(vec!["localhost".to_string(), "127.0.0.1".to_string()]).unwrap();
    leaf_params.distinguished_name.push(DnType::CommonName, "localhost");
    leaf_params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth];
    let leaf = leaf_params.signed_by(&leaf_key, &issuer).unwrap();
    (
        CertificateDer::from(ca_cert.der().to_vec()),
        CertificateDer::from(leaf.der().to_vec()),
        PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(leaf_key.serialize_der())),
    )
}

impl BenchServer {
    /// Plain HTTP/1.1 (with keep-alive).
    pub async fn start_http1(cfg: ShapingConfig) -> Self {
        Self::start_inner(cfg, false, false, false).await
    }

    /// HTTPS with trusted CA cert offering HTTP/2 (`h2`) and HTTP/1.1 via ALPN.
    pub async fn start_https(cfg: ShapingConfig, enable_h2: bool, enable_h3: bool) -> Self {
        Self::start_inner(cfg, true, enable_h2, enable_h3).await
    }

    async fn start_inner(cfg: ShapingConfig, use_tls: bool, enable_h2: bool, enable_h3: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tcp_addr = listener.local_addr().unwrap();
        let (stop, stop_rx) = watch::channel(false);

        let (ca_cert, tls_acceptor, h3_ep, h3_port) = if use_tls {
            let (ca, cert, key) = gen_localhost_cert();
            #[allow(deprecated)]
            let provider = Arc::new(rustls::crypto::ring::default_provider());
            let mut sc = rustls::ServerConfig::builder_with_provider(provider.clone())
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_no_client_auth()
                .with_single_cert(vec![cert.clone()], key.clone_key())
                .unwrap();
            sc.alpn_protocols = if enable_h2 {
                vec![b"h2".to_vec(), b"http/1.1".to_vec()]
            } else {
                vec![b"http/1.1".to_vec()]
            };
            let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(sc));

            let (ep_opt, port_opt) = if enable_h3 {
                let mut h3_tls = rustls::ServerConfig::builder_with_provider(provider)
                    .with_safe_default_protocol_versions()
                    .unwrap()
                    .with_no_client_auth()
                    .with_single_cert(vec![cert.clone()], key)
                    .unwrap();
                h3_tls.alpn_protocols = vec![b"h3".to_vec()];
                let qsc = quinn::crypto::rustls::QuicServerConfig::try_from(h3_tls).unwrap();
                let server_cfg = quinn::ServerConfig::with_crypto(Arc::new(qsc));
                let ep = quinn::Endpoint::server(server_cfg, "127.0.0.1:0".parse().unwrap()).unwrap();
                let port = ep.local_addr().unwrap().port();
                (Some(ep), Some(port))
            } else {
                (None, None)
            };
            (Some(ca), Some(acceptor), ep_opt, port_opt)
        } else {
            (None, None, None, None)
        };

        let shared = Arc::new(Shared {
            cfg: Mutex::new(cfg),
            bucket: Mutex::new(GlobalBucket { last: Instant::now() }),
            stats: ServerStats::default(),
            h3_port,
        });

        // Spawn TCP (H1 / H2) loop.
        {
            let shared = shared.clone();
            let mut stop_rx = stop_rx.clone();
            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        a = listener.accept() => {
                            let Ok((sock, _)) = a else { continue };
                            let _ = sock.set_nodelay(true);
                            let shared = shared.clone();
                            let tls = tls_acceptor.clone();
                            let conn_link = shared.cfg.lock().unwrap().per_conn_bps.map(SharedLink::new);
                            tokio::spawn(async move {
                                match tls {
                                    Some(acc) => {
                                        let Ok(tls_stream) = acc.accept(sock).await else { return };
                                        let is_h2 = tls_stream.get_ref().1.alpn_protocol() == Some(b"h2".as_slice());
                                        let io = TokioIo::new(tls_stream);
                                        if is_h2 {
                                            let svc = service_fn(move |req: Request<Incoming>| {
                                                let s = shared.clone();
                                                let cl = conn_link.clone();
                                                async move {
                                                    s.stats.h2_requests.fetch_add(1, Ordering::Relaxed);
                                                    Ok::<_, Infallible>(serve_hyper(req, s, cl).await)
                                                }
                                            });
                                            let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                                                .serve_connection(io, svc)
                                                .await;
                                        } else {
                                            let svc = service_fn(move |req: Request<Incoming>| {
                                                let s = shared.clone();
                                                let cl = conn_link.clone();
                                                async move {
                                                    s.stats.h1_requests.fetch_add(1, Ordering::Relaxed);
                                                    Ok::<_, Infallible>(serve_hyper(req, s, cl).await)
                                                }
                                            });
                                            let _ = hyper::server::conn::http1::Builder::new()
                                                .keep_alive(true)
                                                .serve_connection(io, svc)
                                                .await;
                                        }
                                    }
                                    None => {
                                        let io = TokioIo::new(sock);
                                        let svc = service_fn(move |req: Request<Incoming>| {
                                            let s = shared.clone();
                                            let cl = conn_link.clone();
                                            async move {
                                                s.stats.h1_requests.fetch_add(1, Ordering::Relaxed);
                                                Ok::<_, Infallible>(serve_hyper(req, s, cl).await)
                                            }
                                        });
                                        let _ = hyper::server::conn::http1::Builder::new()
                                            .keep_alive(true)
                                            .serve_connection(io, svc)
                                            .await;
                                    }
                                }
                            });
                        }
                        _ = stop_rx.changed() => return,
                    }
                }
            });
        }

        // Spawn QUIC / HTTP/3 loop if enabled.
        if let Some(ep) = h3_ep.clone() {
            let shared = shared.clone();
            let mut stop_rx = stop_rx.clone();
            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        inc = ep.accept() => {
                            let Some(inc) = inc else { return };
                            let shared = shared.clone();
                            tokio::spawn(async move {
                                let Ok(conn) = inc.await else { return };
                                let conn_link = shared.cfg.lock().unwrap().per_conn_bps.map(SharedLink::new);
                                let Ok(mut h3_conn) = h3::server::Connection::new(h3_quinn::Connection::new(conn)).await else { return };
                                while let Ok(Some(resolver)) = h3_conn.accept().await {
                                    let shared = shared.clone();
                                    let cl = conn_link.clone();
                                    tokio::spawn(async move {
                                        let Ok((req, stream)) = resolver.resolve_request().await else { return };
                                        shared.stats.h3_requests.fetch_add(1, Ordering::Relaxed);
                                        serve_h3(req, stream, shared, cl).await;
                                    });
                                }
                            });
                        }
                        _ = stop_rx.changed() => return,
                    }
                }
            });
        }

        Self { tcp_addr, h3_port, ca_cert, tls: use_tls, shared, stop, h3_endpoint: h3_ep }
    }

    pub fn url(&self, path: &str) -> String {
        let scheme = if self.tls { "https" } else { "http" };
        // 127.0.0.1, not `localhost`: Windows answers a refused IPv6 loopback connect slowly,
        // so `localhost` would add ~200–250 ms of Happy Eyeballs fallback to every tool.
        format!("{scheme}://127.0.0.1:{}{path}", self.tcp_addr.port())
    }

    pub fn stats(&self) -> &ServerStats {
        &self.shared.stats
    }

    pub fn update_config<F: FnOnce(&mut ShapingConfig)>(&self, f: F) {
        let mut g = self.shared.cfg.lock().unwrap();
        f(&mut g);
    }

    pub fn reset_stats(&self) {
        let s = &self.shared.stats;
        s.requests.store(0, Ordering::SeqCst);
        s.h1_requests.store(0, Ordering::SeqCst);
        s.h2_requests.store(0, Ordering::SeqCst);
        s.h3_requests.store(0, Ordering::SeqCst);
        s.peak_streams.store(0, Ordering::SeqCst);
        s.bytes_sent.store(0, Ordering::SeqCst);
        s.rate_limited_429.store(0, Ordering::SeqCst);
    }
}

fn parse_range(v: &str, len: u64) -> Option<(u64, Option<u64>)> {
    let r = v.trim().strip_prefix("bytes=")?;
    let (a, b) = r.split_once('-')?;
    let a: u64 = a.trim().parse().ok()?;
    let b = if b.trim().is_empty() { None } else { Some(b.trim().parse::<u64>().ok()?.min(len.saturating_sub(1))) };
    Some((a, b))
}

struct PreparedReply {
    status: StatusCode,
    headers: Vec<(&'static str, String)>,
    slice: Option<Bytes>,
    per_stream_bps: Option<u64>,
    global_bps: Option<u64>,
    link: Option<SharedLink>,
    drop_mid: bool,
    guard: Option<StreamGuard>,
}

async fn prepare<B>(req: &Request<B>, shared: &Arc<Shared>) -> PreparedReply {
    let req_no = shared.stats.requests.fetch_add(1, Ordering::SeqCst) + 1;
    let cur_active = shared.stats.active_streams.fetch_add(1, Ordering::SeqCst) + 1;
    shared.stats.peak_streams.fetch_max(cur_active, Ordering::SeqCst);
    let guard = StreamGuard(shared.clone());

    let cfg = shared.cfg.lock().unwrap().clone();
    if !cfg.rtt.is_zero() {
        tokio::time::sleep(cfg.rtt).await;
    }

    let date = httpdate::fmt_http_date(std::time::SystemTime::now());
    let mut headers = vec![("date", date), ("content-type", "application/octet-stream".into())];
    if let Some(p) = shared.h3_port {
        headers.push(("alt-svc", format!("h3=\":{p}\"; ma=3600")));
    }

    if let Some(max_c) = cfg.rate_limit_above {
        if cur_active > max_c {
            shared.stats.rate_limited_429.fetch_add(1, Ordering::Relaxed);
            headers.push(("retry-after", "1".into()));
            headers.push(("content-length", "0".into()));
            return PreparedReply {
                status: StatusCode::TOO_MANY_REQUESTS,
                headers,
                slice: None,
                per_stream_bps: None,
                global_bps: None,
                link: None,
                drop_mid: false,
                guard: Some(guard),
            };
        }
    }

    let total = cfg.body.len() as u64;
    let range_hdr = req.headers().get(header::RANGE).and_then(|v| v.to_str().ok());
    let if_range = req.headers().get(header::IF_RANGE).and_then(|v| v.to_str().ok());
    let mut range = if cfg.ranges { range_hdr.and_then(|r| parse_range(r, total)) } else { None };
    if let (Some(ir), Some(et)) = (if_range, &cfg.etag) {
        if ir != et {
            range = None;
        }
    }
    if cfg.ranges {
        headers.push(("accept-ranges", "bytes".into()));
    }
    if let Some(et) = &cfg.etag {
        headers.push(("etag", et.clone()));
    }

    let (status, start, end) = match range {
        Some((a, _)) if a >= total => {
            headers.push(("content-range", format!("bytes */{total}")));
            headers.push(("content-length", "0".into()));
            return PreparedReply {
                status: StatusCode::RANGE_NOT_SATISFIABLE,
                headers,
                slice: None,
                per_stream_bps: None,
                global_bps: None,
                link: None,
                drop_mid: false,
                guard: Some(guard),
            };
        }
        Some((a, b)) => {
            let e = b.map(|b| b + 1).unwrap_or(total);
            headers.push(("content-range", format!("bytes {}-{}/{total}", a, e - 1)));
            headers.push(("content-length", (e - a).to_string()));
            shared.stats.served_ranges.lock().unwrap().push((a, e));
            (StatusCode::PARTIAL_CONTENT, a, e)
        }
        None => {
            headers.push(("content-length", total.to_string()));
            (StatusCode::OK, 0, total)
        }
    };

    let drop_mid = cfg.drop_every_n.map(|n| n > 0 && req_no % n == 0 && end - start > 131_072).unwrap_or(false);
    let slice = cfg.body.slice(start as usize..end as usize);
    PreparedReply {
        status,
        headers,
        slice: Some(slice),
        per_stream_bps: cfg.per_stream_bps,
        global_bps: cfg.global_bps,
        link: cfg.link.clone(),
        drop_mid,
        guard: Some(guard),
    }
}

type BoxBody = http_body_util::combinators::BoxBody<Bytes, std::io::Error>;

async fn serve_hyper(req: Request<Incoming>, shared: Arc<Shared>, conn_link: Option<SharedLink>) -> Response<BoxBody> {
    let mut prep = prepare(&req, &shared).await;
    let mut builder = Response::builder().status(prep.status);
    for (k, v) in prep.headers {
        builder = builder.header(k, v);
    }
    let Some(slice) = prep.slice.take() else {
        let empty = StreamBody::new(stream::empty::<Result<Frame<Bytes>, std::io::Error>>());
        return builder.body(BodyExt::boxed(empty)).unwrap();
    };
    let guard = prep.guard.take();
    let per_bps = prep.per_stream_bps;
    let glob_bps = prep.global_bps;
    let link = prep.link.clone();
    let drop_mid = prep.drop_mid;
    let cutoff = if drop_mid { slice.len() / 2 } else { slice.len() };
    let t0 = Instant::now();

    let s = stream::unfold(
        (slice, 0usize, t0, shared, guard),
        move |(data, pos, t0, shared, guard)| {
            let link = link.clone();
            let conn_link = conn_link.clone();
            async move {
            if pos >= cutoff {
                if drop_mid && pos < data.len() {
                    return Some((
                        Err(std::io::Error::new(std::io::ErrorKind::ConnectionReset, "injected drop")),
                        (data, usize::MAX, t0, shared, guard),
                    ));
                }
                return None;
            }
            let n = (32 * 1024).min(cutoff - pos);
            if let Some(c) = &conn_link {
                c.pace(n).await;
            }
            if let Some(l) = &link {
                l.pace(n).await;
            } else if let Some(gb) = glob_bps {
                shared.pace_global(n, gb).await;
            }
            let chunk = data.slice(pos..pos + n);
            let new_pos = pos + n;
            shared.stats.bytes_sent.fetch_add(n as u64, Ordering::Relaxed);
            if let Some(rate) = per_bps {
                let due = Duration::from_secs_f64(new_pos as f64 / rate as f64);
                let el = t0.elapsed();
                if due > el {
                    tokio::time::sleep(due - el).await;
                }
            }
            Some((Ok(Frame::data(chunk)), (data, new_pos, t0, shared, guard)))
            }
        },
    );
    builder.body(BodyExt::boxed(StreamBody::new(s))).unwrap()
}

async fn serve_h3(
    req: Request<()>,
    mut stream: h3::server::RequestStream<h3_quinn::BidiStream<Bytes>, Bytes>,
    shared: Arc<Shared>,
    conn_link: Option<SharedLink>,
) {
    let mut prep = prepare(&req, &shared).await;
    let mut builder = Response::builder().status(prep.status);
    for (k, v) in prep.headers {
        builder = builder.header(k, v);
    }
    let resp = builder.body(()).unwrap();
    if stream.send_response(resp).await.is_err() {
        return;
    }
    let Some(data) = prep.slice.take() else {
        let _ = stream.finish().await;
        return;
    };
    let _guard = prep.guard.take();
    let cutoff = if prep.drop_mid { data.len() / 2 } else { data.len() };
    let t0 = Instant::now();
    let mut pos = 0usize;
    while pos < cutoff {
        let n = (32 * 1024).min(cutoff - pos);
        if let Some(c) = &conn_link {
            c.pace(n).await;
        }
        if let Some(l) = &prep.link {
            l.pace(n).await;
        } else if let Some(gb) = prep.global_bps {
            shared.pace_global(n, gb).await;
        }
        if stream.send_data(data.slice(pos..pos + n)).await.is_err() {
            return;
        }
        pos += n;
        shared.stats.bytes_sent.fetch_add(n as u64, Ordering::Relaxed);
        if let Some(rate) = prep.per_stream_bps {
            let due = Duration::from_secs_f64(pos as f64 / rate as f64);
            let el = t0.elapsed();
            if due > el {
                tokio::time::sleep(due - el).await;
            }
        }
    }
    if prep.drop_mid && pos < data.len() {
        stream.stop_stream(h3::error::Code::H3_INTERNAL_ERROR);
        return;
    }
    let _ = stream.finish().await;
}

// Suppress unused imports warning if Pin/Body/Stream/Context/Poll unused.
const _: fn() = || {
    fn _check<T: Body + Stream>(_: Pin<&mut T>, _: &mut Context<'_>, _: Poll<()>) {}
};
