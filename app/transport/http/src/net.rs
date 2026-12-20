use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use rustls::pki_types::ServerName;
use rustls::ClientConfig;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio_util::sync::CancellationToken;
use url::{Host, Url};

use hg_transport_contract::{ErrorClass, TransportError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NetScope {
    Public,
    /// Loopback, RFC1918, link-local, CGNAT, ULA, unspecified.
    Private,
}

pub fn default_scope(ip: IpAddr) -> NetScope {
    let private = match ip {
        IpAddr::V4(v4) => {
            let o = v4.octets();
            v4.is_loopback()
                || v4.is_private()
                || v4.is_link_local()
                || v4.is_unspecified()
                || v4.is_broadcast()
                || (o[0] == 100 && (o[1] & 0xC0) == 64) // 100.64.0.0/10 CGNAT
                || o[0] == 0
        }
        IpAddr::V6(v6) => {
            if let Some(v4) = v6.to_ipv4_mapped() {
                return default_scope(IpAddr::V4(v4));
            }
            let s = v6.segments();
            v6.is_loopback() || v6.is_unspecified() || (s[0] & 0xfe00) == 0xfc00 || (s[0] & 0xffc0) == 0xfe80
        }
    };
    if private {
        NetScope::Private
    } else {
        NetScope::Public
    }
}

pub fn host_header(url: &Url) -> String {
    let host = match url.host() {
        Some(Host::Ipv6(a)) => format!("[{a}]"),
        Some(h) => h.to_string(),
        None => String::new(),
    };
    match url.port() {
        Some(p) => format!("{host}:{p}"),
        None => host,
    }
}

fn e(class: ErrorClass, m: impl Into<String>) -> TransportError {
    TransportError::new(class, m)
}

pub async fn resolve(url: &Url, timeout: Duration) -> Result<Vec<SocketAddr>, TransportError> {
    let port = url.port_or_known_default().ok_or_else(|| e(ErrorClass::InvalidUrl, "missing port"))?;
    match url.host() {
        Some(Host::Ipv4(a)) => Ok(vec![SocketAddr::new(IpAddr::V4(a), port)]),
        Some(Host::Ipv6(a)) => Ok(vec![SocketAddr::new(IpAddr::V6(a), port)]),
        Some(Host::Domain(d)) => {
            let d = d.to_string();
            let fut = tokio::net::lookup_host((d.clone(), port));
            match tokio::time::timeout(timeout, fut).await {
                Err(_) => Err(e(ErrorClass::Timeout, "DNS lookup timed out")),
                Ok(Err(err)) => Err(e(ErrorClass::Network, format!("DNS lookup failed for {d}: {err}"))),
                Ok(Ok(it)) => {
                    let v: Vec<_> = it.collect();
                    if v.is_empty() {
                        Err(e(ErrorClass::Network, format!("DNS returned no address for {d}")))
                    } else {
                        Ok(v)
                    }
                }
            }
        }
        None => Err(e(ErrorClass::InvalidUrl, "URL has no host")),
    }
}

/// Stable-partition `addrs` so the family that won the last connection (ADR 0010) comes
/// first; Happy Eyeballs then tries it first and only falls back after the stagger.
pub fn prefer_family(addrs: &[SocketAddr], v6_first: Option<bool>) -> Vec<SocketAddr> {
    match v6_first {
        None => addrs.to_vec(),
        Some(v6) => {
            let (mut a, b): (Vec<_>, Vec<_>) = addrs.iter().copied().partition(|x| x.is_ipv6() == v6);
            a.extend(b);
            a
        }
    }
}

/// Order addresses for Happy Eyeballs: alternate families, starting with the first one.
pub fn interleave_families(addrs: &[SocketAddr]) -> Vec<SocketAddr> {
    let first_v6 = addrs.first().map(|a| a.is_ipv6()).unwrap_or(false);
    let (mut a, mut b): (Vec<_>, Vec<_>) = addrs.iter().copied().partition(|x| x.is_ipv6() == first_v6);
    a.reverse();
    b.reverse();
    let mut out = Vec::with_capacity(addrs.len());
    while !a.is_empty() || !b.is_empty() {
        if let Some(x) = a.pop() {
            out.push(x);
        }
        if let Some(x) = b.pop() {
            out.push(x);
        }
    }
    out
}

/// RFC 8305 "Happy Eyeballs": start the next attempt every 250 ms (or as soon as one
/// fails); the first successful connection wins. Avoids the ~2 s penalty Windows pays
/// on a refused connection (e.g. `localhost` -> `::1` when the server only listens on IPv4).
async fn attempt(a: SocketAddr) -> (SocketAddr, std::io::Result<TcpStream>) {
    (a, TcpStream::connect(a).await)
}

async fn happy_eyeballs(addrs: &[SocketAddr]) -> Result<TcpStream, TransportError> {
    use futures_util::stream::{FuturesUnordered, StreamExt};
    const STAGGER: Duration = Duration::from_millis(250);
    let order = interleave_families(addrs);
    if order.is_empty() {
        return Err(e(ErrorClass::Network, "no address to connect"));
    }
    let mut pending = order.into_iter();
    let mut running = FuturesUnordered::new();
    let mut last = e(ErrorClass::Network, "no address to connect");
    if let Some(a) = pending.next() {
        running.push(attempt(a));
    }
    loop {
        let stagger = tokio::time::sleep(STAGGER);
        tokio::pin!(stagger);
        tokio::select! {
            r = running.next(), if !running.is_empty() => match r {
                Some((_, Ok(s))) => return Ok(s),
                Some((a, Err(err))) => {
                    last = e(ErrorClass::Network, format!("connect to {a} failed: {err}"));
                    if let Some(n) = pending.next() {
                        running.push(attempt(n));
                    } else if running.is_empty() {
                        return Err(last);
                    }
                }
                None => return Err(last),
            },
            _ = &mut stagger, if pending.len() > 0 => {
                if let Some(n) = pending.next() {
                    running.push(attempt(n));
                }
            }
        }
        if running.is_empty() && pending.len() == 0 {
            return Err(last);
        }
    }
}

pub trait Io: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Io for T {}

pub async fn connect(
    url: &Url,
    addrs: &[SocketAddr],
    timeout: Duration,
    tls: &Arc<ClientConfig>,
    cancel: &CancellationToken,
) -> Result<(Pin<Box<dyn Io>>, bool, SocketAddr), TransportError> {
    let tcp = tokio::select! {
        r = tokio::time::timeout(timeout, happy_eyeballs(addrs)) => match r {
            Ok(r) => r,
            Err(_) => Err(e(ErrorClass::Timeout, "connect timed out")),
        },
        _ = cancel.cancelled() => return Err(TransportError::cancelled()),
    };
    let tcp = tcp?;
    let _ = tcp.set_nodelay(true);
    let peer = tcp.peer_addr().map_err(|err| e(ErrorClass::Network, format!("peer address: {err}")))?;
    if url.scheme() != "https" {
        return Ok((Box::pin(tcp), false, peer));
    }
    let name = match url.host() {
        Some(Host::Domain(d)) => ServerName::try_from(d.to_string()),
        Some(Host::Ipv4(a)) => Ok(ServerName::IpAddress(IpAddr::V4(a).into())),
        Some(Host::Ipv6(a)) => Ok(ServerName::IpAddress(IpAddr::V6(a).into())),
        None => return Err(e(ErrorClass::InvalidUrl, "URL has no host")),
    }
    .map_err(|_| e(ErrorClass::InvalidUrl, "invalid TLS server name"))?;
    let connector = tokio_rustls::TlsConnector::from(tls.clone());
    let r = tokio::select! {
        r = tokio::time::timeout(timeout, connector.connect(name, tcp)) => r,
        _ = cancel.cancelled() => return Err(TransportError::cancelled()),
    };
    match r {
        Err(_) => Err(e(ErrorClass::Timeout, "TLS handshake timed out")),
        Ok(Err(err)) => {
            // rustls surfaces certificate/handshake problems as InvalidData.
            if err.kind() == std::io::ErrorKind::InvalidData {
                Err(e(ErrorClass::Tls, format!("TLS verification failed: {err}")))
            } else {
                Err(e(ErrorClass::Network, format!("TLS connection failed: {err}")))
            }
        }
        Ok(Ok(s)) => {
            let h2 = s.get_ref().1.alpn_protocol() == Some(b"h2");
            Ok((Box::pin(s), h2, peer))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scope_classification() {
        for p in ["127.0.0.1", "10.1.2.3", "172.16.0.1", "192.168.1.1", "169.254.1.1", "100.64.0.1", "0.0.0.0", "::1", "fe80::1", "fd00::1", "::ffff:192.168.0.1"] {
            assert_eq!(default_scope(p.parse().unwrap()), NetScope::Private, "{p}");
        }
        for p in ["1.1.1.1", "8.8.8.8", "172.32.0.1", "2606:4700::1111", "100.128.0.1"] {
            assert_eq!(default_scope(p.parse().unwrap()), NetScope::Public, "{p}");
        }
    }

    #[test]
    fn interleaves_address_families() {
        let a: Vec<SocketAddr> = ["[::1]:80", "[::2]:80", "127.0.0.1:80", "127.0.0.2:80"].iter().map(|s| s.parse().unwrap()).collect();
        let o: Vec<String> = interleave_families(&a).iter().map(|x| x.to_string()).collect();
        assert_eq!(o, ["[::1]:80", "127.0.0.1:80", "[::2]:80", "127.0.0.2:80"]);
    }

    #[test]
    fn prefers_winning_family() {
        let a: Vec<SocketAddr> = ["[::1]:80", "127.0.0.1:80", "[::2]:80"].iter().map(|s| s.parse().unwrap()).collect();
        let o: Vec<String> = prefer_family(&a, Some(false)).iter().map(|x| x.to_string()).collect();
        assert_eq!(o, ["127.0.0.1:80", "[::1]:80", "[::2]:80"]);
        assert_eq!(prefer_family(&a, None), a);
    }

    #[tokio::test]
    async fn refused_ipv6_does_not_delay_ipv4() {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = l.local_addr().unwrap().port();
        let addrs: Vec<SocketAddr> = vec![format!("[::1]:{port}").parse().unwrap(), format!("127.0.0.1:{port}").parse().unwrap()];
        let t0 = std::time::Instant::now();
        let s = happy_eyeballs(&addrs).await.unwrap();
        assert!(s.peer_addr().unwrap().is_ipv4());
        assert!(t0.elapsed() < Duration::from_millis(1000), "took {:?}", t0.elapsed());
    }

    #[test]
    fn host_headers() {
        assert_eq!(host_header(&Url::parse("http://a.com/x").unwrap()), "a.com");
        assert_eq!(host_header(&Url::parse("http://a.com:8080/x").unwrap()), "a.com:8080");
        assert_eq!(host_header(&Url::parse("http://[::1]:81/x").unwrap()), "[::1]:81");
    }
}
