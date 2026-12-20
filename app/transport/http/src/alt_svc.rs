//! `Alt-Svc` cache (RFC 7838): remembers origins that advertise HTTP/3 on the same host.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

#[derive(Default)]
pub struct AltSvcCache {
    inner: Mutex<HashMap<String, (u16, Instant)>>,
}

/// Parse an Alt-Svc value; returns the HTTP/3 port and max-age if `h3` on the same host is offered.
pub fn parse_h3(value: &str) -> Option<(u16, Duration)> {
    if value.trim().eq_ignore_ascii_case("clear") {
        return None;
    }
    for entry in value.split(',') {
        let mut parts = entry.split(';').map(str::trim);
        let Some(first) = parts.next() else { continue };
        let Some((proto, auth)) = first.split_once('=') else { continue };
        if proto.trim() != "h3" {
            continue;
        }
        let auth = auth.trim().trim_matches('"');
        // Only same-host alternatives (":port"); other hosts are ignored for safety.
        let Some(port) = auth.strip_prefix(':').and_then(|p| p.parse::<u16>().ok()) else { continue };
        let mut ma = Duration::from_secs(86_400);
        for p in parts {
            if let Some(v) = p.strip_prefix("ma=") {
                if let Ok(s) = v.trim().parse::<u64>() {
                    ma = Duration::from_secs(s);
                }
            }
        }
        return Some((port, ma));
    }
    None
}

impl AltSvcCache {
    pub fn record(&self, origin: &str, header: &str) {
        let mut m = self.inner.lock().unwrap();
        if header.trim().eq_ignore_ascii_case("clear") {
            m.remove(origin);
            return;
        }
        if let Some((port, ma)) = parse_h3(header) {
            m.insert(origin.to_string(), (port, Instant::now() + ma));
        }
    }

    pub fn h3_port(&self, origin: &str) -> Option<u16> {
        let m = self.inner.lock().unwrap();
        m.get(origin).filter(|(_, until)| *until > Instant::now()).map(|(p, _)| *p)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_h3_entries() {
        assert_eq!(parse_h3("h3=\":443\"; ma=3600"), Some((443, Duration::from_secs(3600))));
        assert_eq!(parse_h3("h3-29=\":443\", h3=\":8443\""), Some((8443, Duration::from_secs(86400))));
        assert_eq!(parse_h3("h2=\":443\""), None);
        assert_eq!(parse_h3("h3=\"other.example:443\""), None, "other hosts ignored");
        assert_eq!(parse_h3("clear"), None);
    }
}
