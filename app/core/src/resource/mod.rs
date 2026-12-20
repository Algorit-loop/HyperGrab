//! Resource validators and identity rules (spec §4.1).

use std::time::{Duration, SystemTime};

pub use hg_transport_contract::identity::{compare as compare_identity, is_strong_etag};
pub use hg_transport_contract::{IdentityMatch, ResourceIdentity};

/// RFC 9110 §8.8.2.2: `Last-Modified` is strong if the response `Date` is at least
/// 60 seconds after it.
pub fn last_modified_is_strong(last_modified: &str, date: Option<&str>) -> bool {
    let Ok(lm) = httpdate::parse_http_date(last_modified.trim()) else { return false };
    let Some(d) = date.and_then(|d| httpdate::parse_http_date(d.trim()).ok()) else { return false };
    matches!(d.duration_since(lm), Ok(diff) if diff >= Duration::from_secs(60))
}

pub fn now_http_date() -> String {
    httpdate::fmt_http_date(SystemTime::now())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lm_strength() {
        let t = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let lm = httpdate::fmt_http_date(t);
        let d60 = httpdate::fmt_http_date(t + Duration::from_secs(60));
        let d10 = httpdate::fmt_http_date(t + Duration::from_secs(10));
        assert!(last_modified_is_strong(&lm, Some(&d60)));
        assert!(!last_modified_is_strong(&lm, Some(&d10)));
        assert!(!last_modified_is_strong(&lm, None));
        assert!(!last_modified_is_strong("nonsense", Some(&d60)));
    }
}
