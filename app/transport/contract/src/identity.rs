use serde::{Deserialize, Serialize};

/// Validators identifying one representation of a resource.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceIdentity {
    pub size: Option<u64>,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdentityMatch {
    Same,
    Changed,
    Unknown,
}

/// True if the ETag is a strong entity tag (not `W/"..."`).
pub fn is_strong_etag(etag: &str) -> bool {
    let t = etag.trim();
    !t.starts_with("W/") && !t.starts_with("w/") && t.starts_with('"') && t.ends_with('"') && t.len() >= 2
}

/// Compare two identities conservatively. Names or size alone are never proof of
/// sameness (spec §4.1); a size mismatch however *is* proof of change.
pub fn compare(prev: &ResourceIdentity, cur: &ResourceIdentity) -> IdentityMatch {
    if let (Some(a), Some(b)) = (prev.size, cur.size) {
        if a != b {
            return IdentityMatch::Changed;
        }
    }
    match (&prev.etag, &cur.etag) {
        (Some(a), Some(b)) => {
            if a != b {
                return IdentityMatch::Changed;
            }
            if is_strong_etag(a) {
                return IdentityMatch::Same;
            }
        }
        (Some(_), None) | (None, Some(_)) => {
            // Validator appeared/disappeared: cannot prove sameness.
            return IdentityMatch::Unknown;
        }
        (None, None) => {}
    }
    match (&prev.last_modified, &cur.last_modified) {
        (Some(a), Some(b)) if a != b => IdentityMatch::Changed,
        (Some(_), Some(_)) => IdentityMatch::Same,
        _ => IdentityMatch::Unknown,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(size: Option<u64>, etag: Option<&str>, lm: Option<&str>) -> ResourceIdentity {
        ResourceIdentity { size, etag: etag.map(Into::into), last_modified: lm.map(Into::into) }
    }

    #[test]
    fn strong_etag_detection() {
        assert!(is_strong_etag("\"abc\""));
        assert!(!is_strong_etag("W/\"abc\""));
        assert!(!is_strong_etag("abc"));
    }

    #[test]
    fn compare_rules() {
        assert_eq!(compare(&id(Some(1), Some("\"a\""), None), &id(Some(1), Some("\"a\""), None)), IdentityMatch::Same);
        assert_eq!(compare(&id(Some(1), Some("\"a\""), None), &id(Some(1), Some("\"b\""), None)), IdentityMatch::Changed);
        assert_eq!(compare(&id(Some(1), None, None), &id(Some(2), None, None)), IdentityMatch::Changed);
        assert_eq!(compare(&id(Some(1), None, None), &id(Some(1), None, None)), IdentityMatch::Unknown);
        assert_eq!(compare(&id(Some(1), Some("W/\"a\""), None), &id(Some(1), Some("W/\"a\""), None)), IdentityMatch::Unknown);
        assert_eq!(compare(&id(None, None, Some("x")), &id(None, None, Some("x"))), IdentityMatch::Same);
        assert_eq!(compare(&id(None, None, Some("x")), &id(None, None, Some("y"))), IdentityMatch::Changed);
        assert_eq!(compare(&id(None, Some("\"a\""), None), &id(None, None, None)), IdentityMatch::Unknown);
    }
}
