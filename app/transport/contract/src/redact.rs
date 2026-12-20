use url::Url;

/// Display form of a URL safe for logs/UI: no userinfo, no query, no fragment.
pub fn redact_url(url: &Url) -> String {
    let mut u = url.clone();
    let _ = u.set_username("");
    let _ = u.set_password(None);
    let had_query = u.query().is_some();
    u.set_query(None);
    u.set_fragment(None);
    let mut s = u.to_string();
    if had_query {
        s.push_str("?<redacted>");
    }
    s
}

/// Redact a URL given as a string; unparsable input is fully hidden.
pub fn redact_url_str(s: &str) -> String {
    match Url::parse(s) {
        Ok(u) => redact_url(&u),
        Err(_) => "<invalid-url>".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strips_secrets() {
        let u = Url::parse("https://user:pw@example.com/a/b.zip?sig=SECRET#frag").unwrap();
        let r = redact_url(&u);
        assert_eq!(r, "https://example.com/a/b.zip?<redacted>");
        assert!(!r.contains("SECRET") && !r.contains("pw"));
    }
}
