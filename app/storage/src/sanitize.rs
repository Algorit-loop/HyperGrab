//! Filename safety (spec §6.3, §10, T27).

use percent_encoding::percent_decode_str;

/// Classic MAX_PATH (without the `\\?\` prefix), minus the terminating NUL.
pub const MAX_PATH_CHARS: usize = 259;
/// Max UTF-16 units for the final file name; leaves room for ` (9999)` and `.<uuid>.part`.
pub const MAX_NAME_UTF16: usize = 200;

const FALLBACK: &str = "download";

fn is_reserved_stem(stem: &str) -> bool {
    let s = stem.trim_end_matches([' ', '.']).to_ascii_uppercase();
    matches!(s.as_str(), "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$")
        || ((s.starts_with("COM") || s.starts_with("LPT"))
            && s.len() == 4
            && s.as_bytes()[3].is_ascii_digit())
        || ((stem.to_uppercase().starts_with("COM") || stem.to_uppercase().starts_with("LPT"))
            && ["¹", "²", "³"].iter().any(|sup| stem.ends_with(sup))
            && stem.chars().count() == 4)
}

fn is_invisible_or_bidi(c: char) -> bool {
    matches!(c,
        '\u{200B}'..='\u{200F}' | '\u{202A}'..='\u{202E}' | '\u{2066}'..='\u{2069}' | '\u{FEFF}' | '\u{061C}'
    )
}

/// Turn an untrusted name (server/user provided) into a safe single path component.
///
/// - only the last path component is kept (no traversal);
/// - `<>:"/\|?*` and control chars replaced (`:` also blocks NTFS ADS);
/// - bidi overrides / zero-width chars removed (extension spoofing);
/// - leading spaces, trailing dots/spaces removed; `.`/`..` rejected;
/// - Windows reserved device names prefixed with `_`;
/// - length bounded (extension preserved).
pub fn sanitize_filename(raw: &str) -> String {
    let last = raw.rsplit(['/', '\\']).find(|s| !s.trim().is_empty()).unwrap_or("");
    let mut out: String = last
        .chars()
        .filter(|c| !is_invisible_or_bidi(*c))
        .map(|c| match c {
            '<' | '>' | ':' | '"' | '/' | '\\' | '|' | '?' | '*' => '_',
            c if (c as u32) < 0x20 || c as u32 == 0x7F => '_',
            c => c,
        })
        .collect();
    out = out.trim_start_matches(' ').trim_end_matches(['.', ' ']).to_string();
    if out.is_empty() || out.chars().all(|c| c == '.' || c == '_') && out.len() <= 2 {
        out = FALLBACK.to_string();
    }
    // Windows treats `NUL.tar.gz` as the NUL device: check the part before the first dot.
    let first = out.split('.').next().unwrap_or("");
    if is_reserved_stem(first) {
        out = format!("_{out}");
    }
    truncate_utf16(&out, MAX_NAME_UTF16)
}

/// Split into (stem, ".ext"); dotfiles have no extension.
pub fn split_ext(name: &str) -> (&str, &str) {
    match name.rfind('.') {
        Some(i) if i > 0 && i < name.len() - 1 => (&name[..i], &name[i..]),
        _ => (name, ""),
    }
}

/// Shorten `name` to at most `max` UTF-16 units, preserving the extension if short.
pub fn truncate_utf16(name: &str, max: usize) -> String {
    if name.encode_utf16().count() <= max {
        return name.to_string();
    }
    let (stem, ext) = split_ext(name);
    let ext = if ext.encode_utf16().count() <= 16 { ext } else { "" };
    let budget = max.saturating_sub(ext.encode_utf16().count()).max(1);
    let mut used = 0;
    let mut s = String::new();
    for c in stem.chars() {
        let w = c.len_utf16();
        if used + w > budget {
            break;
        }
        used += w;
        s.push(c);
    }
    let s = s.trim_end_matches(['.', ' ']).to_string();
    let s = if s.is_empty() { FALLBACK.to_string() } else { s };
    format!("{s}{ext}")
}

/// Last path segment of a URL path, percent-decoded and sanitized.
pub fn filename_from_url_path(path: &str) -> Option<String> {
    let seg = path.rsplit('/').find(|s| !s.is_empty())?;
    let decoded = percent_decode_str(seg).decode_utf8_lossy();
    let s = sanitize_filename(&decoded);
    (s != FALLBACK || decoded.trim() == FALLBACK).then_some(s)
}

/// Parse `Content-Disposition` (RFC 6266 / RFC 5987). Returns a sanitized name.
pub fn filename_from_content_disposition(value: &str) -> Option<String> {
    let mut plain: Option<String> = None;
    let mut ext: Option<String> = None;
    for part in split_params(value) {
        let part = part.trim();
        let Some((k, v)) = part.split_once('=') else { continue };
        let k = k.trim().to_ascii_lowercase();
        let v = v.trim();
        if k == "filename*" {
            // charset'lang'pct-encoded
            let mut it = v.splitn(3, '\'');
            let charset = it.next().unwrap_or("").to_ascii_lowercase();
            let _lang = it.next();
            if let Some(enc) = it.next() {
                let bytes: Vec<u8> = percent_decode_str(enc.trim_matches('"')).collect();
                let s = if charset == "utf-8" {
                    String::from_utf8_lossy(&bytes).into_owned()
                } else {
                    bytes.iter().map(|&b| b as char).collect()
                };
                ext = Some(s);
            }
        } else if k == "filename" {
            let s = if v.starts_with('"') && v.ends_with('"') && v.len() >= 2 {
                v[1..v.len() - 1].replace("\\\"", "\"").replace("\\\\", "\\")
            } else {
                v.to_string()
            };
            plain = Some(s);
        }
    }
    let chosen = ext.or(plain)?;
    if chosen.trim().is_empty() {
        return None;
    }
    Some(sanitize_filename(&chosen))
}

fn split_params(v: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut in_q = false;
    let mut esc = false;
    for c in v.chars() {
        if esc {
            cur.push(c);
            esc = false;
            continue;
        }
        match c {
            '\\' if in_q => {
                cur.push(c);
                esc = true;
            }
            '"' => {
                in_q = !in_q;
                cur.push(c);
            }
            ';' if !in_q => out.push(std::mem::take(&mut cur)),
            _ => cur.push(c),
        }
    }
    out.push(cur);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn traversal_and_separators() {
        assert_eq!(sanitize_filename("../../etc/passwd"), "passwd");
        assert_eq!(sanitize_filename("..\\..\\Windows\\win.ini"), "win.ini");
        assert_eq!(sanitize_filename(".."), "download");
        assert_eq!(sanitize_filename("."), "download");
        assert_eq!(sanitize_filename(""), "download");
        assert_eq!(sanitize_filename("a/b/"), "b");
    }

    #[test]
    fn ads_and_illegal_chars() {
        assert_eq!(sanitize_filename("file.txt:evil.exe"), "file.txt_evil.exe");
        assert_eq!(sanitize_filename("a<b>c|d?e*f\"g"), "a_b_c_d_e_f_g");
        assert_eq!(sanitize_filename("tab\there"), "tab_here");
        assert_eq!(sanitize_filename("C:evil"), "C_evil");
    }

    #[test]
    fn reserved_names() {
        assert_eq!(sanitize_filename("CON"), "_CON");
        assert_eq!(sanitize_filename("con.txt"), "_con.txt");
        assert_eq!(sanitize_filename("NUL.tar.gz"), "_NUL.tar.gz");
        assert_eq!(sanitize_filename("COM1.log"), "_COM1.log");
        assert_eq!(sanitize_filename("lpt9"), "_lpt9");
        assert_eq!(sanitize_filename("COM¹"), "_COM¹");
        assert_eq!(sanitize_filename("console.txt"), "console.txt");
        assert_eq!(sanitize_filename("COM10"), "COM10");
    }

    #[test]
    fn trailing_dots_spaces() {
        assert_eq!(sanitize_filename("report.pdf. . "), "report.pdf");
        assert_eq!(sanitize_filename("   lead.txt"), "lead.txt");
        assert_eq!(sanitize_filename("CON. "), "_CON");
    }

    #[test]
    fn unicode_tricks() {
        // RLO trick: "invoice\u{202E}fdp.exe" displays as "invoiceexe.pdf"
        assert_eq!(sanitize_filename("invoice\u{202E}fdp.exe"), "invoicefdp.exe");
        assert_eq!(sanitize_filename("a\u{200B}b.txt"), "ab.txt");
        assert_eq!(sanitize_filename("tiếng việt.zip"), "tiếng việt.zip");
    }

    #[test]
    fn length_bounded_extension_kept() {
        let long = format!("{}.iso", "x".repeat(500));
        let s = sanitize_filename(&long);
        assert!(s.encode_utf16().count() <= MAX_NAME_UTF16);
        assert!(s.ends_with(".iso"));
    }

    #[test]
    fn url_path_names() {
        assert_eq!(filename_from_url_path("/files/my%20file.zip").as_deref(), Some("my file.zip"));
        assert_eq!(filename_from_url_path("/a/%2e%2e%2fsecret").as_deref(), Some("secret"));
        assert_eq!(filename_from_url_path("/").as_deref(), None);
    }

    #[test]
    fn content_disposition() {
        assert_eq!(filename_from_content_disposition("attachment; filename=\"a b.zip\"").as_deref(), Some("a b.zip"));
        assert_eq!(
            filename_from_content_disposition("attachment; filename=\"x.bin\"; filename*=UTF-8''%E2%82%AC%20rates.txt")
                .as_deref(),
            Some("€ rates.txt")
        );
        assert_eq!(filename_from_content_disposition("attachment; filename=../../evil.exe").as_deref(), Some("evil.exe"));
        assert_eq!(filename_from_content_disposition("inline").as_deref(), None);
        assert_eq!(filename_from_content_disposition("attachment; filename=\"semi;colon.txt\"").as_deref(), Some("semi;colon.txt"));
    }
}
