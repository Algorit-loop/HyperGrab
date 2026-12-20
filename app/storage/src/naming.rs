//! Collision-free naming (R10) and no-replace publish (spec §4.4).

use std::path::{Path, PathBuf};

use crate::error::{StorageError, StorageErrorKind};
use crate::sanitize::{split_ext, MAX_PATH_CHARS};
use crate::win;

const MAX_SUFFIX: u32 = 9999;

/// `name` for n = 0, otherwise `stem (n).ext`.
pub fn candidate_name(base: &str, n: u32) -> String {
    if n == 0 {
        return base.to_string();
    }
    let (stem, ext) = split_ext(base);
    format!("{stem} ({n}){ext}")
}

/// True if `name` is `base` or `stem (n).ext` for `1 <= n <= MAX_SUFFIX` (case-insensitive).
pub fn is_candidate_of(name: &str, base: &str) -> bool {
    let lower = name.to_lowercase();
    if lower == base.to_lowercase() {
        return true;
    }
    let (stem, ext) = split_ext(base);
    let prefix = format!("{stem} (").to_lowercase();
    let suffix = format!("){ext}").to_lowercase();
    if let Some(mid) = lower.strip_prefix(&prefix).and_then(|s| s.strip_suffix(&suffix)) {
        return mid.parse::<u32>().map(|n| (1..=MAX_SUFFIX).contains(&n)).unwrap_or(false);
    }
    false
}

/// `<name>.<job-id>.part`
pub fn part_file_name(final_name: &str, job_id: &str) -> String {
    format!("{final_name}.{job_id}.part")
}

fn path_len_ok(dir: &Path, name: &str, extra: usize) -> bool {
    dir.as_os_str().encode_wide_len() + 1 + name.encode_utf16().count() + extra <= MAX_PATH_CHARS
}

trait WideLen {
    fn encode_wide_len(&self) -> usize;
}
impl WideLen for std::ffi::OsStr {
    fn encode_wide_len(&self) -> usize {
        use std::os::windows::ffi::OsStrExt;
        self.encode_wide().count()
    }
}

/// Pick the first candidate that doesn't exist on disk and isn't reserved by another job.
/// `is_reserved` receives the candidate name (compare case-insensitively).
/// `part_extra` = length budget needed for the `.part` suffix.
pub fn choose_available_name(
    dir: &Path,
    base: &str,
    part_extra: usize,
    is_reserved: &dyn Fn(&str) -> bool,
) -> Result<String, StorageError> {
    let mut base = base.to_string();
    // Shorten the stem if the full path would exceed MAX_PATH.
    if !path_len_ok(dir, &candidate_name(&base, MAX_SUFFIX), part_extra) {
        let budget = MAX_PATH_CHARS
            .saturating_sub(dir.as_os_str().encode_wide_len() + 1 + part_extra + " (9999)".len());
        if budget < 8 {
            return Err(StorageError::new(StorageErrorKind::PathTooLong, "target directory path is too long"));
        }
        base = crate::sanitize::truncate_utf16(&base, budget);
    }
    for n in 0..=MAX_SUFFIX {
        let c = candidate_name(&base, n);
        if is_reserved(&c) {
            continue;
        }
        if win::is_reparse_point(&dir.join(&c)).is_some() {
            continue; // exists (file, dir or link)
        }
        return Ok(c);
    }
    Err(StorageError::new(StorageErrorKind::AlreadyExists, "no free file name available"))
}

/// Atomically publish `src` into `dir` under `base` or `base (n)`, never replacing an
/// existing file (MoveFileExW without MOVEFILE_REPLACE_EXISTING). Same volume only.
pub fn publish_no_replace(
    src: &Path,
    dir: &Path,
    base: &str,
    is_reserved: &dyn Fn(&str) -> bool,
) -> Result<PathBuf, StorageError> {
    for n in 0..=MAX_SUFFIX {
        let c = candidate_name(base, n);
        if is_reserved(&c) {
            continue;
        }
        let dst = dir.join(&c);
        match win::move_no_replace(src, &dst) {
            Ok(()) => return Ok(dst),
            Err(e) if matches!(e.raw_os_error(), Some(80) | Some(183)) => continue,
            Err(e) => return Err(StorageError::from_io(&e, "publish file")),
        }
    }
    Err(StorageError::new(StorageErrorKind::AlreadyExists, "no free file name available"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn candidates() {
        assert_eq!(candidate_name("a.zip", 0), "a.zip");
        assert_eq!(candidate_name("a.zip", 2), "a (2).zip");
        assert_eq!(candidate_name("README", 1), "README (1)");
        assert_eq!(candidate_name(".bashrc", 1), ".bashrc (1)");
        assert!(is_candidate_of("a.zip", "a.zip"));
        assert!(is_candidate_of("A (500).ZIP", "a.zip"));
        assert!(!is_candidate_of("a (0).zip", "a.zip"));
        assert!(!is_candidate_of("a (10000).zip", "a.zip"));
        assert!(!is_candidate_of("other (1).zip", "a.zip"));
    }

    #[test]
    fn choose_skips_existing_and_reserved_case_insensitive() {
        let d = tempfile::tempdir().unwrap();
        std::fs::write(d.path().join("f.bin"), b"x").unwrap();
        let reserved = |c: &str| c.eq_ignore_ascii_case("F (1).BIN");
        let n = choose_available_name(d.path(), "f.bin", 0, &reserved).unwrap();
        assert_eq!(n, "f (2).bin");
        // Windows is case-insensitive: "F.BIN" collides with "f.bin".
        let n = choose_available_name(d.path(), "F.BIN", 0, &|_| false).unwrap();
        assert_eq!(n, "F (1).BIN");
    }

    #[test]
    fn publish_never_overwrites() {
        let d = tempfile::tempdir().unwrap();
        std::fs::write(d.path().join("out.txt"), b"existing").unwrap();
        std::fs::write(d.path().join("out (1).txt"), b"existing1").unwrap();
        let src = d.path().join("tmp.part");
        std::fs::write(&src, b"new").unwrap();
        let p = publish_no_replace(&src, d.path(), "out.txt", &|_| false).unwrap();
        assert_eq!(p.file_name().unwrap(), "out (2).txt");
        assert_eq!(std::fs::read(d.path().join("out.txt")).unwrap(), b"existing");
        assert_eq!(std::fs::read(&p).unwrap(), b"new");
    }

    #[test]
    fn concurrent_publish_unique_names() {
        // T17: concurrent finalize never overwrites; each gets a distinct name.
        let d = tempfile::tempdir().unwrap();
        let dir = d.path().to_path_buf();
        let handles: Vec<_> = (0..8)
            .map(|i| {
                let dir = dir.clone();
                std::thread::spawn(move || {
                    let src = dir.join(format!("{i}.part"));
                    std::fs::write(&src, format!("content-{i}")).unwrap();
                    publish_no_replace(&src, &dir, "same.bin", &|_| false).unwrap()
                })
            })
            .collect();
        let mut names: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
        names.sort();
        names.dedup();
        assert_eq!(names.len(), 8);
        let mut contents: Vec<_> = names.iter().map(|p| std::fs::read_to_string(p).unwrap()).collect();
        contents.sort();
        contents.dedup();
        assert_eq!(contents.len(), 8);
    }
}
