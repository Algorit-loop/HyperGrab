//! Blocking helpers for partial files: Chrome-like check on resume / crash recovery (both
//! contiguous single-stream and non-contiguous sparse parallel extents), ownership-checked
//! deletion, and cancellable SHA-256 fingerprinting.

use std::path::{Path, PathBuf};

use hg_core::IntervalSet;
use hg_persistence::ExtentRow;
use hg_storage::{part_file_name, FileIdentity, PartFile, StorageError, StorageErrorKind};
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

#[derive(Debug)]
pub enum PartialProblem {
    Missing,
    Modified(String),
    Storage(StorageError),
}

/// Validated non-overlapping durable intervals recorded in the database.
pub fn durable_intervals(extents: &[ExtentRow], total: Option<u64>) -> Result<IntervalSet, String> {
    IntervalSet::from_pieces(
        extents.iter().map(|e| (e.start, e.durable_offset)).filter(|(a, b)| b > a),
        total,
    )
    .map_err(|e| e.to_string())
}

/// Check an existing partial before resuming — Chrome-like, no read-back (Spec 1.3 / ADR 0008):
///
/// - missing -> `Missing`; a link/reparse point, a *different* file put in its place
///   (volume serial / file index changed) or a file shorter than the highest recorded byte
///   -> `Modified`;
/// - otherwise trusted; bytes written past the last checkpoint are truncated (they will be
///   downloaded again), never touching recorded upper extents across gaps.
pub fn verify_partial(path: &Path, intervals: &IntervalSet, last_identity: Option<&str>) -> Result<PartFile, PartialProblem> {
    // Short bounded retry on sharing violations (antivirus, a previous handle closing).
    let mut attempt = 0;
    let opened = loop {
        match PartFile::open_existing(path) {
            Err(e) if e.kind == StorageErrorKind::SharingViolation && attempt < 30 => {
                attempt += 1;
                std::thread::sleep(std::time::Duration::from_millis(100));
            }
            r => break r,
        }
    };
    let file = opened.map_err(|e| match e.kind {
        StorageErrorKind::NotFound => PartialProblem::Missing,
        StorageErrorKind::UnsafePath => PartialProblem::Modified("partial file is a link/reparse point".into()),
        _ => PartialProblem::Storage(e),
    })?;
    let max_end = intervals.ranges().last().map(|&(_, b)| b).unwrap_or(0);
    let len = file.len().map_err(PartialProblem::Storage)?;
    if len < max_end {
        return Err(PartialProblem::Modified(format!(
            "partial file is shorter ({len}) than highest downloaded offset ({max_end})"
        )));
    }
    if let Some(prev) = last_identity.and_then(FileIdentity::decode) {
        let cur = file.identity().map_err(PartialProblem::Storage)?;
        if !prev.same_file(&cur) {
            return Err(PartialProblem::Modified("partial file was replaced by another file".into()));
        }
    }
    if len > max_end {
        file.set_len(max_end).map_err(PartialProblem::Storage)?;
    }
    Ok(file)
}

/// Delete a partial file only if it is provably owned by the job: recorded staging
/// path, inside the target directory, named `<name>.<job-id>.part`, not a reparse point.
pub fn delete_owned_partial(staging: &Path, target_dir: &Path, job_id: &str) -> Result<(), StorageError> {
    let name = staging.file_name().and_then(|n| n.to_str()).unwrap_or("");
    let owned_name = name.ends_with(&format!(".{job_id}.part"));
    let parent_ok = staging.parent().map(|p| same_path(p, target_dir)).unwrap_or(false);
    if !owned_name || !parent_ok {
        return Err(StorageError::new(StorageErrorKind::UnsafePath, "refusing to delete a file not owned by this job"));
    }
    match hg_storage::win::is_reparse_point(staging) {
        None => return Ok(()), // nothing to delete
        Some(true) => {
            return Err(StorageError::new(StorageErrorKind::UnsafePath, "refusing to delete a reparse point"));
        }
        Some(false) => {}
    }
    std::fs::remove_file(staging).map_err(|e| StorageError::from_io(&e, "delete partial file"))
}

fn same_path(a: &Path, b: &Path) -> bool {
    let norm = |p: &Path| p.to_string_lossy().trim_end_matches(['\\', '/']).to_lowercase();
    norm(a) == norm(b)
}

/// Canonical staging path for a job.
pub fn staging_for(dir: &Path, final_name: &str, job_id: &str) -> PathBuf {
    dir.join(part_file_name(final_name, job_id))
}

/// SHA-256 of the first `len` bytes; checks `cancel` between blocks.
pub fn sha256_cancellable(file: &PartFile, len: u64, cancel: &CancellationToken) -> Result<Option<String>, StorageError> {
    const BLOCK: usize = 1 << 20;
    let mut h = Sha256::new();
    let mut buf = vec![0u8; BLOCK];
    let mut off = 0u64;
    while off < len {
        if cancel.is_cancelled() {
            return Ok(None);
        }
        let want = ((len - off) as usize).min(BLOCK);
        let n = file.read_at(off, &mut buf[..want])?;
        if n < want {
            return Err(StorageError::new(StorageErrorKind::Other, "partial file shorter than expected"));
        }
        h.update(&buf[..n]);
        off += n as u64;
    }
    Ok(Some(hex::encode(h.finalize())))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delete_refuses_foreign_files() {
        let d = tempfile_dir();
        let foreign = d.join("important.doc");
        std::fs::write(&foreign, b"x").unwrap();
        assert!(delete_owned_partial(&foreign, &d, "job1").is_err());
        assert!(foreign.exists());
        let other_job = d.join("a.bin.job2.part");
        std::fs::write(&other_job, b"x").unwrap();
        assert!(delete_owned_partial(&other_job, &d, "job1").is_err());
        let mine = d.join("a.bin.job1.part");
        std::fs::write(&mine, b"x").unwrap();
        // Wrong directory claim.
        assert!(delete_owned_partial(&mine, &d.join("sub"), "job1").is_err());
        delete_owned_partial(&mine, &d, "job1").unwrap();
        assert!(!mine.exists());
        // Missing file is fine.
        delete_owned_partial(&mine, &d, "job1").unwrap();
        std::fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn sparse_non_contiguous_partial_verifies_without_truncating_upper_extent() {
        let d = tempfile_dir();
        let p = d.join("sparse.job1.part");
        let f = PartFile::create_new(&p, true).unwrap();
        f.write_all_at(0, b"AAAA").unwrap();
        f.write_all_at(1024 * 1024, b"BBBB").unwrap();
        f.write_all_at(1024 * 1024 + 4, b"unrecorded tail").unwrap();
        let ident = f.identity().unwrap().encode();
        drop(f);

        let extents = vec![
            ExtentRow { start: 0, end: 4, durable_offset: 4, digest: None, status: "durable".into() },
            ExtentRow {
                start: 1024 * 1024,
                end: 1024 * 1024 + 4,
                durable_offset: 1024 * 1024 + 4,
                digest: None,
                status: "durable".into(),
            },
        ];
        let set = durable_intervals(&extents, Some(2 * 1024 * 1024)).unwrap();
        assert_eq!(set.total(), 8);
        let verified = verify_partial(&p, &set, Some(&ident)).unwrap();
        assert_eq!(verified.len().unwrap(), 1024 * 1024 + 4, "upper extent kept, unrecorded tail cut");
        drop(verified);

        // A different file put in its place is refused.
        std::fs::remove_file(&p).unwrap();
        std::fs::write(&p, vec![0u8; 1024 * 1024 + 4]).unwrap();
        assert!(matches!(verify_partial(&p, &set, Some(&ident)), Err(PartialProblem::Modified(_))));
        std::fs::remove_file(&p).unwrap();
        assert!(matches!(verify_partial(&p, &set, Some(&ident)), Err(PartialProblem::Missing)));
        std::fs::remove_dir_all(&d).unwrap();
    }

    fn tempfile_dir() -> PathBuf {
        let p = std::env::temp_dir().join(format!("hg-partial-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&p).unwrap();
        p
    }
}
