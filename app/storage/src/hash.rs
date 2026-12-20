//! SHA-256 fingerprints (only when the user supplied `expected_sha256`).
//! Spec 1.3 / ADR 0008: no per-chunk BLAKE3 digests any more (Chrome-like, no read-back).

use std::fs::File;
use std::path::Path;

use sha2::{Digest, Sha256};

use crate::error::StorageError;
use crate::part::read_full_at;

const BLOCK: usize = 1024 * 1024;

/// SHA-256 of the first `len` bytes of a file (exactly `len`; error if shorter).
pub fn sha256_file_prefix(file: &File, len: u64) -> Result<Option<String>, StorageError> {
    let mut h = Sha256::new();
    let mut buf = vec![0u8; BLOCK];
    let mut off = 0u64;
    while off < len {
        let want = ((len - off) as usize).min(BLOCK);
        let n = read_full_at(file, off, &mut buf[..want]).map_err(|e| StorageError::from_io(&e, "read for sha256"))?;
        if n < want {
            return Ok(None);
        }
        h.update(&buf[..n]);
        off += n as u64;
    }
    Ok(Some(hex::encode(h.finalize())))
}

pub fn sha256_path(path: &Path) -> Result<String, StorageError> {
    let f = File::open(path).map_err(|e| StorageError::from_io(&e, "open for sha256"))?;
    let len = f.metadata().map_err(|e| StorageError::from_io(&e, "stat"))?.len();
    Ok(sha256_file_prefix(&f, len)?.unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sha256_of_file() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("h");
        let data: Vec<u8> = (0..3_000_000u32).map(|i| (i % 251) as u8).collect();
        std::fs::write(&p, &data).unwrap();
        assert_eq!(sha256_path(&p).unwrap(), hex::encode(Sha256::digest(&data)));
        let f = File::open(&p).unwrap();
        assert_eq!(sha256_file_prefix(&f, 3_000_001).unwrap(), None);
    }
}
