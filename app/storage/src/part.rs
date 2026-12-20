//! Partial (`.part`) file with positional writes.

use std::fs::{File, OpenOptions};
use std::io;
use std::os::windows::fs::{FileExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

use windows_sys::Win32::Storage::FileSystem::{FILE_FLAG_OPEN_REPARSE_POINT, FILE_SHARE_READ};

use crate::error::{StorageError, StorageErrorKind};
use crate::win;


/// Physical identity of a file, used to detect replacement/modification between runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileIdentity {
    pub volume_serial: u32,
    pub file_index: u64,
    pub last_write: u64,
    pub len: u64,
}

impl FileIdentity {
    /// Stable textual form for persistence.
    pub fn encode(&self) -> String {
        format!("{:08x}:{:016x}:{:016x}:{}", self.volume_serial, self.file_index, self.last_write, self.len)
    }
    pub fn decode(s: &str) -> Option<Self> {
        let mut it = s.split(':');
        let v = u32::from_str_radix(it.next()?, 16).ok()?;
        let i = u64::from_str_radix(it.next()?, 16).ok()?;
        let m = u64::from_str_radix(it.next()?, 16).ok()?;
        let l = it.next()?.parse().ok()?;
        Some(Self { volume_serial: v, file_index: i, last_write: m, len: l })
    }
    /// Same physical file (ignores content changes).
    pub fn same_file(&self, other: &FileIdentity) -> bool {
        self.volume_serial == other.volume_serial && self.file_index == other.file_index
    }
}

/// An open `.part` file. Opened with `FILE_SHARE_READ` only, so other processes cannot
/// write, rename or delete it while we hold the handle (spec §6.3).
#[derive(Debug)]
pub struct PartFile {
    file: File,
    path: PathBuf,
}

impl PartFile {
    /// Create a new part file; fails if anything already exists at `path`.
    pub fn create_new(path: &Path, sparse: bool) -> Result<Self, StorageError> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .share_mode(FILE_SHARE_READ)
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
            .open(path)
            .map_err(|e| StorageError::from_io(&e, "create partial file"))?;
        if sparse {
            // Not fatal: FAT/exFAT volumes don't support sparse files.
            let _ = win::set_sparse(&file);
        }
        Ok(Self { file, path: path.to_path_buf() })
    }

    /// Open an existing part file for resume. Refuses reparse points.
    pub fn open_existing(path: &Path) -> Result<Self, StorageError> {
        match win::is_reparse_point(path) {
            None => return Err(StorageError::new(StorageErrorKind::NotFound, "partial file not found")),
            Some(true) => return Err(StorageError::new(StorageErrorKind::UnsafePath, "partial file is a reparse point")),
            Some(false) => {}
        }
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .share_mode(FILE_SHARE_READ)
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
            .open(path)
            .map_err(|e| StorageError::from_io(&e, "open partial file"))?;
        Ok(Self { file, path: path.to_path_buf() })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Positional write of the whole buffer.
    pub fn write_all_at(&self, mut offset: u64, mut buf: &[u8]) -> Result<(), StorageError> {
        while !buf.is_empty() {
            let n = self.file.seek_write(buf, offset).map_err(|e| StorageError::from_io(&e, "write partial file"))?;
            if n == 0 {
                return Err(StorageError::new(StorageErrorKind::Other, "write returned 0 bytes"));
            }
            buf = &buf[n..];
            offset += n as u64;
        }
        Ok(())
    }

    /// Positional read filling `buf` (short only at EOF). Returns bytes read.
    pub fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<usize, StorageError> {
        read_full_at(&self.file, offset, buf).map_err(|e| StorageError::from_io(&e, "read partial file"))
    }

    /// Flush data to stable storage (`FlushFileBuffers`). Not called on the download hot path
    /// since Spec 1.3 / ADR 0008 (Chrome-like data safety); kept for explicit callers/tests.
    pub fn sync(&self) -> Result<(), StorageError> {
        self.file.sync_data().map_err(|e| StorageError::from_io(&e, "flush partial file"))
    }

    pub fn len(&self) -> Result<u64, StorageError> {
        self.file.metadata().map(|m| m.len()).map_err(|e| StorageError::from_io(&e, "stat partial file"))
    }

    pub fn set_len(&self, len: u64) -> Result<(), StorageError> {
        self.file.set_len(len).map_err(|e| StorageError::from_io(&e, "truncate partial file"))
    }

    pub fn identity(&self) -> Result<FileIdentity, StorageError> {
        let (v, i, m, l) = win::file_info(&self.file).map_err(|e| StorageError::from_io(&e, "file identity"))?;
        Ok(FileIdentity { volume_serial: v, file_index: i, last_write: m, len: l })
    }

    pub fn file(&self) -> &File {
        &self.file
    }
}

pub(crate) fn read_full_at(file: &File, mut offset: u64, buf: &mut [u8]) -> io::Result<usize> {
    let mut filled = 0;
    while filled < buf.len() {
        match file.seek_read(&mut buf[filled..], offset) {
            Ok(0) => break,
            Ok(n) => {
                filled += n;
                offset += n as u64;
            }
            Err(e) if e.raw_os_error() == Some(38) => break, // ERROR_HANDLE_EOF
            Err(e) => return Err(e),
        }
    }
    Ok(filled)
}

/// Identity of a file on disk without keeping it open.
pub fn identity_of(path: &Path) -> Result<FileIdentity, StorageError> {
    let f = OpenOptions::new()
        .read(true)
        .share_mode(FILE_SHARE_READ | windows_sys::Win32::Storage::FileSystem::FILE_SHARE_WRITE)
        .open(path)
        .map_err(|e| StorageError::from_io(&e, "open for identity"))?;
    let (v, i, m, l) = win::file_info(&f).map_err(|e| StorageError::from_io(&e, "file identity"))?;
    Ok(FileIdentity { volume_serial: v, file_index: i, last_write: m, len: l })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn positional_writes_and_sparse() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("x.part");
        let f = PartFile::create_new(&p, true).unwrap();
        // Write beyond 4 GiB to exercise 64-bit offsets on a sparse file (T25-style).
        let far = 5u64 * 1024 * 1024 * 1024;
        f.write_all_at(far, b"tail").unwrap();
        f.write_all_at(0, b"head").unwrap();
        f.sync().unwrap();
        assert_eq!(f.len().unwrap(), far + 4);
        let mut b = [0u8; 4];
        f.read_at(far, &mut b).unwrap();
        assert_eq!(&b, b"tail");
        f.read_at(0, &mut b).unwrap();
        assert_eq!(&b, b"head");
        // create_new refuses to clobber.
        assert!(PartFile::create_new(&p, false).is_err());
    }

    #[test]
    fn share_mode_blocks_delete_and_rename() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("y.part");
        let f = PartFile::create_new(&p, false).unwrap();
        assert!(std::fs::remove_file(&p).is_err());
        assert!(std::fs::rename(&p, dir.path().join("z")).is_err());
        drop(f);
        std::fs::remove_file(&p).unwrap();
    }

    #[test]
    fn identity_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("i.part");
        let f = PartFile::create_new(&p, false).unwrap();
        let id = f.identity().unwrap();
        assert_eq!(FileIdentity::decode(&id.encode()), Some(id));
    }
}
