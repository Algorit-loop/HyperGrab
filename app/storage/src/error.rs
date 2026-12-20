use std::io;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageErrorKind {
    DiskFull,
    AccessDenied,
    SharingViolation,
    /// Removable drive removed / network share gone / device not ready.
    DeviceUnavailable,
    NotFound,
    PathTooLong,
    /// Path rejected by safety policy (reparse point, outside target dir, ...).
    UnsafePath,
    AlreadyExists,
    Other,
}

#[derive(Debug, Clone, thiserror::Error)]
#[error("{kind:?}: {message}")]
pub struct StorageError {
    pub kind: StorageErrorKind,
    pub message: String,
    pub os_code: Option<i32>,
}

impl StorageError {
    pub fn new(kind: StorageErrorKind, message: impl Into<String>) -> Self {
        Self { kind, message: message.into(), os_code: None }
    }

    /// Map a Windows error code (`GetLastError`/`raw_os_error`) to a kind.
    pub fn kind_from_os_code(code: i32) -> StorageErrorKind {
        match code {
            112 | 39 => StorageErrorKind::DiskFull,             // ERROR_DISK_FULL, ERROR_HANDLE_DISK_FULL
            5 => StorageErrorKind::AccessDenied,               // ERROR_ACCESS_DENIED
            32 | 33 => StorageErrorKind::SharingViolation,     // ERROR_SHARING_VIOLATION, ERROR_LOCK_VIOLATION
            21 | 55 | 1167 | 31 | 433 | 53 | 64 | 67 | 1231 => {
                // NOT_READY, DEV_NOT_EXIST, DEVICE_NOT_CONNECTED, GEN_FAILURE, NO_SUCH_DEVICE,
                // BAD_NETPATH, NETNAME_DELETED, BAD_NET_NAME, NETWORK_UNREACHABLE
                StorageErrorKind::DeviceUnavailable
            }
            2 | 3 => StorageErrorKind::NotFound,
            206 => StorageErrorKind::PathTooLong,
            80 | 183 => StorageErrorKind::AlreadyExists,
            _ => StorageErrorKind::Other,
        }
    }

    pub fn from_io(err: &io::Error, context: &str) -> Self {
        let os_code = err.raw_os_error();
        let kind = match os_code {
            Some(c) => Self::kind_from_os_code(c),
            None => match err.kind() {
                io::ErrorKind::NotFound => StorageErrorKind::NotFound,
                io::ErrorKind::PermissionDenied => StorageErrorKind::AccessDenied,
                io::ErrorKind::AlreadyExists => StorageErrorKind::AlreadyExists,
                _ => StorageErrorKind::Other,
            },
        };
        Self { kind, message: format!("{context}: {err}"), os_code }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classify_os_codes() {
        let e = io::Error::from_raw_os_error(112);
        assert_eq!(StorageError::from_io(&e, "w").kind, StorageErrorKind::DiskFull);
        let e = io::Error::from_raw_os_error(5);
        assert_eq!(StorageError::from_io(&e, "w").kind, StorageErrorKind::AccessDenied);
        let e = io::Error::from_raw_os_error(21);
        assert_eq!(StorageError::from_io(&e, "w").kind, StorageErrorKind::DeviceUnavailable);
        let e = io::Error::from_raw_os_error(1167);
        assert_eq!(StorageError::from_io(&e, "w").kind, StorageErrorKind::DeviceUnavailable);
    }
}
