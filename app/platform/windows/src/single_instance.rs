use windows_sys::Win32::Foundation::{CloseHandle, GetLastError, ERROR_ALREADY_EXISTS, HANDLE};
use windows_sys::Win32::System::Threading::CreateMutexW;

#[derive(Debug, thiserror::Error)]
#[error("another HyperGrab instance is already running for this data directory")]
pub struct AlreadyRunning;

/// Named OS mutex held for the life of the process (spec §6.3: two instances).
#[derive(Debug)]
pub struct SingleInstance {
    handle: HANDLE,
}

// SAFETY: a mutex handle can be closed from any thread.
unsafe impl Send for SingleInstance {}
unsafe impl Sync for SingleInstance {}

impl SingleInstance {
    /// `key` distinguishes data directories (e.g. a hash of the path).
    pub fn acquire(key: &str) -> Result<Self, AlreadyRunning> {
        let name: String = format!("Local\\HyperGrab.SingleInstance.{key}")
            .chars()
            .map(|c| if c == '\\' || c.is_ascii_alphanumeric() || c == '.' { c } else { '_' })
            .collect();
        let w = crate::wide(&name);
        // SAFETY: valid NUL-terminated name; default security.
        let handle = unsafe { CreateMutexW(std::ptr::null(), 0, w.as_ptr()) };
        // SAFETY: trivially safe.
        let err = unsafe { GetLastError() };
        if handle.is_null() {
            return Err(AlreadyRunning);
        }
        if err == ERROR_ALREADY_EXISTS {
            // SAFETY: we own this handle.
            unsafe { CloseHandle(handle) };
            return Err(AlreadyRunning);
        }
        Ok(Self { handle })
    }
}

impl Drop for SingleInstance {
    fn drop(&mut self) {
        // SAFETY: handle owned by us.
        unsafe { CloseHandle(self.handle) };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn second_acquire_fails_until_released() {
        let key = format!("test{}", std::process::id());
        let a = SingleInstance::acquire(&key).unwrap();
        assert!(SingleInstance::acquire(&key).is_err());
        drop(a);
        let _b = SingleInstance::acquire(&key).unwrap();
    }
}
