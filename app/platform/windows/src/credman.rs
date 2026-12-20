//! Windows Credential Manager for user credentials referenced by `auth_ref`.

use windows_sys::Win32::Security::Credentials::{
    CredDeleteW, CredFree, CredReadW, CredWriteW, CREDENTIALW, CRED_PERSIST_LOCAL_MACHINE, CRED_TYPE_GENERIC,
};

#[derive(Debug, thiserror::Error)]
#[error("credential manager {op} failed (os error {code})")]
pub struct CredError {
    pub op: &'static str,
    pub code: i32,
}

fn target(auth_ref: &str) -> Vec<u16> {
    crate::wide(&format!("HyperGrab:{auth_ref}"))
}

fn last() -> i32 {
    std::io::Error::last_os_error().raw_os_error().unwrap_or(0)
}

pub fn write(auth_ref: &str, secret: &[u8]) -> Result<(), CredError> {
    let mut t = target(auth_ref);
    let mut user = crate::wide("HyperGrab");
    let mut cred: CREDENTIALW = unsafe { std::mem::zeroed() };
    cred.Type = CRED_TYPE_GENERIC;
    cred.TargetName = t.as_mut_ptr();
    cred.CredentialBlobSize = secret.len() as u32;
    cred.CredentialBlob = secret.as_ptr() as *mut u8;
    cred.Persist = CRED_PERSIST_LOCAL_MACHINE;
    cred.UserName = user.as_mut_ptr();
    // SAFETY: all pointers valid for the duration of the call.
    if unsafe { CredWriteW(&cred, 0) } == 0 {
        return Err(CredError { op: "write", code: last() });
    }
    Ok(())
}

pub fn read(auth_ref: &str) -> Result<Option<Vec<u8>>, CredError> {
    let t = target(auth_ref);
    let mut p: *mut CREDENTIALW = std::ptr::null_mut();
    // SAFETY: valid target, out pointer freed with CredFree.
    if unsafe { CredReadW(t.as_ptr(), CRED_TYPE_GENERIC, 0, &mut p) } == 0 {
        let code = last();
        if code == 1168 {
            return Ok(None); // ERROR_NOT_FOUND
        }
        return Err(CredError { op: "read", code });
    }
    let v = unsafe {
        let c = &*p;
        let v = std::slice::from_raw_parts(c.CredentialBlob, c.CredentialBlobSize as usize).to_vec();
        CredFree(p as _);
        v
    };
    Ok(Some(v))
}

pub fn delete(auth_ref: &str) -> Result<(), CredError> {
    let t = target(auth_ref);
    // SAFETY: valid target.
    if unsafe { CredDeleteW(t.as_ptr(), CRED_TYPE_GENERIC, 0) } == 0 {
        let code = last();
        if code != 1168 {
            return Err(CredError { op: "delete", code });
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Writes to the real Windows Credential Manager, so it is opt-in:
    /// `cargo test -p hg-platform-windows -- --ignored`
    #[test]
    #[ignore]
    fn roundtrip() {
        let r = format!("test-{}", std::process::id());
        write(&r, b"token").unwrap();
        assert_eq!(read(&r).unwrap().as_deref(), Some(&b"token"[..]));
        delete(&r).unwrap();
        assert_eq!(read(&r).unwrap(), None);
    }
}
