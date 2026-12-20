//! DPAPI (CryptProtectData) for secrets that must be persisted, e.g. signed URLs
//! (spec §8.1: "URL có signed query cần lưu để resume, bảo vệ bằng DPAPI").

use windows_sys::Win32::Foundation::LocalFree;
use windows_sys::Win32::Security::Cryptography::{
    CryptProtectData, CryptUnprotectData, CRYPTPROTECT_UI_FORBIDDEN, CRYPT_INTEGER_BLOB,
};

const ENTROPY: &[u8] = b"HyperGrab.secret.v1";

#[derive(Debug, thiserror::Error)]
#[error("DPAPI {op} failed (os error {code})")]
pub struct DpapiError {
    pub op: &'static str,
    pub code: i32,
}

fn blob(data: &[u8]) -> CRYPT_INTEGER_BLOB {
    CRYPT_INTEGER_BLOB { cbData: data.len() as u32, pbData: data.as_ptr() as *mut u8 }
}

/// Encrypt for the current Windows user.
pub fn protect(plain: &[u8]) -> Result<Vec<u8>, DpapiError> {
    let input = blob(plain);
    let entropy = blob(ENTROPY);
    let mut out = CRYPT_INTEGER_BLOB { cbData: 0, pbData: std::ptr::null_mut() };
    // SAFETY: input blobs point to live slices; out is freed with LocalFree.
    let ok = unsafe {
        CryptProtectData(&input, std::ptr::null(), &entropy, std::ptr::null(), std::ptr::null(), CRYPTPROTECT_UI_FORBIDDEN, &mut out)
    };
    if ok == 0 {
        return Err(DpapiError { op: "protect", code: std::io::Error::last_os_error().raw_os_error().unwrap_or(0) });
    }
    // SAFETY: DPAPI returned a valid buffer of cbData bytes.
    let v = unsafe { std::slice::from_raw_parts(out.pbData, out.cbData as usize).to_vec() };
    unsafe { LocalFree(out.pbData as _) };
    Ok(v)
}

pub fn unprotect(cipher: &[u8]) -> Result<Vec<u8>, DpapiError> {
    let input = blob(cipher);
    let entropy = blob(ENTROPY);
    let mut out = CRYPT_INTEGER_BLOB { cbData: 0, pbData: std::ptr::null_mut() };
    // SAFETY: as above.
    let ok = unsafe {
        CryptUnprotectData(&input, std::ptr::null_mut(), &entropy, std::ptr::null(), std::ptr::null(), CRYPTPROTECT_UI_FORBIDDEN, &mut out)
    };
    if ok == 0 {
        return Err(DpapiError { op: "unprotect", code: std::io::Error::last_os_error().raw_os_error().unwrap_or(0) });
    }
    let v = unsafe { std::slice::from_raw_parts(out.pbData, out.cbData as usize).to_vec() };
    unsafe { LocalFree(out.pbData as _) };
    Ok(v)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_and_not_plaintext() {
        let secret = b"https://cdn.example.com/f.zip?X-Amz-Signature=deadbeef";
        let c = protect(secret).unwrap();
        assert!(!c.windows(8).any(|w| w == b"deadbeef"));
        assert_eq!(unprotect(&c).unwrap(), secret);
        let mut bad = c.clone();
        let n = bad.len();
        bad[n - 1] ^= 0xFF;
        assert!(unprotect(&bad).is_err());
    }
}
