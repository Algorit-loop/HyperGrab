//! Secret handling: URLs are DPAPI-protected in the DB; credentials live in the OS store.

use std::collections::HashMap;
use std::sync::Mutex;

pub trait Secrets: Send + Sync + 'static {
    fn protect(&self, plain: &[u8]) -> Result<Vec<u8>, String>;
    fn unprotect(&self, cipher: &[u8]) -> Result<Vec<u8>, String>;
    fn store_credential(&self, auth_ref: &str, secret: &[u8]) -> Result<(), String>;
    fn load_credential(&self, auth_ref: &str) -> Result<Option<Vec<u8>>, String>;
    fn delete_credential(&self, auth_ref: &str) -> Result<(), String>;
}

/// Production: DPAPI + Windows Credential Manager.
pub struct WindowsSecrets;

impl Secrets for WindowsSecrets {
    fn protect(&self, plain: &[u8]) -> Result<Vec<u8>, String> {
        hg_platform_windows::dpapi::protect(plain).map_err(|e| e.to_string())
    }
    fn unprotect(&self, cipher: &[u8]) -> Result<Vec<u8>, String> {
        hg_platform_windows::dpapi::unprotect(cipher).map_err(|e| e.to_string())
    }
    fn store_credential(&self, auth_ref: &str, secret: &[u8]) -> Result<(), String> {
        hg_platform_windows::credman::write(auth_ref, secret).map_err(|e| e.to_string())
    }
    fn load_credential(&self, auth_ref: &str) -> Result<Option<Vec<u8>>, String> {
        hg_platform_windows::credman::read(auth_ref).map_err(|e| e.to_string())
    }
    fn delete_credential(&self, auth_ref: &str) -> Result<(), String> {
        hg_platform_windows::credman::delete(auth_ref).map_err(|e| e.to_string())
    }
}

/// Tests / harness: real DPAPI for URLs, credentials kept in memory only
/// (does not touch the user's Credential Manager).
#[derive(Default)]
pub struct DpapiMemorySecrets {
    creds: Mutex<HashMap<String, Vec<u8>>>,
}

impl Secrets for DpapiMemorySecrets {
    fn protect(&self, plain: &[u8]) -> Result<Vec<u8>, String> {
        hg_platform_windows::dpapi::protect(plain).map_err(|e| e.to_string())
    }
    fn unprotect(&self, cipher: &[u8]) -> Result<Vec<u8>, String> {
        hg_platform_windows::dpapi::unprotect(cipher).map_err(|e| e.to_string())
    }
    fn store_credential(&self, auth_ref: &str, secret: &[u8]) -> Result<(), String> {
        self.creds.lock().unwrap().insert(auth_ref.into(), secret.to_vec());
        Ok(())
    }
    fn load_credential(&self, auth_ref: &str) -> Result<Option<Vec<u8>>, String> {
        Ok(self.creds.lock().unwrap().get(auth_ref).cloned())
    }
    fn delete_credential(&self, auth_ref: &str) -> Result<(), String> {
        self.creds.lock().unwrap().remove(auth_ref);
        Ok(())
    }
}
