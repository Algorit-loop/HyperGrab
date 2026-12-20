use std::path::PathBuf;

use windows_sys::Win32::System::Com::CoTaskMemFree;
use windows_sys::Win32::UI::Shell::{FOLDERID_Downloads, SHGetKnownFolderPath, KF_FLAG_DEFAULT};

/// `%LOCALAPPDATA%\HyperGrab`
pub fn default_data_dir() -> PathBuf {
    let base = std::env::var_os("LOCALAPPDATA")
        .map(PathBuf::from)
        .unwrap_or_else(|| std::env::temp_dir());
    base.join("HyperGrab")
}

/// The user's Downloads known folder (R19).
pub fn downloads_dir() -> Option<PathBuf> {
    let mut p: windows_sys::core::PWSTR = std::ptr::null_mut();
    // SAFETY: out pointer freed with CoTaskMemFree.
    let hr = unsafe { SHGetKnownFolderPath(&FOLDERID_Downloads, KF_FLAG_DEFAULT as _, std::ptr::null_mut(), &mut p) };
    if hr < 0 || p.is_null() {
        return std::env::var_os("USERPROFILE").map(|u| PathBuf::from(u).join("Downloads"));
    }
    let s = unsafe {
        let mut len = 0;
        while *p.add(len) != 0 {
            len += 1;
        }
        let s = String::from_utf16_lossy(std::slice::from_raw_parts(p, len));
        CoTaskMemFree(p as _);
        s
    };
    Some(PathBuf::from(s))
}
