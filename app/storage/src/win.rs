//! Thin safe wrappers over the Win32 APIs required by the storage layer.

use std::ffi::OsStr;
use std::fs::File;
use std::io;
use std::os::windows::ffi::OsStrExt;
use std::os::windows::io::AsRawHandle;
use std::path::Path;

use windows_sys::Win32::Foundation::{GetLastError, HANDLE};
use windows_sys::Win32::Storage::FileSystem::{
    GetDiskFreeSpaceExW, GetFileAttributesW, GetFileInformationByHandle, MoveFileExW, BY_HANDLE_FILE_INFORMATION,
    FILE_ATTRIBUTE_REPARSE_POINT, INVALID_FILE_ATTRIBUTES, MOVEFILE_WRITE_THROUGH,
};
use windows_sys::Win32::System::Ioctl::FSCTL_SET_SPARSE;
use windows_sys::Win32::System::IO::DeviceIoControl;

pub fn wide(p: &OsStr) -> Vec<u16> {
    p.encode_wide().chain(std::iter::once(0)).collect()
}

/// Mark a file as NTFS sparse so out-of-order writes don't zero-fill (spec §4.4).
pub fn set_sparse(file: &File) -> io::Result<()> {
    let mut returned = 0u32;
    // SAFETY: valid handle owned by `file`; no in/out buffers.
    let ok = unsafe {
        DeviceIoControl(
            file.as_raw_handle() as HANDLE,
            FSCTL_SET_SPARSE,
            std::ptr::null(),
            0,
            std::ptr::null_mut(),
            0,
            &mut returned,
            std::ptr::null_mut(),
        )
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Bytes available to the calling user on the volume containing `dir`.
pub fn disk_free_bytes(dir: &Path) -> io::Result<u64> {
    let w = wide(dir.as_os_str());
    let mut avail = 0u64;
    let mut total = 0u64;
    let mut free = 0u64;
    // SAFETY: NUL-terminated path, valid out pointers.
    let ok = unsafe { GetDiskFreeSpaceExW(w.as_ptr(), &mut avail, &mut total, &mut free) };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(avail)
}

/// Rename without ever replacing an existing destination (`MOVEFILE_REPLACE_EXISTING` NOT set).
/// Returns `Err` with raw OS error 80/183 if the destination exists.
pub fn move_no_replace(src: &Path, dst: &Path) -> io::Result<()> {
    let s = wide(src.as_os_str());
    let d = wide(dst.as_os_str());
    // SAFETY: NUL-terminated paths.
    let ok = unsafe { MoveFileExW(s.as_ptr(), d.as_ptr(), MOVEFILE_WRITE_THROUGH) };
    if ok == 0 {
        // SAFETY: trivially safe.
        let code = unsafe { GetLastError() };
        return Err(io::Error::from_raw_os_error(code as i32));
    }
    Ok(())
}

/// `Some(true)` if the path is a symlink/junction/other reparse point, `None` if it doesn't exist.
pub fn is_reparse_point(path: &Path) -> Option<bool> {
    let w = wide(path.as_os_str());
    // SAFETY: NUL-terminated path.
    let attrs = unsafe { GetFileAttributesW(w.as_ptr()) };
    if attrs == INVALID_FILE_ATTRIBUTES {
        return None;
    }
    Some(attrs & FILE_ATTRIBUTE_REPARSE_POINT != 0)
}

/// (volume serial, file index, last write FILETIME, size)
pub fn file_info(file: &File) -> io::Result<(u32, u64, u64, u64)> {
    let mut info: BY_HANDLE_FILE_INFORMATION = unsafe { std::mem::zeroed() };
    // SAFETY: valid handle and out struct.
    let ok = unsafe { GetFileInformationByHandle(file.as_raw_handle() as HANDLE, &mut info) };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    let index = ((info.nFileIndexHigh as u64) << 32) | info.nFileIndexLow as u64;
    let mtime = ((info.ftLastWriteTime.dwHighDateTime as u64) << 32) | info.ftLastWriteTime.dwLowDateTime as u64;
    let size = ((info.nFileSizeHigh as u64) << 32) | info.nFileSizeLow as u64;
    Ok((info.dwVolumeSerialNumber, index, mtime, size))
}
