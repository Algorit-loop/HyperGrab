#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

//! HyperGrab Windows Desktop UI host (Tauri v2, spec §8, §9, R05/R07/R24).
//!
//! - UI holds zero transfer state; [`Engine`] is the sole source of truth.
//! - Pressing `X` performs a graceful engine shutdown (flushing durable checkpoints within
//!   the 10 s grace window) and terminates the process completely (no tray/background).
//! - If shutdown hits the 10 s grace limit with unflushed transfers, emits `hg://closing`
//!   `timeout` so the user can confirm Force Exit.

use std::path::{Path, PathBuf};
use std::process::Command as ProcessCommand;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use serde::Serialize;
use tauri::{AppHandle, Emitter, Manager, State, WindowEvent};

use hg_application::{
    AuthInput, CancelMode, CreateJob, Engine, EngineConfig, PreferencesPatch, Snapshot, WindowsSecrets,
};
use hg_core::JobState;
use hg_platform_windows::{paths, WindowsNetworkMonitor};
use hg_transport_contract::AdapterRegistry;
use hg_transport_http::{HttpConfig, HttpTransport};

struct AppState {
    engine: Engine,
    closing: AtomicBool,
}

#[derive(Debug, Clone, Serialize)]
struct ClosingNotice {
    phase: &'static str,
    unflushed_jobs: Vec<String>,
}

const EXECUTABLE_EXTS: &[&str] = &[
    ".exe", ".msi", ".bat", ".cmd", ".ps1", ".vbs", ".vbe", ".js", ".jse", ".wsf", ".wsh", ".scr", ".com", ".msc",
    ".hta", ".reg",
];

fn is_executable_path(p: &Path) -> bool {
    let name = p.file_name().and_then(|n| n.to_str()).unwrap_or("").to_ascii_lowercase();
    EXECUTABLE_EXTS.iter().any(|ext| name.ends_with(ext))
}

#[tauri::command]
async fn get_snapshot(state: State<'_, Arc<AppState>>) -> Result<Snapshot, String> {
    state.engine.snapshot().await.map_err(|e| e.to_string())
}

#[tauri::command]
async fn create_job(state: State<'_, Arc<AppState>>, req: CreateJob) -> Result<String, String> {
    state.engine.create_job(req).await.map_err(|e| e.to_string())
}

#[tauri::command]
async fn create_batch(state: State<'_, Arc<AppState>>, reqs: Vec<CreateJob>) -> Result<Vec<String>, String> {
    let mut ids = Vec::with_capacity(reqs.len());
    for req in reqs {
        ids.push(state.engine.create_job(req).await.map_err(|e| e.to_string())?);
    }
    Ok(ids)
}

#[tauri::command]
async fn start_job(state: State<'_, Arc<AppState>>, id: String) -> Result<(), String> {
    state.engine.start_job(&id).await.map_err(|e| e.to_string())
}

#[tauri::command]
async fn pause_job(state: State<'_, Arc<AppState>>, id: String) -> Result<(), String> {
    state.engine.pause(&id).await.map_err(|e| e.to_string())
}

#[tauri::command]
async fn resume_job(state: State<'_, Arc<AppState>>, id: String) -> Result<(), String> {
    state.engine.resume(&id).await.map_err(|e| e.to_string())
}

#[tauri::command]
async fn cancel_job(state: State<'_, Arc<AppState>>, id: String, mode: CancelMode) -> Result<(), String> {
    state.engine.cancel(&id, mode).await.map_err(|e| e.to_string())
}

#[tauri::command]
async fn restart_job(state: State<'_, Arc<AppState>>, id: String, confirmed: bool) -> Result<(), String> {
    state.engine.restart(&id, confirmed).await.map_err(|e| e.to_string())
}

#[tauri::command]
async fn update_url(
    state: State<'_, Arc<AppState>>,
    id: String,
    url: String,
    authorization: Option<String>,
    cookie: Option<String>,
) -> Result<(), String> {
    if authorization.as_deref().map(|s| !s.is_empty()).unwrap_or(false)
        || cookie.as_deref().map(|s| !s.is_empty()).unwrap_or(false)
    {
        state
            .engine
            .update_auth(&id, AuthInput { authorization, cookie })
            .await
            .map_err(|e| e.to_string())?;
    }
    if !url.trim().is_empty() {
        state.engine.update_url(&id, url.trim()).await.map_err(|e| e.to_string())?;
    }
    Ok(())
}

#[tauri::command]
async fn reorder_queue(state: State<'_, Arc<AppState>>, order: Vec<String>) -> Result<(), String> {
    state.engine.reorder_queue(order).await.map_err(|e| e.to_string())
}

#[tauri::command]
async fn pause_all(state: State<'_, Arc<AppState>>) -> Result<(), String> {
    state.engine.pause_all().await.map_err(|e| e.to_string())
}

#[tauri::command]
async fn resume_all(state: State<'_, Arc<AppState>>) -> Result<(), String> {
    state.engine.resume_all().await.map_err(|e| e.to_string())
}

#[tauri::command]
async fn remove_history(state: State<'_, Arc<AppState>>, id: String) -> Result<(), String> {
    state.engine.remove_history(&id).await.map_err(|e| e.to_string())
}

#[tauri::command]
async fn set_preferences(state: State<'_, Arc<AppState>>, patch: PreferencesPatch) -> Result<(), String> {
    state.engine.set_preferences(patch).await.map_err(|e| e.to_string())
}

#[tauri::command]
async fn pick_folder(initial: Option<String>) -> Result<Option<String>, String> {
    tokio::task::spawn_blocking(move || {
        let mut dlg = rfd::FileDialog::new().set_title("Chọn thư mục lưu file");
        if let Some(dir) = initial.filter(|s| !s.trim().is_empty()) {
            let p = PathBuf::from(dir);
            if p.is_dir() {
                dlg = dlg.set_directory(p);
            }
        }
        Ok(dlg.pick_folder().map(|p| p.to_string_lossy().into_owned()))
    })
    .await
    .map_err(|e| e.to_string())?
}

#[tauri::command]
async fn open_completed_file(state: State<'_, Arc<AppState>>, id: String) -> Result<(), String> {
    let snap = state.engine.snapshot().await.map_err(|e| e.to_string())?;
    let job = snap.jobs.into_iter().find(|j| j.id == id).ok_or("không tìm thấy tác vụ")?;
    if job.state != JobState::Completed {
        return Err("file chưa hoàn tất tải xuống".into());
    }
    let path = job.final_path.ok_or("không có đường dẫn file")?;
    if !path.is_file() {
        return Err(format!("File không tồn tại: {}", path.display()));
    }
    // R24 defense-in-depth: never execute downloaded binaries directly.
    if is_executable_path(&path) {
        return Err("từ chối chạy trực tiếp file thực thi (R24); hãy dùng Mở thư mục".into());
    }
    tokio::task::spawn_blocking(move || shell_open_document(&path))
        .await
        .map_err(|e| e.to_string())?
}

#[tauri::command]
async fn open_in_folder(path: String, select_file: bool) -> Result<(), String> {
    let p = PathBuf::from(&path);
    if !p.exists() {
        return Err(format!("đường dẫn không tồn tại: {}", p.display()));
    }
    tokio::task::spawn_blocking(move || {
        if select_file && p.is_file() {
            shell_select_in_folder(&p)
        } else {
            let dir = if p.is_dir() { p } else { p.parent().unwrap_or(&p).to_path_buf() };
            ProcessCommand::new("explorer.exe")
                .arg(dir)
                .spawn()
                .map(|_| ())
                .map_err(|e| e.to_string())
        }
    })
    .await
    .map_err(|e| e.to_string())?
}

/// Highlights `path` in Windows File Explorer via `SHOpenFolderAndSelectItems`,
/// which handles commas, spaces, and Unicode characters safely (unlike `explorer.exe /select,`).
fn shell_select_in_folder(path: &Path) -> Result<(), String> {
    use std::ffi::c_void;
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::System::Com::{CoInitializeEx, CoUninitialize, COINIT_APARTMENTTHREADED};

    #[link(name = "shell32")]
    extern "system" {
        fn ILCreateFromPathW(psz_path: *const u16) -> *mut c_void;
        fn ILFree(pidl: *mut c_void);
        fn SHOpenFolderAndSelectItems(
            pidl_folder: *const c_void,
            cidl: u32,
            apidl: *const *const c_void,
            dw_flags: u32,
        ) -> i32;
    }

    let wide: Vec<u16> = path.as_os_str().encode_wide().chain(std::iter::once(0)).collect();
    // SAFETY: `wide` is NUL-terminated UTF-16; COM is initialized and balanced on this worker thread.
    unsafe {
        let hr_init = CoInitializeEx(std::ptr::null(), COINIT_APARTMENTTHREADED as u32);
        let pidl = ILCreateFromPathW(wide.as_ptr());
        let res = if pidl.is_null() {
            Err(format!("không thể định vị đường dẫn trong Shell: {}", path.display()))
        } else {
            let hr = SHOpenFolderAndSelectItems(pidl, 0, std::ptr::null(), 0);
            ILFree(pidl);
            if hr >= 0 {
                Ok(())
            } else {
                Err(format!("không thể mở File Explorer (HRESULT 0x{:08x})", hr as u32))
            }
        };
        if hr_init >= 0 {
            CoUninitialize();
        }
        res
    }
}

#[tauri::command]
fn force_exit(app: AppHandle) {
    app.exit(1);
}

fn shell_open_document(path: &Path) -> Result<(), String> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::UI::Shell::ShellExecuteW;

    let op: Vec<u16> = std::ffi::OsStr::new("open").encode_wide().chain(std::iter::once(0)).collect();
    let file: Vec<u16> = path.as_os_str().encode_wide().chain(std::iter::once(0)).collect();
    // SAFETY: NUL-terminated UTF-16 strings; non-executable path verified above.
    let rc = unsafe {
        ShellExecuteW(
            std::ptr::null_mut(),
            op.as_ptr(),
            file.as_ptr(),
            std::ptr::null(),
            std::ptr::null(),
            1, // SW_SHOWNORMAL
        )
    };
    if (rc as isize) <= 32 {
        return Err(format!("không thể mở file (ShellExecute code {})", rc as isize));
    }
    Ok(())
}

fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_env("HG_LOG").unwrap_or_else(|_| "info".into()))
        .init();

    let data_dir = std::env::var_os("HG_DATA_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(paths::default_data_dir);
    let dl_dir = std::env::var_os("HG_DOWNLOAD_DIR")
        .map(PathBuf::from)
        .or_else(paths::downloads_dir)
        .unwrap_or_else(|| data_dir.join("Downloads"));
    let _ = std::fs::create_dir_all(&dl_dir);

    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().expect("tokio runtime");
    let engine = rt.block_on(async {
        let cfg = EngineConfig::new(data_dir, dl_dir);
        let mut reg = AdapterRegistry::new();
        reg.register(Arc::new(HttpTransport::new(HttpConfig::default()).expect("HTTP transport")));
        let net = Arc::new(WindowsNetworkMonitor::start(Duration::from_secs(1), Duration::from_secs(3)));
        Engine::start(cfg, reg, net, Arc::new(WindowsSecrets)).await
    });

    let engine = match engine {
        Ok(e) => e,
        Err(err) => {
            eprintln!("HyperGrab cannot start: {err}");
            std::process::exit(2);
        }
    };

    tauri::async_runtime::set(rt.handle().clone());
    let app_state = Arc::new(AppState { engine, closing: AtomicBool::new(false) });

    tauri::Builder::default()
        .manage(app_state.clone())
        .setup(move |app| {
            let handle = app.handle().clone();
            let mut rx = app_state.engine.subscribe();
            tauri::async_runtime::spawn(async move {
                loop {
                    match rx.recv().await {
                        Ok(env) => {
                            let _ = handle.emit("hg://event", &env);
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                    }
                }
            });
            Ok(())
        })
        .on_window_event(|window, event| {
            if let WindowEvent::CloseRequested { api, .. } = event {
                let state = window.state::<Arc<AppState>>().inner().clone();
                // Always intercept X to save state & exit process cleanly (R05, R07).
                api.prevent_close();
                if state.closing.swap(true, Ordering::SeqCst) {
                    return;
                }
                let app = window.app_handle().clone();
                let _ = app.emit(
                    "hg://closing",
                    &ClosingNotice { phase: "saving", unflushed_jobs: Vec::new() },
                );
                tauri::async_runtime::spawn(async move {
                    match state.engine.shutdown().await {
                        Ok(rep) if rep.clean => {
                            app.exit(0);
                        }
                        Ok(rep) => {
                            let _ = app.emit(
                                "hg://closing",
                                &ClosingNotice { phase: "timeout", unflushed_jobs: rep.unflushed_jobs },
                            );
                        }
                        Err(_) => {
                            app.exit(0);
                        }
                    }
                });
            }
        })
        .invoke_handler(tauri::generate_handler![
            get_snapshot,
            create_job,
            create_batch,
            start_job,
            pause_job,
            resume_job,
            cancel_job,
            restart_job,
            update_url,
            reorder_queue,
            pause_all,
            resume_all,
            remove_history,
            set_preferences,
            pick_folder,
            open_completed_file,
            open_in_folder,
            force_exit,
        ])
        .run(tauri::generate_context!())
        .expect("error while running HyperGrab desktop application");
}
