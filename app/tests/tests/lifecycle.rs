//! App/job lifecycle and storage: T10, T11, T13, T14, T16, T17, T23, T24, T26, T28.

use std::time::Duration;

use hg_application::{CancelMode, CommandError, CreateJob, Event, VerifyLabel, WriteFault};
use hg_core::{JobState, ReasonCode};
use hg_tests::harness::{path_of, read};
use hg_tests::{fixture, sha256_hex, Harness, Reply, Route, TestServer};

const T: Duration = Duration::from_secs(60);
const MIB: usize = 1024 * 1024;

fn cj(url: String) -> CreateJob {
    CreateJob { url, ..Default::default() }
}

async fn slow(srv: &TestServer, path: &str, len: usize, seed: u64) -> bytes::Bytes {
    let body = fixture(len, seed);
    srv.add(path, Route::new(body.clone()).rate(2 * MIB as u64));
    body
}

#[tokio::test(flavor = "multi_thread")]
async fn t10_cancel_keep_delete_and_completed() {
    let srv = TestServer::start().await;
    let h = Harness::new().await;
    let sibling = h.download_dir().join("unrelated.txt");
    std::fs::write(&sibling, b"user data").unwrap();

    // Keep: data + metadata stay; restore is possible.
    let body = slow(&srv, "/keep", 4 * MIB, 1).await;
    let a = h.engine.create_job(cj(srv.url("/keep"))).await.unwrap();
    h.wait_for(&a, T, |j| j.durable > 300_000).await;
    h.engine.cancel(&a, CancelMode::Keep).await.unwrap();
    let v = h.job(&a).await;
    assert_eq!(v.state, JobState::CancelledKeep);
    assert!(v.staging_path.as_ref().unwrap().exists());
    srv.update("/keep", |r| r.rate = None);
    h.engine.resume(&a).await.unwrap(); // explicit restore
    assert_eq!(read(path_of(&h.wait_state(&a, JobState::Completed, T).await)), body);

    // Delete: only the job's partial is removed.
    slow(&srv, "/del", 4 * MIB, 2).await;
    let b = h.engine.create_job(cj(srv.url("/del"))).await.unwrap();
    let vb = h.wait_for(&b, T, |j| j.durable > 300_000).await;
    let part = vb.staging_path.unwrap();
    h.engine.cancel(&b, CancelMode::Delete).await.unwrap();
    assert_eq!(h.job(&b).await.state, JobState::CancelledDelete);
    assert!(!part.exists());
    assert!(sibling.exists(), "unrelated files untouched");
    assert!(matches!(h.engine.resume(&b).await, Err(CommandError::InvalidState { .. })));

    // Cancel on a completed job never deletes the published file.
    let done = h.job(&a).await;
    assert!(matches!(h.engine.cancel(&a, CancelMode::Delete).await, Err(CommandError::InvalidState { .. })));
    assert!(path_of(&done).exists());
}

#[tokio::test(flavor = "multi_thread")]
async fn t11_close_while_downloading_then_reopen_does_not_autostart() {
    let srv = TestServer::start().await;
    let mut h = Harness::new().await;
    let body = slow(&srv, "/x", 6 * MIB, 3).await;
    let id = h.engine.create_job(cj(srv.url("/x"))).await.unwrap();
    let before = h.wait_for(&id, T, |j| j.durable > 500_000).await;
    let t0 = std::time::Instant::now();
    h.restart().await; // asserts the shutdown was clean
    assert!(t0.elapsed() < Duration::from_secs(10), "exit within grace");
    let v = h.job(&id).await;
    assert_eq!(v.state, JobState::Interrupted);
    assert_eq!(v.reason, ReasonCode::AppExit);
    assert!(v.durable >= before.durable, "checkpoint flushed on exit");
    let n = srv.requests_for("/x").len();
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(srv.requests_for("/x").len(), n, "no auto resume on reopen (R06)");
    srv.update("/x", |r| r.rate = None);
    h.engine.resume(&id).await.unwrap();
    assert_eq!(read(path_of(&h.wait_state(&id, JobState::Completed, T).await)), body);
}

#[tokio::test(flavor = "multi_thread")]
async fn t26_queue_survives_restart_without_autostart() {
    let srv = TestServer::start().await;
    let mut h = Harness::new().await;
    let mut ids = vec![];
    for i in 0..3 {
        slow(&srv, &format!("/q{i}"), 3 * MIB, 10 + i).await;
        ids.push(h.engine.create_job(cj(srv.url(&format!("/q{i}")))).await.unwrap());
    }
    h.wait_for(&ids[0], T, |j| j.durable > 100_000).await;
    assert_eq!(h.job(&ids[1]).await.state, JobState::Queued);
    h.restart().await;
    assert_eq!(h.job(&ids[0]).await.state, JobState::Interrupted);
    for id in &ids[1..] {
        let v = h.job(id).await;
        assert_eq!(v.state, JobState::Queued);
        assert!(v.dispatch_hold);
    }
    let total = srv.requests().len();
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert_eq!(srv.requests().len(), total, "nothing dispatched after restart");
    for i in 0..3 {
        srv.update(&format!("/q{i}"), |r| r.rate = None);
    }
    h.engine.resume_all().await.unwrap();
    for id in &ids {
        h.wait_state(id, JobState::Completed, T).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn t13_crash_between_rename_and_db_commit() {
    let srv = TestServer::start().await;
    let body = fixture(MIB, 4);
    srv.add("/c", Route::new(body.clone()));
    let mut h = Harness::new().await;
    let id = h.engine.create_job(cj(srv.url("/c"))).await.unwrap();
    let v = h.wait_state(&id, JobState::Completed, T).await;
    let final_path = path_of(&v);
    let part = h.download_dir().join(format!("c.{id}.part"));
    h.engine.shutdown().await.unwrap();

    let set_finalizing = |data: &std::path::Path| {
        let mut s = hg_persistence::Store::open(&data.join("hypergrab.db")).unwrap();
        let mut row = s.get_job(&id).unwrap().unwrap();
        row.state = "FINALIZING".into();
        row.final_path = None;
        row.staging_path = Some(part.to_string_lossy().into_owned());
        s.update_job(&row).unwrap();
    };

    // A) Renamed, DB not updated: reconcile adopts the published file by size + hash.
    set_finalizing(h.data_dir());
    h.engine = restart_engine(&h).await;
    let v = h.job(&id).await;
    assert_eq!(v.state, JobState::Completed);
    assert_eq!(path_of(&v), final_path);
    assert_eq!(h.files_in_download_dir(), vec!["c".to_string()]);

    // B) Crash before the rename: the partial still exists -> INTERRUPTED, manual resume publishes once.
    h.engine.shutdown().await.unwrap();
    std::fs::rename(&final_path, &part).unwrap();
    set_finalizing(h.data_dir());
    h.engine = restart_engine(&h).await;
    assert_eq!(h.job(&id).await.state, JobState::Interrupted);
    h.engine.resume(&id).await.unwrap();
    let v = h.wait_state(&id, JobState::Completed, T).await;
    assert_eq!(read(path_of(&v)), body);
    assert_eq!(h.files_in_download_dir(), vec!["c".to_string()]);

    // C) A different file with the same name is never adopted or touched.
    h.engine.shutdown().await.unwrap();
    std::fs::write(&final_path, b"someone else's file").unwrap();
    set_finalizing(h.data_dir());
    h.engine = restart_engine(&h).await;
    let v = h.job(&id).await;
    assert_eq!(v.state, JobState::ActionRequired);
    assert_eq!(std::fs::read(&final_path).unwrap(), b"someone else's file");
}

async fn restart_engine(h: &Harness) -> hg_application::Engine {
    let mut reg = hg_transport_contract::AdapterRegistry::new();
    reg.register(std::sync::Arc::new(hg_transport_http::HttpTransport::new(h.http_cfg.clone()).unwrap()));
    hg_application::Engine::start(h.cfg.clone(), reg, std::sync::Arc::new(h.net.clone()), h.secrets.clone())
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn t16_completed_file_moved() {
    let srv = TestServer::start().await;
    let body = fixture(300_000, 5);
    srv.add("/m.bin", Route::new(body.clone()));
    let mut h = Harness::new().await;
    let id = h.engine.create_job(cj(srv.url("/m.bin"))).await.unwrap();
    let v = h.wait_state(&id, JobState::Completed, T).await;
    let moved = h.download_dir().join("elsewhere.bin");
    std::fs::rename(path_of(&v), &moved).unwrap();
    h.restart().await;
    let v = h.job(&id).await;
    assert_eq!(v.state, JobState::Completed);
    assert_eq!(v.final_exists, Some(false), "history reports missing file at old path (R16)");
    assert_eq!(srv.requests_for("/m.bin").len(), 1, "never re-downloaded");
    assert!(moved.is_file(), "moved file untouched");
}

#[tokio::test(flavor = "multi_thread")]
async fn t17_duplicate_names_get_suffixes_and_nothing_is_overwritten() {
    let srv = TestServer::start().await;
    let h = Harness::new().await;
    std::fs::write(h.download_dir().join("same.bin"), b"pre-existing").unwrap();
    let mut ids = vec![];
    for i in 0..3 {
        let p = format!("/d{i}/same.bin");
        srv.add(&p, Route::new(fixture(200_000, 30 + i)));
        ids.push(h.engine.create_job(cj(srv.url(&p))).await.unwrap());
    }
    let mut names = vec![];
    for (i, id) in ids.iter().enumerate() {
        let v = h.wait_state(id, JobState::Completed, T).await;
        assert_eq!(read(path_of(&v)), fixture(200_000, 30 + i as u64));
        names.push(v.file_name);
    }
    names.sort();
    assert_eq!(names, vec!["same (1).bin", "same (2).bin", "same (3).bin"]);
    assert_eq!(std::fs::read(h.download_dir().join("same.bin")).unwrap(), b"pre-existing");
}

#[tokio::test(flavor = "multi_thread")]
async fn t14_disk_full_before_start() {
    let srv = TestServer::start().await;
    srv.add("/big", Route::new(fixture(2 * MIB, 6)));
    let h = Harness::with(|c| c.free_space_override = Some(1024), |_| {}).await;
    let mut ev = h.engine.subscribe();
    let id = h.engine.create_job(cj(srv.url("/big"))).await.unwrap();
    let v = h.wait_state(&id, JobState::Failed, T).await;
    assert_eq!(v.reason, ReasonCode::DiskFull);
    let mut saw = false;
    while let Ok(e) = ev.try_recv() {
        if matches!(e.event, Event::StorageError { reason: ReasonCode::DiskFull, .. }) {
            saw = true;
        }
    }
    assert!(saw, "StorageError event emitted");
}

async fn write_fault_case(code: i32, want: ReasonCode) {
    let srv = TestServer::start().await;
    srv.add("/w", Route::new(fixture(3 * MIB, 7)).rate(4 * MIB as u64));
    let h = Harness::with(|c| c.write_fault = Some(WriteFault { after: 1_000_000, os_code: code }), |_| {}).await;
    let id = h.engine.create_job(cj(srv.url("/w"))).await.unwrap();
    let v = h.wait_state(&id, JobState::Failed, T).await;
    assert_eq!(v.reason, want, "os error {code}");
    assert!(v.durable <= 1_000_000);
    let part = v.staging_path.unwrap();
    assert!(part.exists(), "partial kept on storage error");
    assert!(v.final_path.is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn t14_disk_full_permission_denied_device_removed_during_write() {
    write_fault_case(112, ReasonCode::DiskFull).await; // ERROR_DISK_FULL
    write_fault_case(5, ReasonCode::PermissionDenied).await; // ERROR_ACCESS_DENIED
    write_fault_case(21, ReasonCode::StorageError).await; // ERROR_NOT_READY (drive removed)
}

#[tokio::test(flavor = "multi_thread")]
async fn t23_checksum_mismatch_is_not_published() {
    let srv = TestServer::start().await;
    let body = fixture(500_000, 8);
    srv.add("/sum", Route::new(body.clone()));
    let h = Harness::new().await;
    let bad = h
        .engine
        .create_job(CreateJob { url: srv.url("/sum"), expected_sha256: Some("00".repeat(32)), ..Default::default() })
        .await
        .unwrap();
    let v = h.wait_state(&bad, JobState::ActionRequired, T).await;
    assert_eq!(v.reason, ReasonCode::ChecksumMismatch);
    assert!(v.final_path.is_none());
    assert!(v.staging_path.unwrap().exists(), "kept as partial");
    assert!(!h.download_dir().join("sum").exists());

    let good = h
        .engine
        .create_job(CreateJob { url: srv.url("/sum"), expected_sha256: Some(sha256_hex(&body)), ..Default::default() })
        .await
        .unwrap();
    let v = h.wait_state(&good, JobState::Completed, T).await;
    assert_eq!(v.verification, Some(VerifyLabel::VerifiedChecksum));
    assert_eq!(v.reason, ReasonCode::VerifiedChecksum);
}

#[tokio::test(flavor = "multi_thread")]
async fn t24_command_storm_has_no_ghost_transfers() {
    let srv = TestServer::start().await;
    let body = slow(&srv, "/g", 6 * MIB, 9).await;
    let h = Harness::new().await;
    let id = h.engine.create_job(cj(srv.url("/g"))).await.unwrap();
    h.wait_for(&id, T, |j| j.durable > 100_000).await;
    for _ in 0..15 {
        let e = h.engine.clone();
        let i = id.clone();
        let p = tokio::spawn(async move { e.pause(&i).await });
        let _ = h.engine.resume(&id).await;
        let _ = p.await;
        let _ = h.engine.resume(&id).await;
    }
    h.engine.cancel(&id, CancelMode::Keep).await.unwrap();
    assert_eq!(h.job(&id).await.state, JobState::CancelledKeep);
    let mut ev = h.engine.subscribe();
    let n = srv.requests_for("/g").len();
    tokio::time::sleep(Duration::from_millis(800)).await;
    assert_eq!(srv.requests_for("/g").len(), n, "no ghost transfer after cancel");
    while let Ok(e) = ev.try_recv() {
        if let Event::ProgressUpdated { job_id, .. } = e.event {
            assert_ne!(job_id, id, "no progress from a stale lease");
        }
    }
    assert_eq!(h.job(&id).await.state, JobState::CancelledKeep);
    srv.update("/g", |r| r.rate = None);
    h.engine.resume(&id).await.unwrap();
    assert_eq!(read(path_of(&h.wait_state(&id, JobState::Completed, T).await)), body);
}

#[tokio::test(flavor = "multi_thread")]
async fn t28_pending_retry_then_pause_or_exit_does_not_revive() {
    let srv = TestServer::start().await;
    srv.add("/r", Route::new(fixture(100_000, 10)));
    srv.update("/r", |r| {
        r.replies.push_back(Reply::Status { code: 503, headers: vec![("Retry-After".into(), "2".into())] })
    });
    srv.add("/r2", Route::new(fixture(100_000, 11)));
    srv.update("/r2", |r| {
        r.replies.push_back(Reply::Status { code: 503, headers: vec![("Retry-After".into(), "2".into())] })
    });
    let mut h = Harness::new().await;
    let a = h.engine.create_job(cj(srv.url("/r"))).await.unwrap();
    let b = h.engine.create_job(cj(srv.url("/r2"))).await.unwrap();
    // One active download at a time: pausing `a` (waiting on its retry timer) hands the
    // slot to `b`, which then waits on its own retry timer.
    h.wait_state(&a, JobState::Retrying, T).await;
    assert_eq!(h.job(&b).await.state, JobState::Queued);
    h.engine.pause(&a).await.unwrap();
    h.wait_state(&b, JobState::Retrying, T).await;
    // Exit while b is waiting for its retry timer.
    h.restart().await;
    tokio::time::sleep(Duration::from_millis(2600)).await;
    assert_eq!(h.job(&a).await.state, JobState::Paused);
    assert_eq!(h.job(&b).await.state, JobState::Interrupted);
    assert_eq!(srv.requests_for("/r").len(), 1, "retry timer did not revive the job");
    assert_eq!(srv.requests_for("/r2").len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn queue_limit_fifo_and_remove_history() {
    let srv = TestServer::start().await;
    let h = Harness::new().await;
    let mut ids = vec![];
    for i in 0..5 {
        slow(&srv, &format!("/f{i}"), 2 * MIB, 40 + i).await;
        ids.push(h.engine.create_job(cj(srv.url(&format!("/f{i}")))).await.unwrap());
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    let s = h.snapshot().await;
    let active: Vec<_> = s.jobs.iter().filter(|j| j.state.holds_slot()).map(|j| j.id.clone()).collect();
    assert_eq!(active, vec![ids[0].clone()], "exactly one active download, the first one (R12)");
    // The queue can be reordered: move the last job right behind the running one.
    let mut order = vec![ids[0].clone(), ids[4].clone()];
    order.extend(ids[1..4].iter().cloned());
    h.engine.reorder_queue(order).await.unwrap();
    // Unfinished jobs need an explicit keep/delete decision before removal.
    assert!(matches!(h.engine.remove_history(&ids[4]).await, Err(CommandError::InvalidState { .. })));
    // Fast but not instant: two jobs must not finish within one 10 ms poll, or the
    // observed order would be the enumeration order instead of the completion order.
    for i in 0..5 {
        srv.update(&format!("/f{i}"), |r| r.rate = Some(2 * MIB as u64));
    }
    let mut done = Vec::new();
    while done.len() < 5 {
        let s = h.snapshot().await;
        assert!(s.jobs.iter().filter(|j| j.state.holds_slot()).count() <= 1);
        for (i, id) in ids.iter().enumerate() {
            if !done.contains(&i) && s.jobs.iter().any(|j| &j.id == id && j.state == JobState::Completed) {
                done.push(i);
            }
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(done, vec![0, 4, 1, 2, 3], "runs in (reordered) queue order");
    let p = path_of(&h.job(&ids[0]).await);
    h.engine.remove_history(&ids[0]).await.unwrap();
    assert!(p.exists(), "removing history keeps the file (R23)");
    assert!(h.snapshot().await.jobs.iter().all(|j| j.id != ids[0]));
}

#[tokio::test(flavor = "multi_thread")]
async fn second_instance_is_refused() {
    let h = Harness::new().await;
    let reg = hg_transport_contract::AdapterRegistry::new();
    let r = hg_application::Engine::start(h.cfg.clone(), reg, std::sync::Arc::new(h.net.clone()), h.secrets.clone()).await;
    assert!(matches!(r, Err(hg_application::EngineError::AlreadyRunning(_))));
}
