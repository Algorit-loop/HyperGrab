//! Resume safety: T05, T09, T12, T15, T21 + mid-stream disconnect recovery.

use std::time::Duration;

use hg_application::{CommandError, CreateJob};
use hg_core::{JobState, ReasonCode};
use hg_tests::harness::{path_of, read};
use hg_tests::{fixture, Fault, Harness, Reply, Route, TestServer};

const T: Duration = Duration::from_secs(60);
const MIB: usize = 1024 * 1024;

async fn start_slow(h: &Harness, srv: &TestServer, path: &str, len: usize, seed: u64) -> (String, bytes::Bytes) {
    let body = fixture(len, seed);
    srv.add(path, Route::new(body.clone()).rate(2 * MIB as u64));
    let id = h.engine.create_job(CreateJob { url: srv.url(path), ..Default::default() }).await.unwrap();
    (id, body)
}

#[tokio::test(flavor = "multi_thread")]
async fn disconnect_midstream_resumes_from_safe_offset() {
    let srv = TestServer::start().await;
    let body = fixture(3 * MIB, 11);
    srv.add("/f", Route::new(body.clone()));
    srv.update("/f", |r| r.faults.push_back(Fault::DropAfter(1_000_000)));
    let h = Harness::new().await;
    let id = h.engine.create_job(CreateJob { url: srv.url("/f"), ..Default::default() }).await.unwrap();
    let v = h.wait_state(&id, JobState::Completed, T).await;
    assert_eq!(read(path_of(&v)), body);
    let reqs = srv.requests_for("/f");
    assert_eq!(reqs.len(), 2);
    let r2 = reqs[1].header("Range").unwrap();
    // `bytes=N-` (open-ended) or `bytes=N-M` (bounded range) — the start is what matters.
    let off: u64 = r2.trim_start_matches("bytes=").split('-').next().unwrap().parse().unwrap();
    assert!(off > 0 && off <= 1_000_000, "resumed from a durable offset, got {r2}");
    assert_eq!(reqs[1].header("If-Range"), Some("\"v1\""), "bound to the validator");
}

#[tokio::test(flavor = "multi_thread")]
async fn stall_is_detected_and_retried() {
    let srv = TestServer::start().await;
    let body = fixture(MIB, 12);
    srv.add("/s", Route::new(body.clone()));
    srv.update("/s", |r| r.faults.push_back(Fault::StallAfter(100_000)));
    let h = Harness::with(|c| c.stall_timeout = Duration::from_millis(800), |_| {}).await;
    let id = h.engine.create_job(CreateJob { url: srv.url("/s"), ..Default::default() }).await.unwrap();
    let v = h.wait_state(&id, JobState::Completed, T).await;
    assert_eq!(read(path_of(&v)), body);
    assert!(v.retry_count >= 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn t12_kill_mid_download_then_manual_resume() {
    let srv = TestServer::start().await;
    // One stream, so the durable data is one contiguous prefix and the resume request is
    // open-ended from exactly that offset (multi-stream resume is covered in parallel_http).
    let mut h = Harness::with(|c| c.per_job_max_requests = 1, |_| {}).await;
    let (id, body) = start_slow(&h, &srv, "/k", 6 * MIB, 13).await;
    h.wait_for(&id, T, |j| j.durable > MIB as u64).await;
    h.crash_restart().await;
    let v = h.job(&id).await;
    assert_eq!(v.state, JobState::Interrupted);
    assert_eq!(v.reason, ReasonCode::CrashRecovered);
    let durable_after_crash = v.durable;
    assert!(durable_after_crash > 0);
    // R06: nothing restarts on its own.
    let n = srv.requests_for("/k").len();
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert_eq!(srv.requests_for("/k").len(), n);
    assert_eq!(h.job(&id).await.state, JobState::Interrupted);

    h.engine.resume(&id).await.unwrap();
    let v = h.wait_state(&id, JobState::Completed, T).await;
    assert_eq!(read(path_of(&v)), body, "hash matches after crash + resume");
    let last = srv.requests_for("/k").last().unwrap().clone();
    let off: u64 = last.header("Range").unwrap().trim_start_matches("bytes=").trim_end_matches('-').parse().unwrap();
    assert_eq!(off, durable_after_crash, "resumed exactly from the durable checkpoint");
}

#[tokio::test(flavor = "multi_thread")]
async fn t09_resume_not_supported_asks_before_restart() {
    let srv = TestServer::start().await;
    let h = Harness::new().await;
    let (id, body) = start_slow(&h, &srv, "/r", 4 * MIB, 14).await;
    h.wait_for(&id, T, |j| j.durable > 500_000).await;
    h.engine.pause(&id).await.unwrap();
    let paused = h.job(&id).await;
    assert_eq!(paused.state, JobState::Paused);
    srv.update("/r", |r| r.ranges = false); // server now ignores Range (200)
    h.engine.resume(&id).await.unwrap();
    let v = h.wait_state(&id, JobState::ActionRequired, T).await;
    assert_eq!(v.reason, ReasonCode::ResumeNotSupported);
    // Data is kept, nothing was appended.
    let part = v.staging_path.clone().unwrap();
    assert_eq!(std::fs::metadata(&part).unwrap().len(), paused.durable);
    assert_eq!(v.durable, paused.durable);
    // Restart needs explicit confirmation.
    assert!(matches!(h.engine.restart(&id, false).await, Err(CommandError::ConfirmationRequired(_))));
    assert!(part.exists(), "refusing restart deletes nothing");
    srv.update("/r", |r| r.rate = None);
    h.engine.restart(&id, true).await.unwrap();
    let v = h.wait_state(&id, JobState::Completed, T).await;
    assert_eq!(v.generation, 2);
    assert_eq!(read(path_of(&v)), body);
}

#[tokio::test(flavor = "multi_thread")]
async fn t09_no_strong_validator_means_no_blind_resume() {
    let srv = TestServer::start().await;
    let h = Harness::new().await;
    let body = fixture(4 * MIB, 15);
    srv.add("/w", Route::new(body.clone()).rate(2 * MIB as u64).etag(Some("W/\"weak\"")));
    let id = h.engine.create_job(CreateJob { url: srv.url("/w"), ..Default::default() }).await.unwrap();
    h.wait_for(&id, T, |j| j.durable > 300_000).await;
    h.engine.pause(&id).await.unwrap();
    h.engine.resume(&id).await.unwrap();
    let v = h.wait_state(&id, JobState::ActionRequired, T).await;
    assert_eq!(v.reason, ReasonCode::ResumeNotSupported);
}

#[tokio::test(flavor = "multi_thread")]
async fn t05_etag_changed_on_resume_stops_merging() {
    let srv = TestServer::start().await;
    let h = Harness::new().await;
    let (id, _) = start_slow(&h, &srv, "/e", 4 * MIB, 16).await;
    h.wait_for(&id, T, |j| j.durable > 300_000).await;
    h.engine.pause(&id).await.unwrap();
    let durable = h.job(&id).await.durable;
    srv.update("/e", |r| {
        r.body = fixture(4 * MIB, 99);
        r.etag = Some("\"v2\"".into());
    });
    h.engine.resume(&id).await.unwrap();
    let v = h.wait_state(&id, JobState::ActionRequired, T).await;
    assert_eq!(v.reason, ReasonCode::ResourceChanged);
    assert_eq!(v.durable, durable);
    assert_eq!(std::fs::metadata(v.staging_path.unwrap()).unwrap().len(), durable);
}

#[tokio::test(flavor = "multi_thread")]
async fn t21_expired_url_then_update_url() {
    let srv = TestServer::start().await;
    let h = Harness::new().await;
    let (id, body) = start_slow(&h, &srv, "/u", 4 * MIB, 17).await;
    h.wait_for(&id, T, |j| j.durable > 300_000).await;
    h.engine.pause(&id).await.unwrap();
    // The signed URL expired.
    srv.update("/u", |r| r.replies.push_back(Reply::Status { code: 403, headers: vec![] }));
    h.engine.resume(&id).await.unwrap();
    assert_eq!(h.wait_state(&id, JobState::ActionRequired, T).await.reason, ReasonCode::AuthRequired);

    // A "refreshed" URL that serves different content is refused.
    srv.add("/other", Route::new(fixture(4 * MIB, 1234)).etag(Some("\"other\"")));
    h.engine.update_url(&id, &srv.url("/other?sig=NEW")).await.unwrap();
    h.engine.resume(&id).await.unwrap();
    let v = h.wait_for(&id, T, |j| j.state == JobState::ActionRequired && j.reason == ReasonCode::ResourceChanged).await;
    assert!(!v.display_url.contains("NEW"), "signed query is redacted in display URL");

    // A mirror with the same representation resumes safely.
    srv.add("/mirror", Route::new(body.clone()));
    h.engine.update_url(&id, &srv.url("/mirror")).await.unwrap();
    h.engine.resume(&id).await.unwrap();
    let v = h.wait_state(&id, JobState::Completed, T).await;
    assert_eq!(read(path_of(&v)), body);
}

#[tokio::test(flavor = "multi_thread")]
async fn t15_partial_modified_stops_and_allows_restart() {
    let srv = TestServer::start().await;
    let h = Harness::new().await;
    let (id, body) = start_slow(&h, &srv, "/m", 4 * MIB, 18).await;
    h.wait_for(&id, T, |j| j.durable > 600_000).await;
    h.engine.pause(&id).await.unwrap();
    let v = h.job(&id).await;
    let part = v.staging_path.clone().unwrap();
    // ADR 0008 (Chrome-like): no read-back of the content. What is detected cheaply: the
    // `.part` replaced by another file (here: same name and size, new file) or truncated.
    let len = std::fs::metadata(&part).unwrap().len();
    std::fs::remove_file(&part).unwrap();
    std::fs::write(&part, vec![b'X'; len as usize]).unwrap();
    h.engine.resume(&id).await.unwrap();
    let v = h.wait_state(&id, JobState::ActionRequired, T).await;
    assert_eq!(v.reason, ReasonCode::PartialModified);
    // Chrome-like recovery (ADR 0006): user restarts cleanly from scratch.
    srv.update("/m", |r| r.rate = None);
    h.engine.restart(&id, true).await.unwrap();
    let v = h.wait_state(&id, JobState::Completed, T).await;
    assert_eq!(read(path_of(&v)), body);
}

#[tokio::test(flavor = "multi_thread")]
async fn t15_partial_moved_stops_and_allows_restart() {
    let srv = TestServer::start().await;
    let h = Harness::new().await;
    let (id, body) = start_slow(&h, &srv, "/mv", 4 * MIB, 19).await;
    h.wait_for(&id, T, |j| j.durable > 600_000).await;
    h.engine.pause(&id).await.unwrap();
    let part = h.job(&id).await.staging_path.unwrap();
    let other = h.download_dir().join("moved");
    std::fs::create_dir_all(&other).unwrap();
    let moved = other.join("renamed-by-user.bin");
    std::fs::rename(&part, &moved).unwrap();
    h.engine.resume(&id).await.unwrap();
    assert_eq!(h.wait_state(&id, JobState::ActionRequired, T).await.reason, ReasonCode::PartialMissing);
    // Chrome-like recovery (ADR 0006): restart downloads fresh without touching the moved file.
    srv.update("/mv", |r| r.rate = None);
    h.engine.restart(&id, true).await.unwrap();
    let v = h.wait_state(&id, JobState::Completed, T).await;
    assert_eq!(read(path_of(&v)), body);
    assert!(moved.exists(), "user-moved file is not deleted");
}

#[tokio::test(flavor = "multi_thread")]
async fn t15_partial_deleted() {
    let srv = TestServer::start().await;
    let h = Harness::new().await;
    let (id, _) = start_slow(&h, &srv, "/d", 4 * MIB, 20).await;
    h.wait_for(&id, T, |j| j.durable > 300_000).await;
    h.engine.pause(&id).await.unwrap();
    std::fs::remove_file(h.job(&id).await.staging_path.unwrap()).unwrap();
    h.engine.resume(&id).await.unwrap();
    assert_eq!(h.wait_state(&id, JobState::ActionRequired, T).await.reason, ReasonCode::PartialMissing);
}

#[tokio::test(flavor = "multi_thread")]
async fn partial_is_locked_against_rename_while_downloading() {
    let srv = TestServer::start().await;
    let h = Harness::new().await;
    let (id, _) = start_slow(&h, &srv, "/lock", 4 * MIB, 21).await;
    let v = h.wait_for(&id, T, |j| j.durable > 100_000).await;
    let part = v.staging_path.unwrap();
    assert!(std::fs::rename(&part, part.with_extension("x")).is_err());
    assert!(std::fs::remove_file(&part).is_err());
    h.engine.cancel(&id, hg_application::CancelMode::Keep).await.unwrap();
}

fn mklink_junction(link: &std::path::Path, target: &std::path::Path) {
    let st = std::process::Command::new("cmd")
        .args(["/C", "mklink", "/J"])
        .arg(link)
        .arg(target)
        .output()
        .expect("mklink");
    assert!(st.status.success(), "mklink /J failed: {}", String::from_utf8_lossy(&st.stderr));
}

#[tokio::test(flavor = "multi_thread")]
async fn t27_junction_in_place_of_partial_is_refused() {
    let srv = TestServer::start().await;
    let h = Harness::new().await;
    let (id, _) = start_slow(&h, &srv, "/j", 4 * MIB, 22).await;
    h.wait_for(&id, T, |j| j.durable > 300_000).await;
    h.engine.pause(&id).await.unwrap();
    let part = h.job(&id).await.staging_path.unwrap();
    let outside = h.download_dir().parent().unwrap().join("outside");
    std::fs::create_dir_all(&outside).unwrap();
    std::fs::remove_file(&part).unwrap();
    mklink_junction(&part, &outside);
    h.engine.resume(&id).await.unwrap();
    let v = h.wait_state(&id, JobState::ActionRequired, T).await;
    assert_eq!(v.reason, ReasonCode::PartialModified);
    // Cancel+Delete must not follow or remove the junction target.
    h.engine.cancel(&id, hg_application::CancelMode::Delete).await.ok();
    assert!(outside.exists());
    assert_eq!(std::fs::read_dir(&outside).unwrap().count(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn t27_existing_junction_name_is_not_written_through() {
    let srv = TestServer::start().await;
    let h = Harness::new().await;
    let outside = h.download_dir().parent().unwrap().join("outside2");
    std::fs::create_dir_all(&outside).unwrap();
    mklink_junction(&h.download_dir().join("payload.bin"), &outside);
    srv.add("/payload.bin", Route::new(fixture(100_000, 23)));
    let id = h.engine.create_job(CreateJob { url: srv.url("/payload.bin"), ..Default::default() }).await.unwrap();
    let v = h.wait_state(&id, JobState::Completed, T).await;
    assert_eq!(v.file_name, "payload (1).bin");
    assert_eq!(std::fs::read_dir(&outside).unwrap().count(), 0, "nothing written through the junction");
}
