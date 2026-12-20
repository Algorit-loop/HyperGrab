//! Network-loss policy (R02, R03, spec §6.1): T06, T07, T30.
//! Uses the real 20 s window from the spec.

use std::time::{Duration, Instant};

use hg_application::{CommandError, CreateJob, Event};
use hg_core::{JobState, ReasonCode};
use hg_tests::harness::{path_of, read};
use hg_tests::{fixture, Harness, Reply, Route, TestServer};

const T: Duration = Duration::from_secs(60);
const MIB: usize = 1024 * 1024;

fn cj(url: String) -> CreateJob {
    CreateJob { url, ..Default::default() }
}

#[tokio::test(flavor = "multi_thread")]
async fn t06_network_back_within_20s_pauses_without_auto_resume() {
    let srv = TestServer::start().await;
    let body = fixture(8 * MIB, 1);
    srv.add("/n", Route::new(body.clone()).rate(MIB as u64));
    let h = Harness::new().await;
    assert_eq!(h.cfg.network_wait, Duration::from_secs(20));
    let mut ev = h.engine.subscribe();
    let id = h.engine.create_job(cj(srv.url("/n"))).await.unwrap();
    h.wait_for(&id, T, |j| j.durable > 300_000).await;

    h.set_online(false);
    let t0 = Instant::now();
    let v = h.wait_state(&id, JobState::WaitingForNetwork, Duration::from_secs(5)).await;
    assert!(t0.elapsed() < Duration::from_secs(2), "stops immediately at t=0");
    // Checkpoint persisted right away, not after 20 s.
    assert_eq!(v.durable, v.received, "everything received was flushed at t=0");
    let w = v.network_wait_remaining_ms.unwrap();
    assert!(w > 17_000 && w <= 20_000, "countdown shown: {w}");

    tokio::time::sleep(Duration::from_secs(7).saturating_sub(t0.elapsed())).await;
    h.set_online(true);
    let v = h.wait_state(&id, JobState::Paused, Duration::from_secs(3)).await;
    assert_eq!(v.reason, ReasonCode::NetworkRecovered);
    assert!(v.staging_path.unwrap().exists());
    let n = srv.requests_for("/n").len();
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(srv.requests_for("/n").len(), n, "R03: no automatic resume");
    assert_eq!(h.job(&id).await.state, JobState::Paused);

    let mut saw_net = (false, false);
    while let Ok(e) = ev.try_recv() {
        if let Event::NetworkStateChanged { online } = e.event {
            if online { saw_net.1 = true } else { saw_net.0 = true }
        }
    }
    assert_eq!(saw_net, (true, true));

    srv.update("/n", |r| r.rate = None);
    h.engine.resume(&id).await.unwrap();
    assert_eq!(read(path_of(&h.wait_state(&id, JobState::Completed, T).await)), body);
}

#[tokio::test(flavor = "multi_thread")]
async fn t07_network_lost_over_20s_interrupts_at_deadline() {
    let srv = TestServer::start().await;
    let body = fixture(8 * MIB, 2);
    srv.add("/n", Route::new(body.clone()).rate(MIB as u64));
    let h = Harness::new().await;
    let id = h.engine.create_job(cj(srv.url("/n"))).await.unwrap();
    h.wait_for(&id, T, |j| j.durable > 300_000).await;
    h.set_online(false);
    let t0 = Instant::now();
    h.wait_state(&id, JobState::WaitingForNetwork, Duration::from_secs(5)).await;
    let v = h.wait_state(&id, JobState::Interrupted, Duration::from_secs(25)).await;
    let el = t0.elapsed();
    assert!(el >= Duration::from_millis(19_900) && el <= Duration::from_millis(21_000), "deadline at 20 s, got {el:?}");
    assert_eq!(v.reason, ReasonCode::NetworkTimeout);
    let part = v.staging_path.clone().unwrap();
    assert!(part.exists(), "partial kept indefinitely (R15)");
    h.set_online(true);
    let n = srv.requests_for("/n").len();
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(h.job(&id).await.state, JobState::Interrupted, "no auto resume when network returns");
    assert_eq!(srv.requests_for("/n").len(), n);
    srv.update("/n", |r| r.rate = None);
    h.engine.resume(&id).await.unwrap();
    assert_eq!(read(path_of(&h.wait_state(&id, JobState::Completed, T).await)), body);
}

#[tokio::test(flavor = "multi_thread")]
async fn t30_network_loss_with_running_and_queued_jobs() {
    let srv = TestServer::start().await;
    let h = Harness::new().await;
    // A: downloading. B, C: queued behind it (one active download, R12).
    let a_body = fixture(6 * MIB, 3);
    srv.add("/a", Route::new(a_body.clone()).rate(MIB as u64));
    srv.add("/b", Route::new(fixture(200_000, 4)));
    srv.add("/c", Route::new(fixture(200_000, 5)));
    let a = h.engine.create_job(cj(srv.url("/a"))).await.unwrap();
    let b = h.engine.create_job(cj(srv.url("/b"))).await.unwrap();
    let c = h.engine.create_job(cj(srv.url("/c"))).await.unwrap();
    h.wait_for(&a, T, |j| j.durable > 100_000).await;

    h.set_online(false);
    h.wait_state(&a, JobState::WaitingForNetwork, Duration::from_secs(5)).await;
    for q in [&b, &c] {
        let v = h.job(q).await;
        assert_eq!(v.state, JobState::Queued, "queued jobs keep their state");
        assert!(v.dispatch_hold, "but auto-dispatch is locked");
    }
    // Resume while offline is refused with a clear error.
    assert!(matches!(h.engine.resume(&a).await, Err(CommandError::NetworkOffline)));

    tokio::time::sleep(Duration::from_secs(2)).await;
    h.set_online(true);
    h.wait_state(&a, JobState::Paused, Duration::from_secs(3)).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(h.job(&b).await.state, JobState::Queued);
    assert!(srv.requests_for("/b").is_empty() && srv.requests_for("/c").is_empty(), "nothing dispatched after network returns");

    srv.update("/a", |r| r.rate = None);
    h.engine.resume_all().await.unwrap();
    assert_eq!(read(path_of(&h.wait_state(&a, JobState::Completed, T).await)), a_body);
    h.wait_state(&b, JobState::Completed, T).await;
    h.wait_state(&c, JobState::Completed, T).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn t30_network_loss_while_retrying() {
    let srv = TestServer::start().await;
    let h = Harness::new().await;
    srv.add("/r", Route::new(fixture(200_000, 6)));
    srv.update("/r", |r| r.replies.push_back(Reply::Status { code: 503, headers: vec![("Retry-After".into(), "10".into())] }));
    let r = h.engine.create_job(cj(srv.url("/r"))).await.unwrap();
    h.wait_state(&r, JobState::Retrying, T).await;
    h.set_online(false);
    h.wait_state(&r, JobState::WaitingForNetwork, Duration::from_secs(5)).await;
    h.set_online(true);
    h.wait_state(&r, JobState::Paused, Duration::from_secs(3)).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(srv.requests_for("/r").len(), 1, "no automatic retry after the network returns (R03)");
    h.engine.resume(&r).await.unwrap();
    h.wait_state(&r, JobState::Completed, T).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn pause_and_cancel_allowed_during_network_wait() {
    let srv = TestServer::start().await;
    srv.add("/p", Route::new(fixture(4 * MIB, 6)).rate(MIB as u64));
    srv.add("/q", Route::new(fixture(4 * MIB, 7)).rate(MIB as u64));
    let h = Harness::new().await;
    let p = h.engine.create_job(cj(srv.url("/p"))).await.unwrap();
    let q = h.engine.create_job(cj(srv.url("/q"))).await.unwrap();
    h.wait_for(&p, T, |j| j.durable > 100_000).await;
    h.set_online(false);
    h.wait_state(&p, JobState::WaitingForNetwork, Duration::from_secs(5)).await;
    // Cancel the waiting download and pause the queued one: both allowed within the 20 s window.
    let part = h.job(&p).await.staging_path.unwrap();
    h.engine.cancel(&p, hg_application::CancelMode::Delete).await.unwrap();
    h.engine.pause(&q).await.unwrap();
    assert_eq!(h.job(&p).await.state, JobState::CancelledDelete);
    assert!(!part.exists());
    assert_eq!(h.job(&q).await.state, JobState::Paused);
}
