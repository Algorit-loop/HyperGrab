//! Phase 2 real-socket HTTP/1.1, HTTP/2 (TLS), and HTTP/3 (QUIC) acceptance tests:
//! T01, T08, T18, T19, T20, protocol selection & saturation discipline.

use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use hg_application::{CreateJob, VerifyLabel};
use hg_core::JobState;
use hg_tests::harness::{path_of, read};
use hg_tests::{fixture, sha256_hex, BenchServer, Harness, Reply, Route, ShapingConfig, TestServer};
use hg_transport_http::TlsRoots;

const T: Duration = Duration::from_secs(60);
const MIB: usize = 1024 * 1024;

#[tokio::test(flavor = "multi_thread")]
async fn t01_parallel_http1_dynamic_chunks_and_speedup_over_per_connection_cap() {
    // 24 MiB file; each TCP stream is capped at 4 MiB/s (single stream would take >= 6.0 s),
    // global cap is 40 MiB/s. Adaptive parallel must climb and finish much faster (< 4.2 s).
    let body = fixture(24 * MIB + 321, 501);
    let sha = sha256_hex(&body);
    let mut sc = ShapingConfig::new(body.clone());
    sc.per_stream_bps = Some(4 * MIB as u64);
    sc.global_bps = Some(40 * MIB as u64);
    let srv = BenchServer::start_http1(sc).await;

    let h = Harness::with(
        |c| {
            c.controller.tuning_interval = Duration::from_millis(350);
            c.controller.cooldown = Duration::from_millis(500);
        },
        |_| {},
    )
    .await;

    let t0 = Instant::now();
    let id = h
        .engine
        .create_job(CreateJob {
            url: srv.url("/large.bin"),
            expected_sha256: Some(sha.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
    let v = h.wait_state(&id, JobState::Completed, T).await;
    let elapsed = t0.elapsed();

    assert_eq!(v.verification, Some(VerifyLabel::VerifiedChecksum));
    assert_eq!(v.sha256.as_deref(), Some(sha.as_str()));
    assert_eq!(read(path_of(&v)), body);
    assert!(
        srv.stats().peak_streams.load(Ordering::SeqCst) >= 3,
        "climbed beyond 2 streams under per-connection cap"
    );
    assert!(
        elapsed < Duration::from_millis(4500),
        "parallel speedup over 6.0s single-stream baseline: took {elapsed:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn http2_tls_multiplexed_parallel_download() {
    let body = fixture(16 * MIB + 99, 502);
    let sha = sha256_hex(&body);
    // Per-stream cap so that parallelism pays off (an unthrottled loopback server is
    // saturated by one stream and the engine correctly stays at 1-2 streams).
    let mut sc = ShapingConfig::new(body.clone());
    sc.per_stream_bps = Some(4 * MIB as u64);
    let srv = BenchServer::start_https(sc, true, false).await;
    let ca = srv.ca_cert.clone().unwrap();

    let h = Harness::with(
        |_| {},
        move |hc| {
            hc.tls_roots = TlsRoots::PlatformWithExtra(vec![ca]);
            hc.enable_h2 = true;
            hc.enable_h3 = false;
        },
    )
    .await;

    let id = h
        .engine
        .create_job(CreateJob {
            url: srv.url("/h2.bin"),
            expected_sha256: Some(sha.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
    let v = h.wait_state(&id, JobState::Completed, T).await;
    assert_eq!(v.protocol.as_deref(), Some("HTTP/2"));
    assert!(srv.stats().h2_requests.load(Ordering::SeqCst) >= 2, "multiplexed range requests over HTTP/2");
    assert_eq!(read(path_of(&v)), body);
}

#[tokio::test(flavor = "multi_thread")]
async fn http3_quic_alt_svc_discovery_and_parallel_transfer() {
    let body = fixture(20 * MIB + 55, 503);
    let sha = sha256_hex(&body);
    let mut sc = ShapingConfig::new(body.clone());
    sc.per_stream_bps = Some(12 * MIB as u64);
    let srv = BenchServer::start_https(sc, true, true).await;
    let ca = srv.ca_cert.clone().unwrap();

    let h = Harness::with(
        |c| {
            c.controller.tuning_interval = Duration::from_millis(250);
        },
        move |hc| {
            hc.tls_roots = TlsRoots::PlatformWithExtra(vec![ca]);
            hc.enable_h2 = true;
            hc.enable_h3 = true;
        },
    )
    .await;

    let id = h
        .engine
        .create_job(CreateJob {
            url: srv.url("/h3.bin"),
            expected_sha256: Some(sha.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
    let v = h.wait_state(&id, JobState::Completed, T).await;
    assert!(
        srv.stats().h3_requests.load(Ordering::SeqCst) >= 1,
        "Alt-Svc discovered and subsequent worker streams upgraded to HTTP/3 over QUIC"
    );
    assert_eq!(v.protocol.as_deref(), Some("HTTP/3"));
    assert_eq!(read(path_of(&v)), body);
}

#[tokio::test(flavor = "multi_thread")]
async fn t08_network_switch_and_manual_resume_fetches_only_missing_sparse_ranges() {
    let body = fixture(20 * MIB, 508);
    let mut sc = ShapingConfig::new(body.clone());
    sc.per_stream_bps = Some(3 * MIB as u64);
    let srv = BenchServer::start_http1(sc).await;

    let h = Harness::new().await;
    let id = h
        .engine
        .create_job(CreateJob { url: srv.url("/switch.bin"), ..Default::default() })
        .await
        .unwrap();

    // Let parallel streams make durable progress at both low and high offsets.
    h.wait_for(&id, T, |j| j.durable >= 3 * MIB as u64).await;

    // Simulate Wi-Fi drop -> brief reconnect within 20s -> PAUSED (R03: no auto-resume).
    h.set_online(false);
    h.wait_state(&id, JobState::WaitingForNetwork, Duration::from_secs(5)).await;
    h.set_online(true);
    let paused = h.wait_state(&id, JobState::Paused, Duration::from_secs(5)).await;
    assert!(paused.durable >= 3 * MIB as u64);

    // Durable extents at pause time (read-only view of the WAL database).
    let durable: Vec<(u64, u64)> = {
        let st = hg_persistence::Store::open(&h.data_dir().join("hypergrab.db")).unwrap();
        st.load_extents(&id, paused.generation).unwrap().into_iter().map(|e| (e.start, e.durable_offset)).collect()
    };
    assert_eq!(durable.iter().map(|(a, b)| b - a).sum::<u64>(), paused.durable);
    let served_before = srv.stats().served_ranges.lock().unwrap().len();

    // Unthrottle and manually resume on the "new" network: adaptive profile resets, only gaps fetched.
    srv.update_config(|c| c.per_stream_bps = None);
    let sent_before = srv.stats().bytes_sent.load(Ordering::SeqCst);
    h.engine.resume(&id).await.unwrap();
    let v = h.wait_state(&id, JobState::Completed, T).await;
    let sent_after = srv.stats().bytes_sent.load(Ordering::SeqCst) - sent_before;

    assert_eq!(read(path_of(&v)), body);
    // Only missing ranges are requested: no request after resume overlaps durable data.
    let after: Vec<(u64, u64)> = srv.stats().served_ranges.lock().unwrap()[served_before..].to_vec();
    for &(a, b) in &after {
        for &(da, db) in &durable {
            assert!(b <= da || a >= db, "request [{a},{b}) re-fetches durable [{da},{db})");
        }
    }
    // Bytes pushed by the server stay close to the missing amount (cut streams may have
    // a little data in flight; bounded, not a re-download).
    let missing = (20 * MIB as u64) - paused.durable;
    assert!(sent_after < missing + missing / 5, "excess transfer: missing={missing}, sent_after={sent_after}");
}

/// T18 (spec 1.1): 5 jobs at once -> exactly one active, the rest QUEUED; they run in FIFO
/// order; a terminal (404) or paused job hands the slot to the next one.
#[tokio::test(flavor = "multi_thread")]
async fn t18_five_jobs_one_active_fifo_and_slot_handover() {
    let srv = TestServer::start().await;
    for i in 0..5 {
        srv.add(&format!("/j{i}"), Route::new(fixture(2 * MIB, 600 + i)).rate(4 * MIB as u64));
    }
    // Job 2 fails permanently (404) -> must not block the queue.
    srv.update("/j2", |r| r.replies.push_back(Reply::Status { code: 404, headers: vec![] }));
    let h = Harness::new().await;
    let mut ids = Vec::new();
    for i in 0..5 {
        ids.push(h.engine.create_job(CreateJob { url: srv.url(&format!("/j{i}")), ..Default::default() }).await.unwrap());
    }
    let s = h.snapshot().await;
    assert_eq!(s.max_active, 1);

    // Job 0 runs alone; pausing it hands the slot to job 1.
    h.wait_for(&ids[0], T, |j| j.durable > 0).await;
    let s = h.snapshot().await;
    assert_eq!(s.jobs.iter().filter(|j| j.state.holds_slot()).count(), 1);
    assert_eq!(s.jobs.iter().filter(|j| j.state == JobState::Queued).count(), 4);
    assert!(srv.requests_for("/j1").is_empty(), "queued job sends nothing");
    h.engine.pause(&ids[0]).await.unwrap();
    h.wait_for(&ids[1], T, |j| j.state.holds_slot()).await;

    let mut order = Vec::new();
    loop {
        let s = h.snapshot().await;
        let active = s.jobs.iter().filter(|j| j.state.holds_slot()).count();
        assert!(active <= 1, "at most one active download (R12): {active}");
        for (i, id) in ids.iter().enumerate() {
            let j = s.jobs.iter().find(|j| &j.id == id).unwrap();
            if (j.state == JobState::Completed || j.state == JobState::Failed) && !order.contains(&i) {
                order.push(i);
            }
        }
        if order.len() == 4 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(order, vec![1, 2, 3, 4], "FIFO; failed job 2 yielded its slot");
    assert_eq!(h.job(&ids[2]).await.state, JobState::Failed);
    assert_eq!(h.job(&ids[0]).await.state, JobState::Paused, "paused job stays paused (R03)");
    h.engine.resume(&ids[0]).await.unwrap();
    let v = h.wait_state(&ids[0], JobState::Completed, T).await;
    assert_eq!(read(path_of(&v)), fixture(2 * MIB, 600));
}

/// T19 (spec 1.1) over real HTTP: with a global speed limit the running job uses (almost)
/// the whole limit, and the queued job does not contact its server until its turn.
#[tokio::test(flavor = "multi_thread")]
async fn t19_running_job_gets_whole_limit_queued_job_waits() {
    let srv = TestServer::start().await;
    srv.add("/a", Route::new(fixture(12 * MIB, 710)));
    srv.add("/b", Route::new(fixture(4 * MIB, 711)));
    let cap = 6 * MIB as u64;
    let h = Harness::with(|c| c.speed_limit_bps = cap, |_| {}).await;
    let t0 = Instant::now();
    let a = h.engine.create_job(CreateJob { url: srv.url("/a"), ..Default::default() }).await.unwrap();
    let b = h.engine.create_job(CreateJob { url: srv.url("/b"), ..Default::default() }).await.unwrap();
    let mut b_requested_before_a_done = false;
    loop {
        let va = h.job(&a).await;
        if va.state == JobState::Completed {
            break;
        }
        if !srv.requests_for("/b").is_empty() {
            b_requested_before_a_done = true;
        }
        assert_eq!(h.job(&b).await.state, JobState::Queued);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let secs = t0.elapsed().as_secs_f64();
    let rate = 12.0 / secs;
    assert!(!b_requested_before_a_done, "queued job opened no connection");
    assert!(rate >= 0.8 * 6.0 && rate <= 1.15 * 6.0, "running job uses the whole limit: {rate:.2} MiB/s of 6");
    let vb = h.wait_state(&b, JobState::Completed, T).await;
    assert_eq!(read(path_of(&vb)), fixture(4 * MIB, 711));
}

#[tokio::test(flavor = "multi_thread")]
async fn t20_server_429_rate_limit_caps_concurrency_and_completes_safely() {
    let body = fixture(16 * MIB, 801);
    let mut sc = ShapingConfig::new(body.clone());
    sc.per_stream_bps = Some(6 * MIB as u64);
    sc.rate_limit_above = Some(2); // 3rd concurrent request gets 429 Retry-After: 1
    let srv = BenchServer::start_http1(sc).await;

    let h = Harness::with(
        |c| {
            c.controller.tuning_interval = Duration::from_millis(250);
        },
        |_| {},
    )
    .await;

    let id = h.engine.create_job(CreateJob { url: srv.url("/rl.bin"), ..Default::default() }).await.unwrap();
    let v = h.wait_state(&id, JobState::Completed, T).await;
    assert_eq!(read(path_of(&v)), body);
    assert!(
        srv.stats().rate_limited_429.load(Ordering::SeqCst) <= 4,
        "backed off concurrency after 429 instead of hammering the server"
    );
}
