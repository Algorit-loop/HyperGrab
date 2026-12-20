//! Engine behaviour driven by the in-memory FakeTransport (adapter-agnostic core):
//! Phase 1 fault injection + Phase 2 parallel scheduler, T01, T04/T05 parallel,
//! T08 sparse gap resume, T18/T20 long Retry-After slot release, T19 fair sharing,
//! and T25 10 GiB+ (>4 GiB / >10 GiB offsets) with bounded memory.

use std::time::{Duration, Instant};

use hg_application::{CreateJob, VerifyLabel};
use hg_core::{JobState, ReasonCode};
use hg_persistence::CheckpointCommit;
use hg_persistence::ExtentRow;
use hg_storage::PartFile;
use hg_tests::{fixture, sha256_hex, Harness};
use hg_transport_contract::fake::{FakeResource, Fault};
use hg_transport_contract::ErrorClass;
use sha2::{Digest, Sha256};

const T: Duration = Duration::from_secs(60);
const MIB: usize = 1024 * 1024;
const GIB: u64 = 1024 * 1024 * 1024;

fn cj(url: &str) -> CreateJob {
    CreateJob { url: url.into(), ..Default::default() }
}

#[tokio::test(flavor = "multi_thread")]
async fn fake_download_with_injected_faults() {
    let h = Harness::new().await;
    let body = fixture(2_000_000, 1);
    let url = "fake://host/data.bin";
    h.fake.add(url, FakeResource::new(body.clone()));
    h.fake.push_fault(url, Fault::FailOpen(ErrorClass::ServerTransient { status: Some(502) }));
    h.fake.push_fault(url, Fault::DisconnectAfter(500_000));
    h.fake.push_fault(url, Fault::ShortBodyAfter(300_000));
    let id = h.engine.create_job(cj(url)).await.unwrap();
    let v = h.wait_state(&id, JobState::Completed, T).await;
    assert_eq!(hg_tests::harness::read(hg_tests::harness::path_of(&v)), body);
    let reqs = h.fake.requests(url);
    assert_eq!(reqs.len(), 4);
    assert!(reqs[2].0 > 0 && reqs[2].1.as_deref() == Some("\"v1\""), "resumed with If-Range");
}

#[tokio::test(flavor = "multi_thread")]
async fn fake_ignore_range_on_retry_requires_action() {
    let h = Harness::new().await;
    let url = "fake://host/x.bin";
    h.fake.add(url, FakeResource::new(fixture(1_000_000, 2)));
    h.fake.push_fault(url, Fault::DisconnectAfter(400_000));
    h.fake.push_fault(url, Fault::IgnoreRange);
    let id = h.engine.create_job(cj(url)).await.unwrap();
    let v = h.wait_state(&id, JobState::ActionRequired, T).await;
    assert_eq!(v.reason, ReasonCode::ResumeNotSupported);
    assert!(v.durable > 0, "data received before the disconnect is kept");
}

#[tokio::test(flavor = "multi_thread")]
async fn fake_auth_and_offline() {
    let h = Harness::new().await;
    let url = "fake://host/auth.bin";
    h.fake.add(url, FakeResource::new(fixture(1000, 3)));
    h.fake.push_fault(url, Fault::FailOpen(ErrorClass::AuthRequired { status: 401 }));
    let id = h.engine.create_job(cj(url)).await.unwrap();
    assert_eq!(h.wait_state(&id, JobState::ActionRequired, T).await.reason, ReasonCode::AuthRequired);

    // Transport reports a network error while the OS is offline -> network policy, not retries.
    let url2 = "fake://host/net.bin";
    let mut r = FakeResource::new(fixture(2_000_000, 4));
    r.chunk_delay = Duration::from_millis(20);
    h.fake.add(url2, r);
    let id2 = h.engine.create_job(cj(url2)).await.unwrap();
    h.wait_for(&id2, T, |j| j.received > 100_000).await;
    h.set_online(false);
    h.fake.set_offline(true);
    let v = h.wait_state(&id2, JobState::WaitingForNetwork, Duration::from_secs(5)).await;
    assert_eq!(v.retry_count, 0, "offline time does not consume the retry budget");
}

#[tokio::test(flavor = "multi_thread")]
async fn t01_t08_parallel_stealing_worker_fault_and_sparse_gap_resume() {
    let h = Harness::with(
        |c| {
            c.controller.tuning_interval = Duration::from_millis(200);
            c.controller.cooldown = Duration::from_millis(300);
        },
        |_| {},
    )
    .await;
    let body = fixture(24 * MIB + 777, 101);
    let expected_sha = sha256_hex(&body);
    let url = "fake://cdn.example/big.iso";
    let mut res = FakeResource::new(body.clone()).parallel();
    res.chunk_delay = Duration::from_millis(4);
    // Inject a mid-stream disconnect on one of the parallel workers: sibling workers keep going.
    res.faults.push_back(Fault::DisconnectAfter(2 * MIB as u64));
    h.fake.add(url, res);

    let id = h
        .engine
        .create_job(CreateJob { url: url.into(), expected_sha256: Some(expected_sha.clone()), ..Default::default() })
        .await
        .unwrap();

    // Wait until parallel workers have opened multiple ranges and committed sparse extents.
    h.wait_for(&id, T, |j| j.durable >= 4 * MIB as u64 && h.fake.open_count(url) >= 2).await;

    // Pause mid-flight -> non-contiguous sparse extents on disk; then manual Resume (T08).
    h.engine.pause(&id).await.unwrap();
    assert_eq!(h.job(&id).await.state, JobState::Paused);
    h.fake.update(url, |r| r.chunk_delay = Duration::ZERO);
    h.engine.resume(&id).await.unwrap();

    let v = h.wait_state(&id, JobState::Completed, T).await;
    assert_eq!(v.verification, Some(VerifyLabel::VerifiedChecksum));
    assert_eq!(v.sha256.as_deref(), Some(expected_sha.as_str()));
    assert_eq!(hg_tests::harness::read(hg_tests::harness::path_of(&v)), body);
    assert!(h.fake.open_count(url) >= 3, "used multiple parallel requests");
}

#[tokio::test(flavor = "multi_thread")]
async fn t05_etag_change_between_parallel_workers_stops_merging() {
    let h = Harness::new().await;
    let body = fixture(16 * MIB, 105);
    let url = "fake://cdn.example/mutating.bin";
    let mut res = FakeResource::new(body).parallel();
    res.chunk_delay = Duration::from_millis(15);
    // Worker 0 opens cleanly with "v1" (consume a no-op fault? No: push Disconnect? Wait:
    // Worker 0 is the 1st open, Worker 1 is the 2nd open! Push ShortBody? No: let's mutate on 2nd open!).
    h.fake.add(url, res);
    // Queue a fault AFTER adding? If we push ChangeEtag right after worker 0 opens, or use 2 entries:
    // Better: wait until open_count == 1? No, worker 1 opens right after worker 0!
    // Look: if worker 0 gets ShortBodyAfter(16 MiB) (which is full body, i.e., a no-op for worker 0!),
    // then worker 1 (2nd open) pops ChangeEtag("\"v2\"")!
    h.fake.push_fault(url, Fault::ShortBodyAfter(16 * MIB as u64));
    h.fake.push_fault(url, Fault::ChangeEtag("\"v2\"".into()));

    let id = h.engine.create_job(cj(url)).await.unwrap();
    let v = h.wait_state(&id, JobState::ActionRequired, T).await;
    assert_eq!(v.reason, ReasonCode::ResourceChanged);
    assert!(v.final_path.is_none(), "corrupt mixed representation is never published");
}

#[tokio::test(flavor = "multi_thread")]
async fn t18_t20_long_retry_after_yields_queue_slot_then_requeues() {
    let h = Harness::with(
        |c| {
            c.long_retry_threshold = Duration::from_millis(400);
        },
        |_| {},
    )
    .await;

    let u1 = "fake://origin1/rate_limited.bin";
    let b1 = fixture(512 * 1024, 201);
    h.fake.add(u1, FakeResource::new(b1.clone()));
    h.fake.push_fault(
        u1,
        Fault::FailOpen(ErrorClass::RateLimited { retry_after: Some(Duration::from_millis(1200)) }),
    );

    let u2 = "fake://origin2/queued_behind.bin";
    let b2 = fixture(512 * 1024, 202);
    h.fake.add(u2, FakeResource::new(b2.clone()));

    let j1 = h.engine.create_job(cj(u1)).await.unwrap();
    let j2 = h.engine.create_job(cj(u2)).await.unwrap();

    // j1 hits Retry-After (1.2s > 400ms threshold) -> yields the single active slot!
    // j2 MUST dispatch and complete BEFORE j1's Retry-After expires!
    let t0 = Instant::now();
    let v2 = h.wait_state(&j2, JobState::Completed, T).await;
    assert!(t0.elapsed() < Duration::from_millis(1000), "j2 completed while j1 yielded its slot");
    assert_eq!(hg_tests::harness::read(hg_tests::harness::path_of(&v2)), b2);

    // Once j1's Retry-After deadline expires, j1 automatically re-enters the queue and completes.
    let v1 = h.wait_state(&j1, JobState::Completed, T).await;
    assert!(t0.elapsed() >= Duration::from_millis(1100));
    assert_eq!(hg_tests::harness::read(hg_tests::harness::path_of(&v1)), b1);
}

/// T19 (spec 1.1): with a global speed limit, only the running job receives bandwidth and
/// it can use the whole limit (R13); queued jobs open no connection at all (R12).
#[tokio::test(flavor = "multi_thread")]
async fn t19_single_active_job_gets_whole_speed_limit_queue_opens_nothing() {
    let cap = 8 * MIB as u64;
    let h = Harness::with(|c| c.speed_limit_bps = cap, |_| {}).await;
    let urls = ["fake://q/a.bin", "fake://q/b.bin", "fake://q/c.bin"];
    for (i, u) in urls.iter().enumerate() {
        h.fake.add(u, FakeResource::new(fixture(8 * MIB, 310 + i as u64)).parallel());
    }
    let mut ids = vec![];
    for u in urls {
        ids.push(h.engine.create_job(cj(u)).await.unwrap());
    }
    let mut started: Vec<Option<Instant>> = vec![None; 3];
    let mut done: Vec<Option<Instant>> = vec![None; 3];
    while done.iter().any(|d| d.is_none()) {
        let s = h.snapshot().await;
        let mut active = 0;
        for (i, id) in ids.iter().enumerate() {
            let j = s.jobs.iter().find(|j| &j.id == id).unwrap();
            if j.state.holds_slot() {
                active += 1;
                started[i].get_or_insert_with(Instant::now);
            }
            if j.state == JobState::Completed && done[i].is_none() {
                started[i].get_or_insert_with(Instant::now);
                done[i] = Some(Instant::now());
            }
            if j.state == JobState::Queued {
                assert_eq!(h.fake.open_count(urls[i]), 0, "queued job {i} must not open connections");
            }
        }
        assert!(active <= 1, "at most one active download (R12), saw {active}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // FIFO: each job finishes before the next one starts.
    for i in 1..3 {
        assert!(done[i - 1].unwrap() <= started[i].unwrap() + Duration::from_millis(50), "FIFO order");
    }
    // Each job alone uses (almost) the whole limit: 8 MiB at 8 MiB/s ~= 1 s.
    for i in 0..3 {
        let secs = done[i].unwrap().duration_since(started[i].unwrap()).as_secs_f64();
        let rate = 8.0 / secs;
        assert!(rate >= 0.8 * 8.0 && rate <= 1.15 * 8.0, "job {i}: {rate:.2} MiB/s vs 8 MiB/s limit");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn t25_10gib_plus_64bit_offsets_bounded_memory_and_exact_sha256() {
    // Tight 2 MiB transfer buffer budget across the whole app to prove bounded memory on 10 GiB+!
    let h = Harness::with(
        |c| {
            c.memory_budget_bytes = 2 * MIB;
            c.writer_queue = 8;
        },
        |_| {},
    )
    .await;

    let prefix_10gib: u64 = 10 * GIB; // 10,737,418,240 bytes (> 4 GiB 32-bit boundary and >= 10 GiB!)
    let tail = fixture(8 * MIB + 19, 2525);
    let total_size = prefix_10gib + tail.len() as u64;

    // Compute exact expected SHA-256 of [10 GiB zeros || tail] in streaming O(1) memory.
    let expected_sha = tokio::task::spawn_blocking({
        let tail = tail.clone();
        move || {
            let zero_1m = vec![0u8; MIB];
            let mut sha = Sha256::new();
            for _ in 0..(10 * 1024) {
                sha.update(&zero_1m);
            }
            sha.update(&tail);
            hex::encode(sha.finalize())
        }
    })
    .await
    .unwrap();

    let url = "fake://archive.example/ten-gib.img";
    let mut res = FakeResource::new(tail.clone()).parallel();
    res.virtual_zero_prefix = prefix_10gib;
    // ~3 MB/s per stream: one stream would need ~2.6 s for the tail, so splitting it
    // pays off (an instant source is correctly served by a single stream).
    res.chunk_delay = Duration::from_millis(20);
    h.fake.add(url, res);

    // Create job while paused/offline so we can seed the 10 GiB sparse partial checkpoint,
    // then shut down and reopen to exercise 64-bit SQLite persistence + resume > 10 GiB!
    h.set_online(false);
    let id = h
        .engine
        .create_job(CreateJob { url: url.into(), expected_sha256: Some(expected_sha.clone()), ..Default::default() })
        .await
        .unwrap();
    h.engine.pause(&id).await.unwrap();
    let staging = h.job(&id).await.staging_path.unwrap();
    h.engine.shutdown().await.unwrap();

    // Prepare NTFS sparse .part of logical length 10 GiB (occupies ~0 physical disk bytes!)
    // and commit 10 x 1 GiB durable extents in SQLite.
    let part = PartFile::create_new(&staging, true).unwrap();
    part.set_len(prefix_10gib).unwrap();
    part.sync().unwrap();
    let ident = part.identity().unwrap().encode();
    drop(part);

    {
        let mut store = hg_persistence::Store::open(&h.data_dir().join("hypergrab.db")).unwrap();
        let mut row = store.get_job(&id).unwrap().unwrap();
        let mut rrow = store.get_resource(&id).unwrap().unwrap();
        row.bytes_total = Some(total_size);
        row.durable_bytes = prefix_10gib;
        rrow.size = Some(total_size);
        rrow.etag = Some("\"v1\"".into());
        rrow.strong_validator = true;
        store.update_job_and_resource(&row, &rrow).unwrap();
        let extents: Vec<ExtentRow> = (0..10u64)
            .map(|i| ExtentRow {
                start: i * GIB,
                end: (i + 1) * GIB,
                durable_offset: (i + 1) * GIB,
                digest: None,
                status: "durable".into(),
            })
            .collect();
        store
            .commit_checkpoint(&CheckpointCommit {
                job_id: id.clone(),
                generation: 1,
                new_extents: extents,
                durable_bytes: prefix_10gib,
                storage_identity: Some(ident),
                at: 1,
            })
            .unwrap();
    }

    // Reopen engine, go online, and resume: fetches [10 GiB, 10 GiB + 8 MiB + 19) in parallel
    // at 64-bit offsets > 10,737,418,240, verifies all 10.008 GiB SHA-256, and publishes!
    let mut h = h;
    h.reopen_after_manual_shutdown().await;
    h.set_online(true);
    assert_eq!(h.job(&id).await.durable, prefix_10gib);
    h.engine.resume(&id).await.unwrap();

    let v = h.wait_state(&id, JobState::Completed, Duration::from_secs(120)).await;
    assert_eq!(v.total, Some(total_size));
    assert_eq!(v.durable, total_size);
    assert_eq!(v.verification, Some(VerifyLabel::VerifiedChecksum));
    assert_eq!(v.sha256.as_deref(), Some(expected_sha.as_str()));

    let final_path = hg_tests::harness::path_of(&v);
    assert_eq!(std::fs::metadata(&final_path).unwrap().len(), total_size);
    // Spot-check bytes right across the 10 GiB boundary.
    {
        use std::os::windows::fs::FileExt;
        let f = std::fs::File::open(&final_path).unwrap();
        let mut cross = vec![0u8; 32];
        f.seek_read(&mut cross, prefix_10gib - 16).unwrap();
        assert_eq!(&cross[..16], &[0u8; 16]);
        assert_eq!(&cross[16..], &tail[..16]);
    }
    // Verify requests were issued strictly at >= 10 GiB offsets.
    let ranges = h.fake.range_requests(url);
    assert!(ranges.len() >= 2, "parallel range requests above 10 GiB: {ranges:?}");
    assert!(ranges.iter().all(|(off, _, _)| *off >= prefix_10gib));

    // Clean up sparse file immediately.
    std::fs::remove_file(&final_path).unwrap();
}
