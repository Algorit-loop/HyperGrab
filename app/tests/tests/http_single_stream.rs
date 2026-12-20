//! HTTP single-stream behaviour: T02, T03, T04 (safe rejection), T20 (subset),
//! T22, T29, status mapping (§6.2).

use std::time::Duration;

use hg_application::{CommandError, CreateJob, VerifyLabel};
use hg_core::{JobState, ReasonCode};
use hg_tests::harness::{path_of, read};
use hg_tests::{fixture, Fault, Harness, Reply, Route, TestServer};

const T: Duration = Duration::from_secs(30);

fn job(url: String) -> CreateJob {
    CreateJob { url, ..Default::default() }
}

#[tokio::test(flavor = "multi_thread")]
async fn downloads_file_and_hash_matches() {
    let srv = TestServer::start().await;
    let body = fixture(3 * 1024 * 1024 + 123, 1);
    srv.add("/a/data.bin", Route::new(body.clone()));
    let h = Harness::new().await;
    let id = h.engine.create_job(job(srv.url("/a/data.bin"))).await.unwrap();
    let v = h.wait_state(&id, JobState::Completed, T).await;
    assert_eq!(v.file_name, "data.bin");
    assert_eq!(v.reason, ReasonCode::NoExternalChecksum);
    assert_eq!(v.verification, Some(VerifyLabel::TransferCompleteNoChecksum));
    assert_eq!(read(path_of(&v)), body);
    assert_eq!(v.sha256, None, "no unrequested SHA-256 read-back (ADR 0006)");
    // Exactly one request: probe + transfer share the same GET (no wasted request).
    let reqs = srv.requests_for("/a/data.bin");
    assert_eq!(reqs.len(), 1);
    assert_eq!(reqs[0].header("Range"), Some("bytes=0-"));
    assert_eq!(reqs[0].header("Accept-Encoding"), Some("identity"));
    // Only the final file remains: no .part left behind.
    assert_eq!(h.files_in_download_dir(), vec!["data.bin".to_string()]);
}

#[tokio::test(flavor = "multi_thread")]
async fn t02_server_returns_200_for_range_single_stream_ok() {
    let srv = TestServer::start().await;
    let body = fixture(700_000, 2);
    srv.add("/f", Route::new(body.clone()).no_ranges().etag(None));
    let h = Harness::new().await;
    let id = h.engine.create_job(job(srv.url("/f"))).await.unwrap();
    let v = h.wait_state(&id, JobState::Completed, T).await;
    assert_eq!(read(path_of(&v)), body);
}

#[tokio::test(flavor = "multi_thread")]
async fn t03_unknown_length_and_empty_file() {
    let srv = TestServer::start().await;
    let body = fixture(900_001, 3);
    let mut r = Route::new(body.clone()).no_ranges().etag(None);
    r.announce_length = false; // EOF-terminated body
    srv.add("/unknown", r);
    srv.add("/empty", Route::new(bytes::Bytes::new()));
    let h = Harness::new().await;
    let a = h.engine.create_job(job(srv.url("/unknown"))).await.unwrap();
    let b = h.engine.create_job(job(srv.url("/empty"))).await.unwrap();
    let va = h.wait_state(&a, JobState::Completed, T).await;
    assert_eq!(read(path_of(&va)), body);
    assert_eq!(va.total, Some(body.len() as u64));
    // Empty resource: `Range: bytes=0-` -> 416 `bytes */0` -> empty file, not an error.
    let vb = h.wait_state(&b, JobState::Completed, T).await;
    assert_eq!(read(path_of(&vb)).len(), 0);
    assert_eq!(vb.total, Some(0));
}

#[tokio::test(flavor = "multi_thread")]
async fn t03_416_on_resume_with_wrong_size_requires_action() {
    let srv = TestServer::start().await;
    srv.add("/x", Route::new(fixture(10, 1)));
    srv.update("/x", |r| {
        r.replies.push_back(Reply::Status { code: 416, headers: vec![("Content-Range".into(), "bytes */99".into())] })
    });
    let h = Harness::new().await;
    let id = h.engine.create_job(job(srv.url("/x"))).await.unwrap();
    let v = h.wait_state(&id, JobState::ActionRequired, T).await;
    assert_eq!(v.reason, ReasonCode::RangeNotSatisfiable);
}

#[tokio::test(flavor = "multi_thread")]
async fn t04_unexpected_gzip_and_bad_content_range_are_rejected() {
    let srv = TestServer::start().await;
    srv.add("/gz", Route::new(fixture(50_000, 4)));
    srv.update("/gz", |r| r.faults.push_back(Fault::Gzip));
    srv.add("/cr", Route::new(fixture(50_000, 5)));
    srv.update("/cr", |r| r.faults.push_back(Fault::WrongContentRange));
    let h = Harness::new().await;
    let a = h.engine.create_job(job(srv.url("/gz"))).await.unwrap();
    let b = h.engine.create_job(job(srv.url("/cr"))).await.unwrap();
    let va = h.wait_state(&a, JobState::ActionRequired, T).await;
    let vb = h.wait_state(&b, JobState::ActionRequired, T).await;
    assert_eq!(va.reason, ReasonCode::ProtocolError);
    assert_eq!(vb.reason, ReasonCode::ProtocolError);
    // Nothing was published.
    assert!(va.final_path.is_none() && vb.final_path.is_none());
    assert!(!h.files_in_download_dir().iter().any(|f| !f.ends_with(".part")));
}

#[tokio::test(flavor = "multi_thread")]
async fn status_mapping_401_403_404_410() {
    let srv = TestServer::start().await;
    for (p, code) in [("/s401", 401u16), ("/s403", 403), ("/s404", 404), ("/s410", 410)] {
        srv.add(p, Route::new(fixture(10, 1)));
        srv.update(p, |r| r.replies.push_back(Reply::Status { code, headers: vec![] }));
    }
    let h = Harness::new().await;
    let mut ids = vec![];
    for p in ["/s401", "/s403", "/s404", "/s410"] {
        ids.push(h.engine.create_job(job(srv.url(p))).await.unwrap());
    }
    for (i, id) in ids.iter().enumerate() {
        let want = if i < 2 { JobState::ActionRequired } else { JobState::Failed };
        let v = h.wait_state(id, want, T).await;
        let reason = if i < 2 { ReasonCode::AuthRequired } else { ReasonCode::ResourceUnavailable };
        assert_eq!(v.reason, reason);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn t20_retry_after_is_honoured_then_succeeds() {
    let srv = TestServer::start().await;
    let body = fixture(200_000, 6);
    srv.add("/ra", Route::new(body.clone()));
    srv.update("/ra", |r| {
        r.replies.push_back(Reply::Status { code: 429, headers: vec![("Retry-After".into(), "1".into())] })
    });
    let h = Harness::new().await;
    let t0 = std::time::Instant::now();
    let id = h.engine.create_job(job(srv.url("/ra"))).await.unwrap();
    let v = h.wait_state(&id, JobState::Completed, T).await;
    assert!(t0.elapsed() >= Duration::from_millis(950), "Retry-After respected");
    assert_eq!(read(path_of(&v)), body);
    assert_eq!(v.retry_count, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn t20_retry_exhaustion_fails_without_infinite_retry() {
    let srv = TestServer::start().await;
    srv.add("/bad", Route::new(fixture(10, 1)));
    srv.update("/bad", |r| {
        for _ in 0..50 {
            r.replies.push_back(Reply::Status { code: 500, headers: vec![] });
        }
    });
    let h = Harness::new().await;
    let id = h.engine.create_job(job(srv.url("/bad"))).await.unwrap();
    let v = h.wait_state(&id, JobState::Failed, T).await;
    assert_eq!(v.reason, ReasonCode::RetryExhausted);
    // 1 initial + 5 retries (per-unit budget).
    assert_eq!(srv.requests_for("/bad").len(), 6);
}

#[tokio::test(flavor = "multi_thread")]
async fn t22_bad_tls_certificate_is_refused() {
    let srv = TestServer::start_tls_self_signed().await;
    srv.add("/s", Route::new(fixture(1000, 1)));
    let h = Harness::new().await;
    let id = h.engine.create_job(job(srv.localhost_url("/s"))).await.unwrap();
    let v = h.wait_state(&id, JobState::Failed, T).await;
    assert_eq!(v.reason, ReasonCode::TlsError);
    // The handshake failed before any HTTP request was sent.
    assert!(srv.requests().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn t22_redirect_loop_and_limit() {
    let srv = TestServer::start().await;
    srv.add("/a", Route::new(fixture(1, 1)));
    srv.add("/b", Route::new(fixture(1, 1)));
    srv.update("/a", |r| r.replies.push_back(Reply::Redirect { code: 302, location: "/b".into() }));
    srv.update("/b", |r| r.replies.push_back(Reply::Redirect { code: 302, location: "/a".into() }));
    for i in 0..12 {
        srv.add(&format!("/r{i}"), Route::new(fixture(1, 1)));
        srv.update(&format!("/r{i}"), |r| {
            r.replies.push_back(Reply::Redirect { code: 307, location: format!("/r{}", i + 1) })
        });
    }
    let h = Harness::new().await;
    let a = h.engine.create_job(job(srv.url("/a"))).await.unwrap();
    let b = h.engine.create_job(job(srv.url("/r0"))).await.unwrap();
    assert_eq!(h.wait_state(&a, JobState::Failed, T).await.reason, ReasonCode::RedirectLoop);
    assert_eq!(h.wait_state(&b, JobState::Failed, T).await.reason, ReasonCode::RedirectLoop);
    assert!(srv.requests().len() <= 2 + 11);
}

#[tokio::test(flavor = "multi_thread")]
async fn t22_credentials_never_cross_origin() {
    let a = TestServer::start().await;
    let b = TestServer::start().await;
    let body = fixture(40_000, 9);
    b.add("/file", Route::new(body.clone()));
    a.add("/start", Route::new(fixture(1, 1)));
    a.update("/start", |r| r.replies.push_back(Reply::Redirect { code: 302, location: b.url("/file") }));
    let h = Harness::new().await;
    let id = h
        .engine
        .create_job(CreateJob {
            url: a.url("/start"),
            auth: Some(hg_application::AuthInput {
                authorization: Some("Bearer SECRET-TOKEN".into()),
                cookie: Some("session=SECRET".into()),
            }),
            ..Default::default()
        })
        .await
        .unwrap();
    let v = h.wait_state(&id, JobState::Completed, T).await;
    assert_eq!(read(path_of(&v)), body);
    let ra = &a.requests_for("/start")[0];
    assert_eq!(ra.header("Authorization"), Some("Bearer SECRET-TOKEN"), "sent to the original origin");
    let rb = &b.requests_for("/file")[0];
    assert_eq!(rb.header("Authorization"), None, "never forwarded to another origin");
    assert_eq!(rb.header("Cookie"), None);
    // Secrets never land in the DB in plaintext.
    let db = std::fs::read(h.data_dir().join("hypergrab.db")).unwrap_or_default();
    let wal = std::fs::read(h.data_dir().join("hypergrab.db-wal")).unwrap_or_default();
    for blob in [db, wal] {
        assert!(!blob.windows(6).any(|w| w == b"SECRET"));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn t22_public_to_private_redirect_blocked() {
    // Treat 127.0.0.2 as "public" so a redirect to 127.0.0.1 counts as public->private.
    let target = TestServer::start().await;
    target.add("/internal", Route::new(fixture(10, 1)));
    let public = TestServer::start_on("127.0.0.2:0", None).await;
    public.add("/go", Route::new(fixture(1, 1)));
    public.update("/go", |r| r.replies.push_back(Reply::Redirect { code: 302, location: target.url("/internal") }));
    let h = Harness::with(
        |_| {},
        |http| {
            http.scope = std::sync::Arc::new(|ip| {
                if ip == std::net::IpAddr::from([127, 0, 0, 2]) {
                    hg_transport_http::NetScope::Public
                } else {
                    hg_transport_http::default_scope(ip)
                }
            })
        },
    )
    .await;
    let url = format!("http://127.0.0.2:{}/go", public.addr.port());
    let id = h.engine.create_job(job(url)).await.unwrap();
    let v = h.wait_state(&id, JobState::Failed, T).await;
    assert_eq!(v.reason, ReasonCode::RedirectBlocked);
    assert!(target.requests().is_empty(), "private target never contacted");
}

#[tokio::test(flavor = "multi_thread")]
async fn t29_unsupported_protocols_are_reported() {
    let h = Harness::new().await;
    for u in ["ftp://example.com/a.iso", "sftp://host/f", "magnet:?xt=urn:btih:abc", "gopher://x/y"] {
        let r = h.engine.create_job(job(u.into())).await;
        assert!(matches!(r, Err(CommandError::UnsupportedProtocol(_))), "{u}: {r:?}");
    }
    assert!(matches!(h.engine.create_job(job("not a url".into())).await, Err(CommandError::InvalidUrl(_))));
    assert!(h.snapshot().await.jobs.is_empty(), "no job created");
}

#[tokio::test(flavor = "multi_thread")]
async fn t27_malicious_server_filenames_stay_in_target_dir() {
    let srv = TestServer::start().await;
    let names = [
        ("/1", "attachment; filename=\"..\\\\..\\\\evil.exe\""),
        ("/2", "attachment; filename=\"report.txt:hidden\""),
        ("/3", "attachment; filename=\"CON.txt\""),
        ("/4", "attachment; filename=\"trail. . \""),
        ("/5", "attachment; filename*=UTF-8''..%2F..%2Fx.bin"),
    ];
    for (p, cd) in names {
        let mut r = Route::new(fixture(1000, 1));
        r.content_disposition = Some(cd.into());
        srv.add(p, r);
    }
    let h = Harness::new().await;
    let mut got = vec![];
    for (p, _) in names {
        let id = h.engine.create_job(job(srv.url(p))).await.unwrap();
        let v = h.wait_state(&id, JobState::Completed, T).await;
        let fp = path_of(&v);
        assert_eq!(fp.parent().unwrap(), h.download_dir(), "stays inside target dir");
        got.push(fp.file_name().unwrap().to_string_lossy().into_owned());
    }
    assert_eq!(got, vec!["evil.exe", "report.txt_hidden", "_CON.txt", "trail", "x.bin"]);
    // Nothing escaped to the parent directory.
    assert!(!h.download_dir().parent().unwrap().join("evil.exe").exists());
}
