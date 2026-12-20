//! Scriptable in-memory transport for engine tests (fault injection).
//!
//! Faults are queued per resource and consumed one per `open` call.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::stream;
use tokio_util::sync::CancellationToken;

use crate::identity::is_strong_etag;
use crate::{
    Capabilities, ErrorClass, OpenRequest, OpenedTransfer, ResourceDescriptor, ResourceIdentity, TransportAdapter,
    TransportError,
};

#[derive(Debug, Clone)]
pub enum Fault {
    /// `open` fails with this class.
    FailOpen(ErrorClass),
    /// Stream fails with `Network` after N bytes.
    DisconnectAfter(u64),
    /// Stream stops yielding (hangs) after N bytes.
    StallAfter(u64),
    /// Stream ends cleanly after N bytes although more were announced.
    ShortBodyAfter(u64),
    /// Range ignored: body starts at 0.
    IgnoreRange,
    /// Permanently mutate the resource ETag starting from this `open` call (T05).
    ChangeEtag(String),
}

#[derive(Debug, Clone)]
pub struct FakeResource {
    /// Optional virtual zero-filled prefix before `data` (lets T25 test 10 GiB+ in O(1) RAM).
    pub virtual_zero_prefix: u64,
    pub data: Bytes,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    pub supports_range: bool,
    pub parallelizable: bool,
    /// Report the size (otherwise unknown length / EOF terminated).
    pub announce_size: bool,
    pub chunk_size: usize,
    /// Delay between chunks (lets tests interrupt mid-transfer).
    pub chunk_delay: Duration,
    /// Raw Content-Disposition value to announce.
    pub content_disposition: Option<String>,
    pub faults: VecDeque<Fault>,
}

impl FakeResource {
    pub fn new(data: impl Into<Bytes>) -> Self {
        Self {
            virtual_zero_prefix: 0,
            data: data.into(),
            etag: Some("\"v1\"".into()),
            last_modified: None,
            supports_range: true,
            parallelizable: false,
            announce_size: true,
            chunk_size: 64 * 1024,
            chunk_delay: Duration::ZERO,
            content_disposition: None,
            faults: VecDeque::new(),
        }
    }

    pub fn parallel(mut self) -> Self {
        self.parallelizable = true;
        self
    }
}

#[derive(Default)]
struct State {
    resources: HashMap<String, FakeResource>,
    opens: HashMap<String, u32>,
    /// Ranges requested per resource: (offset, if_range).
    requests: HashMap<String, Vec<(u64, Option<String>)>>,
    /// Full ranges requested per resource: (offset, end, if_range).
    range_requests: HashMap<String, Vec<(u64, Option<u64>, Option<String>)>>,
}

#[derive(Clone, Default)]
pub struct FakeTransport {
    state: Arc<Mutex<State>>,
    offline: Arc<AtomicBool>,
}

impl FakeTransport {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add(&self, url: &str, res: FakeResource) {
        self.state.lock().unwrap().resources.insert(url.to_string(), res);
    }

    pub fn update<F: FnOnce(&mut FakeResource)>(&self, url: &str, f: F) {
        let mut st = self.state.lock().unwrap();
        f(st.resources.get_mut(url).expect("unknown fake resource"));
    }

    pub fn push_fault(&self, url: &str, fault: Fault) {
        self.update(url, |r| r.faults.push_back(fault));
    }

    pub fn open_count(&self, url: &str) -> u32 {
        *self.state.lock().unwrap().opens.get(url).unwrap_or(&0)
    }

    pub fn requests(&self, url: &str) -> Vec<(u64, Option<String>)> {
        self.state.lock().unwrap().requests.get(url).cloned().unwrap_or_default()
    }

    pub fn range_requests(&self, url: &str) -> Vec<(u64, Option<u64>, Option<String>)> {
        self.state.lock().unwrap().range_requests.get(url).cloned().unwrap_or_default()
    }

    /// Simulate losing the network: open fails, streams error out.
    pub fn set_offline(&self, offline: bool) {
        self.offline.store(offline, Ordering::SeqCst);
    }
}

#[async_trait]
impl TransportAdapter for FakeTransport {
    fn name(&self) -> &'static str {
        "fake"
    }

    fn schemes(&self) -> &'static [&'static str] {
        &["fake"]
    }

    async fn open(&self, req: OpenRequest, cancel: CancellationToken) -> Result<OpenedTransfer, TransportError> {
        if self.offline.load(Ordering::SeqCst) {
            return Err(TransportError::new(ErrorClass::Network, "fake: network unreachable"));
        }
        let key = req.url.as_str().to_string();
        let (res, fault) = {
            let mut st = self.state.lock().unwrap();
            *st.opens.entry(key.clone()).or_default() += 1;
            st.requests.entry(key.clone()).or_default().push((req.offset, req.if_range.clone()));
            st.range_requests.entry(key.clone()).or_default().push((req.offset, req.end, req.if_range.clone()));
            let res = st
                .resources
                .get_mut(&key)
                .ok_or_else(|| TransportError::new(ErrorClass::NotFound { status: 404 }, "fake: not found"))?;
            let fault = res.faults.pop_front();
            if let Some(Fault::ChangeEtag(new_etag)) = &fault {
                res.etag = Some(new_etag.clone());
            }
            (res.clone(), fault)
        };
        if let Some(Fault::FailOpen(class)) = &fault {
            return Err(TransportError::new(class.clone(), "fake: injected open failure"));
        }
        let total = res.virtual_zero_prefix + res.data.len() as u64;
        let etag_strong = res.etag.as_deref().map(is_strong_etag).unwrap_or(false);
        let mut start = if res.supports_range { req.offset.min(total) } else { 0 };
        if matches!(fault, Some(Fault::IgnoreRange)) {
            start = 0;
        }
        // If-Range mismatch => full body, like HTTP.
        if let (Some(ir), Some(et)) = (&req.if_range, &res.etag) {
            if ir != et {
                start = 0;
            }
        }
        let descriptor = ResourceDescriptor {
            requested_url: req.url.clone(),
            final_url: req.url.clone(),
            size: res.announce_size.then_some(total),
            identity: ResourceIdentity {
                size: res.announce_size.then_some(total),
                etag: res.etag.clone(),
                last_modified: res.last_modified.clone(),
            },
            etag_is_strong: etag_strong,
            last_modified_is_strong: false,
            content_type: Some("application/octet-stream".into()),
            content_disposition: res.content_disposition.clone(),
            content_encoding: None,
            expected_hash: None,
            capabilities: Capabilities {
                known_size: res.announce_size,
                random_access: res.supports_range,
                resumable: res.supports_range && res.etag.is_some(),
                parallelizable: res.parallelizable && res.supports_range && etag_strong && res.announce_size,
                stable_identity: etag_strong,
                ..Default::default()
            },
            protocol: crate::Protocol::Other,
            alt_protocols: vec![],
        };
        let stop = match req.end {
            Some(e) if start == req.offset && res.supports_range => e.min(total),
            _ => total,
        };
        let limit: Option<u64> = match fault {
            Some(Fault::DisconnectAfter(n)) | Some(Fault::StallAfter(n)) | Some(Fault::ShortBodyAfter(n)) => Some(n),
            _ => None,
        };
        let stream_len = stop.saturating_sub(start);
        let body_len = res.announce_size.then_some(stream_len);
        let offline = self.offline.clone();
        let chunk = res.chunk_size.max(1) as u64;
        let delay = res.chunk_delay;
        let zero_block = Bytes::from(vec![0u8; chunk as usize]);
        let zero_prefix = res.virtual_zero_prefix;
        let tail_data = res.data;
        let st = (start, stop, 0u64, fault, limit, false);
        let s = stream::unfold(st, move |(cur, stop, sent, fault, limit, done)| {
            let cancel = cancel.clone();
            let offline = offline.clone();
            let zero_block = zero_block.clone();
            let tail_data = tail_data.clone();
            async move {
                if done {
                    return None;
                }
                if cancel.is_cancelled() {
                    return Some((Err(TransportError::cancelled()), (cur, stop, sent, fault, limit, true)));
                }
                if !delay.is_zero() {
                    tokio::select! {
                        _ = tokio::time::sleep(delay) => {}
                        _ = cancel.cancelled() => {
                            return Some((Err(TransportError::cancelled()), (cur, stop, sent, fault, limit, true)));
                        }
                    }
                }
                if offline.load(Ordering::SeqCst) {
                    let e = TransportError::new(ErrorClass::Network, "fake: connection lost");
                    return Some((Err(e), (cur, stop, sent, fault, limit, true)));
                }
                if let Some(l) = limit {
                    if sent >= l {
                        return match fault {
                            Some(Fault::DisconnectAfter(_)) => {
                                let e = TransportError::new(ErrorClass::Network, "fake: connection reset");
                                Some((Err(e), (cur, stop, sent, fault, limit, true)))
                            }
                            Some(Fault::StallAfter(_)) => {
                                cancel.cancelled().await;
                                Some((Err(TransportError::cancelled()), (cur, stop, sent, fault, limit, true)))
                            }
                            _ => None,
                        };
                    }
                }
                if cur >= stop {
                    return None;
                }
                let mut n = chunk.min(stop - cur);
                if let Some(l) = limit {
                    n = n.min(l - sent);
                }
                let b = if cur < zero_prefix {
                    let zn = n.min(zero_prefix - cur) as usize;
                    zero_block.slice(0..zn)
                } else {
                    let rel = (cur - zero_prefix) as usize;
                    let tn = (n as usize).min(tail_data.len().saturating_sub(rel));
                    tail_data.slice(rel..rel + tn)
                };
                let step = b.len() as u64;
                if step == 0 {
                    return None;
                }
                Some((Ok(b), (cur + step, stop, sent + step, fault, limit, false)))
            }
        });
        Ok(OpenedTransfer { descriptor, body_offset: start, body_len, stream: Box::pin(s) })
    }
}
