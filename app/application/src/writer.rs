//! Dedicated writer thread per transfer: positional writes (`FileExt`), per-worker extent
//! tracking for checkpoints, and disk-to-socket backpressure via both bounded queue depth
//! and global [`BufferPermit`] release.
//!
//! Spec 1.3 / ADR 0008 (Chrome-like): a checkpoint records the bytes handed to the OS — no
//! `FlushFileBuffers`, no content digests. A process crash/kill loses nothing (the OS cache
//! survives it); only a power loss can leave recorded bytes unwritten, as in Chrome.

use std::collections::HashMap;
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use hg_storage::{FileIdentity, PartFile, StorageError};
use tokio::sync::{mpsc, oneshot};

use crate::limiter::BufferPermit;

/// Test hook: fail writes once `written` would exceed `after` bytes, with an OS error code.
#[derive(Debug, Clone, Copy)]
pub struct WriteFault {
    pub after: u64,
    pub os_code: i32,
}

#[derive(Debug, Clone)]
pub struct FlushedExtent {
    pub start: u64,
    pub end: u64,
}

#[derive(Debug, Clone)]
pub struct FlushBatch {
    pub extents: Vec<FlushedExtent>,
    pub identity: FileIdentity,
}

enum Cmd {
    Data {
        worker: u64,
        offset: u64,
        data: Bytes,
        permit: Option<BufferPermit>,
    },
    SealWorker(u64),
    Flush(oneshot::Sender<Result<Option<FlushBatch>, StorageError>>),
    Close(oneshot::Sender<PartFile>),
}

struct Segment {
    start: u64,
    end: u64,
}

impl Segment {
    fn new(at: u64) -> Self {
        Self { start: at, end: at }
    }

    fn seal(&mut self) -> Option<FlushedExtent> {
        if self.end <= self.start {
            return None;
        }
        let ext = FlushedExtent { start: self.start, end: self.end };
        self.start = self.end;
        Some(ext)
    }
}

pub struct Writer {
    tx: mpsc::Sender<Cmd>,
    max_queue: usize,
    failed: Arc<Mutex<Option<StorageError>>>,
    /// Total bytes handed to the OS across all workers (initial durable + newly written).
    written: Arc<AtomicU64>,
}

impl Writer {
    pub fn spawn(
        file: PartFile,
        initial_durable: u64,
        queue: usize,
        max_extent_len: u64,
        fault: Option<WriteFault>,
    ) -> Self {
        let cap = queue.max(1);
        let (tx, mut rx) = mpsc::channel::<Cmd>(cap);
        let failed = Arc::new(Mutex::new(None::<StorageError>));
        let failed2 = failed.clone();
        let written = Arc::new(AtomicU64::new(initial_durable));
        let written2 = written.clone();
        let max_ext = max_extent_len.max(512 * 1024);

        std::thread::Builder::new()
            .name("hg-writer".into())
            .spawn(move || {
                let mut segments: HashMap<u64, Segment> = HashMap::new();
                let mut sealed: Vec<FlushedExtent> = Vec::new();
                let mut err: Option<StorageError> = None;

                while let Some(cmd) = rx.blocking_recv() {
                    match cmd {
                        Cmd::Data { worker, offset, data, permit } => {
                            if err.is_some() || data.is_empty() {
                                drop(permit);
                                continue;
                            }
                            let len = data.len() as u64;
                            let cur_written = written2.load(Ordering::Relaxed);
                            let seg = segments.entry(worker).or_insert_with(|| Segment::new(offset));
                            // If this worker jumped to a brand-new lease range, seal the previous segment first.
                            if seg.end != offset {
                                if let Some(ext) = seg.seal() {
                                    sealed.push(ext);
                                }
                                *seg = Segment::new(offset);
                            }
                            let r = if let Some(f) = fault.filter(|f| cur_written + len > f.after) {
                                Err(StorageError::from_io(
                                    &io::Error::from_raw_os_error(f.os_code),
                                    "write partial file",
                                ))
                            } else {
                                file.write_all_at(offset, &data)
                            };
                            drop(permit);
                            match r {
                                Ok(()) => {
                                    seg.end += len;
                                    written2.fetch_add(len, Ordering::Relaxed);
                                    if seg.end - seg.start >= max_ext {
                                        if let Some(ext) = seg.seal() {
                                            sealed.push(ext);
                                        }
                                    }
                                }
                                Err(e) => {
                                    *failed2.lock().unwrap() = Some(e.clone());
                                    err = Some(e);
                                }
                            }
                        }
                        Cmd::SealWorker(worker) => {
                            if let Some(mut seg) = segments.remove(&worker) {
                                if let Some(ext) = seg.seal() {
                                    sealed.push(ext);
                                }
                            }
                        }
                        Cmd::Flush(reply) => {
                            if let Some(e) = &err {
                                let _ = reply.send(Err(e.clone()));
                                continue;
                            }
                            for seg in segments.values_mut() {
                                if let Some(ext) = seg.seal() {
                                    sealed.push(ext);
                                }
                            }
                            if sealed.is_empty() {
                                let _ = reply.send(Ok(None));
                                continue;
                            }
                            // No fsync (Chrome-like): written bytes are in the OS cache.
                            let r = file.identity().map(|identity| {
                                let mut extents = std::mem::take(&mut sealed);
                                extents.sort_by_key(|e| e.start);
                                Some(FlushBatch { extents, identity })
                            });
                            if let Err(e) = &r {
                                *failed2.lock().unwrap() = Some(e.clone());
                                err = Some(e.clone());
                            }
                            let _ = reply.send(r);
                        }
                        Cmd::Close(reply) => {
                            let _ = reply.send(file);
                            return;
                        }
                    }
                }
            })
            .expect("spawn writer");

        Self { tx, max_queue: cap, failed, written }
    }

    pub fn written(&self) -> u64 {
        self.written.load(Ordering::Relaxed)
    }

    pub fn is_backpressured(&self) -> bool {
        self.tx.capacity() * 4 <= self.max_queue
    }

    pub fn error(&self) -> Option<StorageError> {
        self.failed.lock().unwrap().clone()
    }

    pub async fn write(
        &self,
        worker: u64,
        offset: u64,
        data: Bytes,
        permit: Option<BufferPermit>,
    ) -> Result<(), StorageError> {
        if let Some(e) = self.error() {
            return Err(e);
        }
        self.tx
            .send(Cmd::Data { worker, offset, data, permit })
            .await
            .map_err(|_| StorageError::new(hg_storage::StorageErrorKind::Other, "writer stopped"))
    }

    pub async fn seal_worker(&self, worker: u64) {
        let _ = self.tx.send(Cmd::SealWorker(worker)).await;
    }

    /// Seal all pending extents across all workers into one checkpoint batch.
    pub async fn flush(&self) -> Result<Option<FlushBatch>, StorageError> {
        let rx = self.begin_flush().await?;
        rx.await.map_err(|_| StorageError::new(hg_storage::StorageErrorKind::Other, "writer stopped"))?
    }

    /// Queue a flush and return at once; the receiver yields the batch when the writer
    /// thread has synced it (background checkpoint, Spec 1.3 / ADR 0007).
    pub async fn begin_flush(
        &self,
    ) -> Result<oneshot::Receiver<Result<Option<FlushBatch>, StorageError>>, StorageError> {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(Cmd::Flush(tx))
            .await
            .map_err(|_| StorageError::new(hg_storage::StorageErrorKind::Other, "writer stopped"))?;
        Ok(rx)
    }

    pub async fn close(self) -> Option<PartFile> {
        let (tx, rx) = oneshot::channel();
        self.tx.send(Cmd::Close(tx)).await.ok()?;
        rx.await.ok()
    }
}
