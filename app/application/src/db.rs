//! Runs the synchronous SQLite store on a dedicated thread so no blocking I/O
//! happens on the Tokio runtime (spec "không dùng blocking I/O trong Tokio runtime").

use std::path::PathBuf;

use hg_persistence::{DbError, Store};
use tokio::sync::{mpsc, oneshot};

type Job = Box<dyn FnOnce(&mut Store) + Send>;

enum Msg {
    Run(Job),
    Close(oneshot::Sender<()>),
}

#[derive(Clone)]
pub struct DbHandle {
    tx: mpsc::UnboundedSender<Msg>,
}

impl DbHandle {
    pub fn open(path: PathBuf) -> Result<Self, DbError> {
        let (tx, mut rx) = mpsc::unbounded_channel::<Msg>();
        let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel(1);
        std::thread::Builder::new()
            .name("hg-db".into())
            .spawn(move || {
                let mut store = match Store::open(&path) {
                    Ok(s) => {
                        let _ = ready_tx.send(Ok(()));
                        s
                    }
                    Err(e) => {
                        let _ = ready_tx.send(Err(e));
                        return;
                    }
                };
                while let Some(m) = rx.blocking_recv() {
                    match m {
                        Msg::Run(f) => f(&mut store),
                        Msg::Close(done) => {
                            if let Err(e) = store.close() {
                                tracing::warn!("db close: {e}");
                            }
                            let _ = done.send(());
                            return;
                        }
                    }
                }
            })
            .expect("spawn db thread");
        ready_rx.recv().map_err(|_| DbError::NotFound)??;
        Ok(Self { tx })
    }

    pub async fn call<R, F>(&self, f: F) -> Result<R, DbError>
    where
        R: Send + 'static,
        F: FnOnce(&mut Store) -> Result<R, DbError> + Send + 'static,
    {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(Msg::Run(Box::new(move |s| {
                let _ = tx.send(f(s));
            })))
            .map_err(|_| DbError::NotFound)?;
        rx.await.map_err(|_| DbError::NotFound)?
    }

    pub async fn close(&self) {
        let (tx, rx) = oneshot::channel();
        if self.tx.send(Msg::Close(tx)).is_ok() {
            let _ = rx.await;
        }
    }
}
