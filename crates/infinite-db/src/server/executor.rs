//! Bounded OS-thread pool. Tokio threads submit and await; they do not call
//! `handle_request` (D-EXEC).

use std::sync::Arc;
use std::thread::{self, JoinHandle};

use crossbeam_channel::{Sender, TrySendError, bounded};

use crate::InfiniteDb;

use super::api::{Request, Response, handle_request};
use super::session::Session;

struct RequestJob {
    request: Request,
    session: Arc<Session>,
    reply: tokio::sync::oneshot::Sender<Response>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum SubmitError {
    /// The job channel is full. Unreachable when capacity is at least the
    /// connection limit and each connection has one outstanding request.
    Busy,
    /// The pool has shut down, or the caller dropped the reply.
    Stopped,
}

pub struct RequestExecutor {
    jobs: Option<Sender<RequestJob>>,
    workers: Vec<JoinHandle<()>>,
}

impl RequestExecutor {
    pub fn start(db: Arc<InfiniteDb>, threads: usize, capacity: usize) -> Self {
        Self::start_with_handler(db, handle_request, threads, capacity)
    }

    #[doc(hidden)]
    pub fn start_with_handler<F>(
        db: Arc<InfiniteDb>,
        handler: F,
        threads: usize,
        capacity: usize,
    ) -> Self
    where
        F: Fn(&InfiniteDb, &Session, Request) -> Response + Send + Sync + Clone + 'static,
    {
        let (tx, rx) = bounded::<RequestJob>(capacity);
        let mut workers = Vec::with_capacity(threads);
        for index in 0..threads {
            let rx = rx.clone();
            let db = Arc::clone(&db);
            let handler = handler.clone();
            workers.push(
                thread::Builder::new()
                    .name(format!("infinitedb-req-{index}"))
                    .spawn(move || {
                        while let Ok(job) = rx.recv() {
                            let response = handler(&db, &job.session, job.request);
                            let _ = job.reply.send(response);
                        }
                    })
                    .expect("spawn request worker"),
            );
        }
        Self {
            jobs: Some(tx),
            workers,
        }
    }

    pub async fn submit(
        &self,
        request: Request,
        session: Arc<Session>,
    ) -> Result<Response, SubmitError> {
        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        let job = RequestJob {
            request,
            session,
            reply: reply_tx,
        };
        let tx = self.jobs.as_ref().ok_or(SubmitError::Stopped)?;
        match tx.try_send(job) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) => return Err(SubmitError::Busy),
            Err(TrySendError::Disconnected(_)) => return Err(SubmitError::Stopped),
        }
        reply_rx.await.map_err(|_| SubmitError::Stopped)
    }
}

impl Drop for RequestExecutor {
    fn drop(&mut self) {
        self.jobs.take();
        for worker in self.workers.drain(..) {
            let _ = worker.join();
        }
    }
}
