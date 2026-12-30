//! Bounded OS-thread pool. Tokio threads submit and await; they do not call
//! `handle_request` (D-EXEC).
//!
//! Requests queue per tenant and the tenants take turns, so one that sends a
//! thousand requests delays another's by one turn, not by a thousand
//! (D-050-81). Requests that write or wait for the disk leave one thread to
//! the others, so a lookup never waits behind a save.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::thread::{self, JoinHandle};

use crate::InfiniteDb;
use crate::lock_audit::unwrap_lock;

use super::api::{ApiError, Request, Response, handle_request};
use super::session::{Session, Tenant};

struct RequestJob {
    request: Request,
    session: Arc<Session>,
    reply: tokio::sync::oneshot::Sender<Response>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum SubmitError {
    /// The queue is full. Unreachable when capacity is at least the
    /// connection limit and each connection has one outstanding request.
    Busy,
    /// The pool has shut down, or the caller dropped the reply.
    Stopped,
}

/// Requests waiting for a thread, by tenant.
struct Queue {
    waiting: HashMap<Tenant, VecDeque<RequestJob>>,
    /// Tenants in `waiting`, next turn first.
    turns: VecDeque<Tenant>,
    len: usize,
    capacity: usize,
    /// Slow requests running now, and how many may.
    slow: usize,
    slow_limit: usize,
    closed: bool,
}

impl Queue {
    /// The next job that may run: the oldest of the first tenant in turn
    /// whose oldest may. A tenant's own requests keep their order.
    fn take(&mut self) -> Option<RequestJob> {
        let at = self.turns.iter().position(|tenant| {
            self.slow < self.slow_limit
                || self.waiting[tenant]
                    .front()
                    .is_some_and(|job| !is_slow(&job.request))
        })?;
        let tenant = self.turns.remove(at).expect("found above");
        let jobs = self.waiting.get_mut(&tenant).expect("a turn has jobs");
        let job = jobs.pop_front().expect("a turn has jobs");
        if jobs.is_empty() {
            self.waiting.remove(&tenant);
        } else {
            self.turns.push_back(tenant);
        }
        self.len -= 1;
        self.slow += usize::from(is_slow(&job.request));
        Some(job)
    }

    fn put(&mut self, job: RequestJob) {
        let tenant = job.session.tenant().clone();
        let jobs = self.waiting.entry(tenant.clone()).or_default();
        if jobs.is_empty() {
            self.turns.push_back(tenant);
        }
        jobs.push_back(job);
        self.len += 1;
    }
}

/// Requests that wait for an fsync, for a gate or for the indexes. An assert
/// only fills a buffer.
fn is_slow(request: &Request) -> bool {
    matches!(
        request,
        Request::Commit | Request::SealCut | Request::Fork { .. } | Request::Merge { .. }
    )
}

struct Shared {
    queue: Mutex<Queue>,
    wake: Condvar,
}

impl Shared {
    fn next(&self) -> Option<RequestJob> {
        let mut queue = unwrap_lock(&self.queue);
        loop {
            if let Some(job) = queue.take() {
                return Some(job);
            }
            if queue.closed && queue.len == 0 {
                return None;
            }
            queue = self
                .wake
                .wait(queue)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }

    fn slow_done(&self) {
        unwrap_lock(&self.queue).slow -= 1;
        self.wake.notify_one();
    }
}

pub struct RequestExecutor {
    shared: Arc<Shared>,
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
        let shared = Arc::new(Shared {
            queue: Mutex::new(Queue {
                waiting: HashMap::new(),
                turns: VecDeque::new(),
                len: 0,
                capacity,
                slow: 0,
                slow_limit: threads.saturating_sub(1).max(1),
                closed: false,
            }),
            wake: Condvar::new(),
        });
        let mut workers = Vec::with_capacity(threads);
        for index in 0..threads {
            let shared = Arc::clone(&shared);
            let db = Arc::clone(&db);
            let handler = handler.clone();
            workers.push(
                thread::Builder::new()
                    .name(format!("infinitedb-req-{index}"))
                    .spawn(move || {
                        while let Some(job) = shared.next() {
                            // Given back however the handler ends.
                            let _slow = is_slow(&job.request).then(|| SlowSlot(&shared));
                            // A bug that one request finds must not take
                            // the thread from all the others (D-050-99).
                            let answer = std::panic::AssertUnwindSafe(|| {
                                handler(&db, &job.session, job.request)
                            });
                            let response = std::panic::catch_unwind(answer).unwrap_or_else(|_| {
                                Response::Error(ApiError::Internal("the request panicked".into()))
                            });
                            let _ = job.reply.send(response);
                        }
                    })
                    .expect("spawn request worker"),
            );
        }
        Self { shared, workers }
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
        {
            let mut queue = unwrap_lock(&self.shared.queue);
            if queue.len >= queue.capacity {
                return Err(SubmitError::Busy);
            }
            queue.put(job);
        }
        self.shared.wake.notify_one();
        reply_rx.await.map_err(|_| SubmitError::Stopped)
    }
}

struct SlowSlot<'a>(&'a Shared);

impl Drop for SlowSlot<'_> {
    fn drop(&mut self) {
        self.0.slow_done();
    }
}

impl Drop for RequestExecutor {
    fn drop(&mut self) {
        unwrap_lock(&self.shared.queue).closed = true;
        self.shared.wake.notify_all();
        for worker in self.workers.drain(..) {
            let _ = worker.join();
        }
    }
}
