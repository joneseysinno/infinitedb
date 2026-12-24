//! Threads that write sealed blocks (D-050-80).
//!
//! A seal sorts, encodes and fsyncs up to a shard's whole tail, which takes
//! long enough that a commit or another ledger must not wait behind it. So
//! it runs here, away from the shard I/O threads.

use std::io;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

use crate::lock_audit::unwrap_lock;

type Job = Box<dyn FnOnce() + Send>;

pub(crate) struct SealPool {
    jobs: Option<Mutex<Sender<Job>>>,
    threads: Vec<JoinHandle<()>>,
}

impl SealPool {
    pub(crate) fn start(threads: usize) -> io::Result<Arc<Self>> {
        let (tx, rx) = channel::<Job>();
        let rx = Arc::new(Mutex::new(rx));
        let threads = (0..threads.max(1))
            .map(|n| {
                let rx = Arc::clone(&rx);
                std::thread::Builder::new()
                    .name(format!("shard-seal-{n}"))
                    .spawn(move || run(&rx))
            })
            .collect::<io::Result<_>>()?;
        Ok(Arc::new(Self {
            jobs: Some(Mutex::new(tx)),
            threads,
        }))
    }

    pub(crate) fn threads(&self) -> usize {
        self.threads.len()
    }

    pub(crate) fn submit(&self, job: impl FnOnce() + Send + 'static) {
        let jobs = self.jobs.as_ref().expect("open until dropped");
        // The threads outlive the sender, so this cannot fail.
        let _ = unwrap_lock(jobs).send(Box::new(job));
    }
}

fn run(jobs: &Mutex<Receiver<Job>>) {
    loop {
        let job = unwrap_lock(jobs).recv();
        let Ok(job) = job else {
            return;
        };
        // The shard sees its answer channel close and keeps its tail.
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(job));
    }
}

impl Drop for SealPool {
    fn drop(&mut self) {
        self.jobs.take();
        let current = std::thread::current().id();
        for handle in self.threads.drain(..) {
            // The last handle can drop on a pool thread, which cannot join
            // itself.
            if handle.thread().id() != current {
                let _ = handle.join();
            }
        }
    }
}
