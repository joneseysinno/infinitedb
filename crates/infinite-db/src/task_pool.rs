//! A fixed set of threads that runs many workers, each one at a time and in
//! its own order (D-050-70). Index derivation and commit logs run here, so
//! the ledgers of one [`crate::runtime::EngineRuntime`] share threads.
//!
//! A worker takes its commands from a channel of its own. Whoever sends one
//! then calls [`Task::notify`]; the task counts them, so a pool thread
//! knows a command is there without asking, and none is missed between a
//! worker running dry and going to sleep.

use std::collections::VecDeque;
use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;

use crate::lock_audit::unwrap_lock;

/// Commands one worker runs before its thread moves on to another worker.
const TURN_BUDGET: usize = 64;

pub(crate) enum Step {
    /// One command was taken and done.
    Done,
    /// The next command has to wait for another worker. Nothing was taken.
    Later,
    /// The worker is finished; it is dropped and never runs again.
    Stop,
}

pub(crate) trait Worker: Send {
    /// Do the next command. Called only when one has been sent.
    fn step(&mut self) -> Step;
}

pub(crate) struct Task {
    worker: Mutex<Option<Box<dyn Worker>>>,
    /// Commands sent and not done.
    waiting: AtomicUsize,
    /// Dropped when the worker is.
    stopped: Mutex<Option<Sender<()>>>,
    pool: Arc<TaskPool>,
}

impl Task {
    /// A task with no worker yet: [`Self::install`] it before a command is
    /// sent. The receiver disconnects when the worker has stopped.
    pub(crate) fn new(pool: &Arc<TaskPool>) -> (Arc<Self>, Receiver<()>) {
        let (tx, rx) = channel();
        let task = Arc::new(Self {
            worker: Mutex::new(None),
            waiting: AtomicUsize::new(0),
            stopped: Mutex::new(Some(tx)),
            pool: Arc::clone(pool),
        });
        (task, rx)
    }

    pub(crate) fn install(&self, worker: impl Worker + 'static) {
        *unwrap_lock(&self.worker) = Some(Box::new(worker));
    }

    /// A command is in the worker's channel.
    pub(crate) fn notify(self: &Arc<Self>) {
        if self.waiting.fetch_add(1, Ordering::AcqRel) == 0 {
            self.pool.shared.push(Arc::clone(self));
        }
    }

    pub(crate) fn waiting(&self) -> usize {
        self.waiting.load(Ordering::Acquire)
    }

    fn run(self: Arc<Self>, shared: &Shared) {
        let mut slot = unwrap_lock(&self.worker);
        let Some(worker) = slot.as_mut() else {
            return;
        };
        let ready = self.waiting().min(TURN_BUDGET);
        let mut done = 0;
        let mut later = false;
        // A panic ends this worker, as it ended the worker's own thread
        // before, and not the thread it shares with other ledgers.
        let stop = catch_unwind(AssertUnwindSafe(|| {
            while done < ready {
                match worker.step() {
                    Step::Done => done += 1,
                    Step::Later => {
                        later = true;
                        break;
                    }
                    Step::Stop => return true,
                }
            }
            false
        }))
        .unwrap_or(true);
        if stop {
            *slot = None;
            unwrap_lock(&self.stopped).take();
            return;
        }
        drop(slot);
        if later && done == 0 {
            shared.pause_if_idle();
        }
        if self.waiting.fetch_sub(done, Ordering::AcqRel) > done {
            shared.push(self);
        }
    }
}

#[derive(Default)]
struct Ready {
    queue: VecDeque<Arc<Task>>,
    closed: bool,
}

#[derive(Default)]
struct Shared {
    ready: Mutex<Ready>,
    wake: Condvar,
}

impl Shared {
    fn push(&self, task: Arc<Task>) {
        unwrap_lock(&self.ready).queue.push_back(task);
        self.wake.notify_one();
    }

    /// Before a worker that has to wait tries again: let the other workers
    /// go first, or rest a moment when there are none to run here.
    fn pause_if_idle(&self) {
        if unwrap_lock(&self.ready).queue.is_empty() {
            std::thread::sleep(std::time::Duration::from_micros(50));
        }
    }

    fn next(&self) -> Option<Arc<Task>> {
        let mut ready = unwrap_lock(&self.ready);
        loop {
            if let Some(task) = ready.queue.pop_front() {
                return Some(task);
            }
            if ready.closed {
                return None;
            }
            ready = self
                .wake
                .wait(ready)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    }
}

pub(crate) struct TaskPool {
    shared: Arc<Shared>,
    threads: Mutex<Vec<JoinHandle<()>>>,
}

impl TaskPool {
    pub(crate) fn start(name: &str, threads: usize) -> io::Result<Arc<Self>> {
        let pool = Arc::new(Self {
            shared: Arc::default(),
            threads: Mutex::default(),
        });
        for n in 0..threads.max(1) {
            let shared = Arc::clone(&pool.shared);
            let handle = std::thread::Builder::new()
                .name(format!("{name}-{n}"))
                .spawn(move || {
                    while let Some(task) = shared.next() {
                        task.run(&shared);
                    }
                })?;
            unwrap_lock(&pool.threads).push(handle);
        }
        Ok(pool)
    }

    pub(crate) fn threads(&self) -> usize {
        unwrap_lock(&self.threads).len()
    }
}

impl Drop for TaskPool {
    fn drop(&mut self) {
        unwrap_lock(&self.shared.ready).closed = true;
        self.shared.wake.notify_all();
        let current = std::thread::current().id();
        for handle in std::mem::take(&mut *unwrap_lock(&self.threads)) {
            // The last handle can drop on a pool thread, which cannot join
            // itself.
            if handle.thread().id() != current {
                let _ = handle.join();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc::sync_channel;

    struct Adder {
        rx: Receiver<Option<usize>>,
        out: Sender<usize>,
        expect: usize,
    }

    impl Worker for Adder {
        fn step(&mut self) -> Step {
            match self.rx.recv().expect("a command was announced") {
                Some(n) => {
                    assert_eq!(n, self.expect, "commands keep their order");
                    self.expect += 1;
                    let _ = self.out.send(n);
                    Step::Done
                }
                None => Step::Stop,
            }
        }
    }

    #[test]
    fn many_workers_on_two_threads_do_every_command_in_order() {
        let pool = TaskPool::start("test", 2).unwrap();
        let mut workers = Vec::new();
        for _ in 0..16 {
            let (tx, rx) = sync_channel(4);
            let (out, seen) = channel();
            let (task, stopped) = Task::new(&pool);
            task.install(Adder { rx, out, expect: 0 });
            workers.push((tx, task, seen, stopped));
        }
        std::thread::scope(|scope| {
            for (tx, task, ..) in &workers {
                scope.spawn(move || {
                    for n in 0..500 {
                        tx.send(Some(n)).unwrap();
                        task.notify();
                    }
                    tx.send(None).unwrap();
                    task.notify();
                });
            }
        });
        for (_, _, seen, stopped) in &workers {
            assert!(stopped.recv().is_err(), "the worker stopped");
            assert_eq!(seen.iter().count(), 500);
        }
    }

    #[test]
    fn a_worker_that_panics_takes_no_thread_with_it() {
        let pool = TaskPool::start("test", 1).unwrap();
        for bad in [true, false] {
            let (tx, rx) = sync_channel(4);
            let (out, seen) = channel();
            let (task, stopped) = Task::new(&pool);
            task.install(Adder { rx, out, expect: 0 });
            tx.send(Some(usize::from(bad))).unwrap();
            task.notify();
            // The worker that panicked may have dropped its end already.
            assert!(tx.send(None).is_ok() || bad);
            task.notify();
            assert!(stopped.recv().is_err());
            assert_eq!(seen.iter().count(), usize::from(!bad));
        }
    }
}
