//! Bounded fork-join (D-R9).
//!
//! Workers pull from a bounded channel. The returned vec is in input order, so
//! a pure map matches the sequential loop (INV-R-FORKJOIN-EQUIV).

use std::sync::Mutex;
use std::sync::mpsc::sync_channel;
use std::thread;

/// A pool sized to the machine, with a queue no deeper than that width.
#[derive(Debug, Clone)]
pub struct DescentPool {
    limit: usize,
}

impl Default for DescentPool {
    fn default() -> Self {
        Self::new()
    }
}

impl DescentPool {
    /// Width is `available_parallelism`, at least one.
    pub fn new() -> Self {
        let limit = thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1)
            .max(1);
        Self { limit }
    }

    /// Width `limit`, at least one.
    pub fn with_limit(limit: usize) -> Self {
        Self {
            limit: limit.max(1),
        }
    }

    /// How many workers the pool will start.
    pub fn limit(&self) -> usize {
        self.limit
    }

    /// Map `items` through `f`. Output index matches input index.
    pub fn map<T, R>(&self, items: Vec<T>, f: impl Fn(T) -> R + Sync) -> Vec<R>
    where
        T: Send,
        R: Send,
    {
        if items.is_empty() {
            return Vec::new();
        }
        if self.limit == 1 || items.len() == 1 {
            return items.into_iter().map(f).collect();
        }
        let n = items.len();
        let workers = self.limit.min(n);
        let jobs: Vec<(usize, T)> = items.into_iter().enumerate().collect();
        let (job_tx, job_rx) = sync_channel::<(usize, T)>(workers);
        let (res_tx, res_rx) = sync_channel::<(usize, R)>(workers);
        let queued = &Mutex::new(job_rx);
        let f = &f;
        thread::scope(|scope| {
            for _ in 0..workers {
                let res_tx = res_tx.clone();
                scope.spawn(move || {
                    loop {
                        let next = queued.lock().expect("pool queue").recv();
                        match next {
                            Ok((index, item)) => {
                                let value = f(item);
                                let _ = res_tx.send((index, value));
                            }
                            Err(_) => break,
                        }
                    }
                });
            }
            drop(res_tx);
            scope.spawn(move || {
                for job in jobs {
                    let _ = job_tx.send(job);
                }
            });
            let mut slots = Vec::with_capacity(n);
            for _ in 0..n {
                slots.push(None);
            }
            for _ in 0..n {
                let (index, value) = res_rx.recv().expect("pool result");
                slots[index] = Some(value);
            }
            slots
                .into_iter()
                .map(|slot| slot.expect("filled"))
                .collect()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pool_matches_a_sequential_map() {
        let items: Vec<u64> = (0..64).collect();
        let sequential: Vec<u64> = items.iter().map(|n| n * n + 3).collect();
        let parallel = DescentPool::with_limit(4).map(items, |n| n * n + 3);
        assert_eq!(parallel, sequential);
    }
}
