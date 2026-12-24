//! Work spread over the CPUs while a caller waits for all of it (D-050-87).

use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::lock_audit::unwrap_lock;

/// Threads to use when a caller names no number: one per available CPU.
pub(crate) fn cpus() -> usize {
    std::thread::available_parallelism().map_or(1, |n| n.get())
}

/// `f` of every item, in the items' order, on up to `threads` threads. Each
/// thread takes the next item when it is done with one, so put the largest
/// first where sizes differ much. With one thread or one item this is a plain
/// loop. A panic in `f` goes on in the caller.
pub(crate) fn map<T: Send, R: Send>(
    threads: usize,
    items: Vec<T>,
    f: impl Fn(T) -> R + Sync,
) -> Vec<R> {
    let threads = threads.min(items.len());
    if threads <= 1 {
        return items.into_iter().map(f).collect();
    }
    let items: Vec<Mutex<Option<T>>> = items.into_iter().map(|t| Mutex::new(Some(t))).collect();
    let next = AtomicUsize::new(0);
    let work = || {
        let mut done = Vec::new();
        loop {
            let at = next.fetch_add(1, Ordering::Relaxed);
            let Some(item) = items.get(at) else {
                return done;
            };
            let item = unwrap_lock(item).take().expect("an item is taken once");
            done.push((at, f(item)));
        }
    };
    let mut done = std::thread::scope(|scope| {
        // A thread the system will not give is done without.
        let others: Vec<_> = (1..threads)
            .map_while(|_| {
                let named = std::thread::Builder::new().name("open".into());
                named.spawn_scoped(scope, work).ok()
            })
            .collect();
        let mut done = work();
        for other in others {
            match other.join() {
                Ok(more) => done.extend(more),
                Err(panic) => std::panic::resume_unwind(panic),
            }
        }
        done
    });
    done.sort_unstable_by_key(|(at, _)| *at);
    done.into_iter().map(|(_, out)| out).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn answers_keep_the_items_order() {
        for threads in [0, 1, 3, 100] {
            let out = map(threads, (0..50).collect(), |n: u64| {
                std::thread::sleep(std::time::Duration::from_micros(50 - n));
                n * 2
            });
            assert_eq!(out, (0..50).map(|n| n * 2).collect::<Vec<_>>());
        }
    }

    #[test]
    #[should_panic(expected = "item 7")]
    fn a_panic_reaches_the_caller() {
        map(4, (0..20).collect(), |n: u64| assert_ne!(n, 7, "item 7"));
    }
}
