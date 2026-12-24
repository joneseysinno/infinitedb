//! Closing a database ends its threads. In a file of its own, because it
//! counts every thread of the process.
#![cfg(target_os = "linux")]

use std::time::{Duration, Instant};

use infinite_db::{EngineRuntime, InfiniteDb, OpenOptions, RuntimeOptions};

fn threads() -> usize {
    std::fs::read_dir("/proc/self/task").unwrap().count()
}

/// The kernel may list a thread for a moment after it was joined.
fn settles_at(expected: usize) -> bool {
    let deadline = Instant::now() + Duration::from_secs(10);
    while threads() > expected {
        if Instant::now() > deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    true
}

#[test]
fn closed_databases_leave_no_threads() {
    let dir = tempfile::tempdir().unwrap();
    let before = threads();

    for _ in 0..5 {
        drop(InfiniteDb::open(dir.path()).unwrap());
    }
    assert!(settles_at(before), "{before} before, {} after", threads());

    let runtime = EngineRuntime::new(RuntimeOptions::default()).unwrap();
    let options = OpenOptions {
        runtime: Some(runtime.clone()),
        ..OpenOptions::default()
    };
    let db = InfiniteDb::open_with(dir.path(), options).unwrap();
    drop(runtime);
    assert!(threads() > before, "the database keeps its runtime");
    drop(db);
    assert!(settles_at(before), "{before} before, {} after", threads());
}
