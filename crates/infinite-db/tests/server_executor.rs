//! Request executor: off-runtime dispatch. The handler blocks; the tokio
//! worker must still be able to submit.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Duration;

use infinite_db::{
    BranchId, InfiniteDb, Request, RequestExecutor, Response, RevisionId, Server, ServerConfig,
    Session, SubmitError, admin_grants, client_roundtrip,
};
use tempfile::TempDir;
use tokio::runtime::Runtime;

fn test_session() -> Arc<Session> {
    Arc::new(Session::open_at_revision(
        BranchId::MAIN,
        0,
        RevisionId::ZERO,
        admin_grants(&[1]),
    ))
}

#[test]
fn server_config_defaults() {
    let config = ServerConfig::default();
    assert!(config.request_queue_capacity >= config.max_connections);
    assert!(config.executor_threads >= 1);
    assert_eq!(config.default_branch, BranchId::MAIN);
}

#[test]
fn submit_returns_handler_response() {
    let runtime = Runtime::new().unwrap();
    runtime.block_on(async {
        let dir = TempDir::new().unwrap();
        let db = Arc::new(InfiniteDb::open(dir.path()).unwrap());
        let executor = RequestExecutor::start(Arc::clone(&db), 2, 8);
        let response = executor
            .submit(Request::Ping, test_session())
            .await
            .unwrap();
        assert!(matches!(response, Response::Pong));
    });
}

#[test]
fn submit_runs_concurrently_not_serial_on_blocked_job() {
    let arrived = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));
    let arrived_worker = Arc::clone(&arrived);
    let release_worker = Arc::clone(&release);
    let dir = TempDir::new().unwrap();
    let db = Arc::new(InfiniteDb::open(dir.path()).unwrap());
    let executor = Arc::new(RequestExecutor::start_with_handler(
        db,
        move |_db, _session, request| {
            if matches!(request, Request::Ping) {
                arrived_worker.wait();
                release_worker.wait();
            }
            Response::Pong
        },
        2,
        8,
    ));
    let exec_a = Arc::clone(&executor);
    let blocked = thread::spawn(move || {
        let runtime = Runtime::new().unwrap();
        runtime.block_on(async { exec_a.submit(Request::Ping, test_session()).await.unwrap() })
    });
    arrived.wait();
    let response = Runtime::new().unwrap().block_on(async {
        executor
            .submit(
                Request::Fetch {
                    id: infinite_db::NodeId::from_raw(1),
                },
                test_session(),
            )
            .await
            .unwrap()
    });
    assert!(matches!(response, Response::Pong));
    release.wait();
    blocked.join().unwrap();
}

#[test]
fn no_head_of_line_blocking_on_single_tokio_worker() {
    let arrived = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));
    let arrived_worker = Arc::clone(&arrived);
    let release_worker = Arc::clone(&release);
    let dir = TempDir::new().unwrap();
    let db = Arc::new(InfiniteDb::open(dir.path()).unwrap());
    let executor = Arc::new(RequestExecutor::start_with_handler(
        db,
        move |_db, _session, request| {
            if matches!(request, Request::Ping) {
                arrived_worker.wait();
                release_worker.wait();
            }
            Response::Pong
        },
        2,
        8,
    ));
    let exec_a = Arc::clone(&executor);
    let blocked = thread::spawn(move || {
        let runtime = Runtime::new().unwrap();
        runtime.block_on(async { exec_a.submit(Request::Ping, test_session()).await.unwrap() })
    });
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        arrived.wait();
        let response = executor
            .submit(
                Request::Fetch {
                    id: infinite_db::NodeId::from_raw(1),
                },
                test_session(),
            )
            .await
            .unwrap();
        assert!(matches!(response, Response::Pong));
        release.wait();
    });
    blocked.join().unwrap();
}

#[test]
fn shutdown_joins_cleanly() {
    let dir = TempDir::new().unwrap();
    let db = Arc::new(InfiniteDb::open(dir.path()).unwrap());
    let (done_tx, done_rx) = mpsc::channel();
    let handle = thread::spawn(move || {
        let _executor = RequestExecutor::start(db, 2, 4);
        done_tx.send(()).unwrap();
    });
    done_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    handle.join().unwrap();
}

#[test]
fn queue_full_sheds_to_busy() {
    let runtime = Runtime::new().unwrap();
    runtime.block_on(async {
        let arrived = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        let arrived_worker = Arc::clone(&arrived);
        let release_worker = Arc::clone(&release);
        let dir = TempDir::new().unwrap();
        let db = Arc::new(InfiniteDb::open(dir.path()).unwrap());
        let executor = Arc::new(RequestExecutor::start_with_handler(
            db,
            move |_db, _session, request| {
                if matches!(request, Request::Ping) {
                    arrived_worker.wait();
                    release_worker.wait();
                }
                Response::Pong
            },
            1,
            1,
        ));
        let exec_a = Arc::clone(&executor);
        let blocked = thread::spawn(move || {
            let runtime = Runtime::new().unwrap();
            runtime.block_on(async { exec_a.submit(Request::Ping, test_session()).await.unwrap() })
        });
        arrived.wait();
        let exec_fill = Arc::clone(&executor);
        thread::spawn(move || {
            let runtime = Runtime::new().unwrap();
            let _ = runtime.block_on(async {
                exec_fill
                    .submit(
                        Request::Fetch {
                            id: infinite_db::NodeId::from_raw(2),
                        },
                        test_session(),
                    )
                    .await
            });
        });
        thread::sleep(Duration::from_millis(50));
        assert!(matches!(
            executor
                .submit(
                    Request::Fetch {
                        id: infinite_db::NodeId::from_raw(3),
                    },
                    test_session(),
                )
                .await,
            Err(SubmitError::Busy)
        ));
        release.wait();
        blocked.join().unwrap();
    });
}

#[test]
fn tcp_ping_roundtrip() {
    let dir = TempDir::new().unwrap();
    let db = Arc::new(InfiniteDb::open(dir.path()).unwrap());
    let (addr_tx, addr_rx) = mpsc::channel();
    let grants = admin_grants(&[1]);
    let _server = thread::spawn(move || {
        let runtime = Runtime::new().unwrap();
        runtime.block_on(async {
            let server = Server::bind(
                "127.0.0.1:0".parse().unwrap(),
                db,
                ServerConfig::default(),
                grants,
            )
            .await
            .unwrap();
            addr_tx.send(server.local_addr().unwrap()).unwrap();
            let _ = server.run().await;
        });
    });
    let addr = addr_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    let runtime = Runtime::new().unwrap();
    let response = runtime
        .block_on(client_roundtrip(addr, Request::Ping))
        .unwrap();
    assert!(matches!(response, Response::Pong));
}

/// A handler that waits on `Commit` until released and notes what it ran.
type Log = Arc<std::sync::Mutex<Vec<u128>>>;

fn gated(
    threads: usize,
) -> (
    Arc<RequestExecutor>,
    mpsc::Receiver<()>,
    Arc<AtomicBool>,
    Log,
) {
    let dir = TempDir::new().unwrap();
    let db = Arc::new(InfiniteDb::open(dir.path()).unwrap());
    let (began_tx, began) = mpsc::channel();
    let release = Arc::new(AtomicBool::new(false));
    let log = Log::default();
    let (gate, seen) = (Arc::clone(&release), Arc::clone(&log));
    let handler = move |_: &InfiniteDb, _: &Session, request: Request| {
        match request {
            Request::Commit => {
                began_tx.send(()).unwrap();
                while !gate.load(Ordering::SeqCst) {
                    thread::sleep(Duration::from_millis(1));
                }
            }
            Request::Fetch { id } => seen.lock().unwrap().push(id.raw()),
            _ => {}
        }
        Response::Pong
    };
    let executor = Arc::new(RequestExecutor::start_with_handler(
        db, handler, threads, 64,
    ));
    (executor, began, release, log)
}

/// Queue `request` now, and answer it on the runtime's own time.
fn queue(
    runtime: &Runtime,
    executor: &Arc<RequestExecutor>,
    session: &Arc<Session>,
    request: Request,
) -> tokio::task::JoinHandle<Result<Response, SubmitError>> {
    let (executor, session) = (Arc::clone(executor), Arc::clone(session));
    let task = runtime.spawn(async move { executor.submit(request, session).await });
    // Keep the order in which the test queued them.
    thread::sleep(Duration::from_millis(5));
    task
}

fn fetch(id: u128) -> Request {
    Request::Fetch {
        id: infinite_db::NodeId::from_raw(id),
    }
}

#[test]
fn a_busy_connection_delays_another_by_one_turn() {
    let runtime = Runtime::new().unwrap();
    let (executor, began, release, log) = gated(1);
    let (busy, quiet) = (test_session(), test_session());
    let mut tasks = vec![queue(&runtime, &executor, &busy, Request::Commit)];
    began.recv_timeout(Duration::from_secs(5)).unwrap();
    for n in 0..20 {
        tasks.push(queue(&runtime, &executor, &busy, fetch(n)));
    }
    tasks.push(queue(&runtime, &executor, &quiet, fetch(99)));
    release.store(true, Ordering::SeqCst);
    for task in tasks {
        runtime.block_on(task).unwrap().unwrap();
    }
    let ran = log.lock().unwrap().clone();
    assert_eq!(ran.iter().position(|id| *id == 99), Some(1), "{ran:?}");
    // The busy one's own requests keep their order.
    assert!(ran.iter().filter(|id| **id != 99).is_sorted());
}

#[test]
fn saves_leave_a_thread_for_lookups() {
    let runtime = Runtime::new().unwrap();
    let (executor, began, release, log) = gated(3);
    let mut commits = Vec::new();
    for _ in 0..5 {
        commits.push(queue(&runtime, &executor, &test_session(), Request::Commit));
    }
    for _ in 0..2 {
        began.recv_timeout(Duration::from_secs(5)).unwrap();
    }
    let lookup = queue(&runtime, &executor, &test_session(), fetch(1));
    runtime
        .block_on(async { tokio::time::timeout(Duration::from_secs(5), lookup).await })
        .expect("a lookup runs while saves wait")
        .unwrap()
        .unwrap();
    assert_eq!(*log.lock().unwrap(), vec![1]);
    // The third commit has a thread to run on and still waits its turn.
    assert!(began.try_recv().is_err());
    release.store(true, Ordering::SeqCst);
    for commit in commits {
        runtime.block_on(commit).unwrap().unwrap();
    }
}
