//! Server rows of the core ledger. Compiled only with `--features server`.

use std::sync::mpsc;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Duration;

use infinite_db::server::tcp::{read_response_async, write_request_async};
use infinite_db::{
    ApiError, BranchId, Claim, InfiniteDb, Kind, NodeId, Presence, Request, RequestExecutor,
    Response, RevisionId, Server, ServerConfig, Session, SpaceId, SubmitError, admin_grants,
    client_roundtrip,
};
use tempfile::TempDir;
use tokio::net::TcpStream;
use tokio::runtime::Runtime;

fn member(id: u128, byte: u8) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SpaceId(1),
        Kind::new("member"),
    )
    .with_payload(vec![byte])
}

fn test_session() -> Arc<Session> {
    Arc::new(Session::open_at_revision(
        BranchId::MAIN,
        0,
        RevisionId::ZERO,
        admin_grants(&[1]),
    ))
}

fn spawn_server(db: Arc<InfiniteDb>) -> std::net::SocketAddr {
    let (addr_tx, addr_rx) = mpsc::channel();
    let grants = admin_grants(&[1]);
    thread::spawn(move || {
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
    addr_rx.recv_timeout(Duration::from_secs(5)).unwrap()
}

#[test]
fn server_config_defaults() {
    let config = ServerConfig::default();
    assert_eq!(config.max_connections, 128);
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
        Runtime::new()
            .unwrap()
            .block_on(async { exec_a.submit(Request::Ping, test_session()).await.unwrap() })
    });
    arrived.wait();
    let response = Runtime::new().unwrap().block_on(async {
        executor
            .submit(
                Request::Fetch {
                    id: NodeId::from_raw(1),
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
        Runtime::new()
            .unwrap()
            .block_on(async { exec_a.submit(Request::Ping, test_session()).await.unwrap() })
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
                    id: NodeId::from_raw(1),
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
            Runtime::new()
                .unwrap()
                .block_on(async { exec_a.submit(Request::Ping, test_session()).await.unwrap() })
        });
        arrived.wait();
        let exec_fill = Arc::clone(&executor);
        thread::spawn(move || {
            let _ = Runtime::new().unwrap().block_on(async {
                exec_fill
                    .submit(
                        Request::Fetch {
                            id: NodeId::from_raw(2),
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
                        id: NodeId::from_raw(3),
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
fn per_connection_request_order() {
    let runtime = Runtime::new().unwrap();
    runtime.block_on(async {
        let dir = TempDir::new().unwrap();
        let db = Arc::new(InfiniteDb::open(dir.path()).unwrap());
        let executor = RequestExecutor::start(Arc::clone(&db), 1, 8);
        let session = test_session();
        executor
            .submit(
                Request::Assert(Box::new(member(4, 4))),
                Arc::clone(&session),
            )
            .await
            .unwrap();
        let hidden = executor
            .submit(
                Request::Fetch {
                    id: NodeId::from_raw(4),
                },
                Arc::clone(&session),
            )
            .await
            .unwrap();
        assert!(matches!(hidden, Response::Claims(claims) if claims.is_empty()));
        executor
            .submit(Request::Commit, Arc::clone(&session))
            .await
            .unwrap();
        let visible = executor
            .submit(
                Request::Fetch {
                    id: NodeId::from_raw(4),
                },
                session,
            )
            .await
            .unwrap();
        assert!(matches!(visible, Response::Claims(claims) if claims.len() == 1));
    });
}

#[test]
fn tcp_roundtrip_ping() {
    let dir = TempDir::new().unwrap();
    let addr = spawn_server(Arc::new(InfiniteDb::open(dir.path()).unwrap()));
    let response = Runtime::new()
        .unwrap()
        .block_on(client_roundtrip(addr, Request::Ping))
        .unwrap();
    assert!(matches!(response, Response::Pong));
}

#[test]
fn tcp_query_write_roundtrip() {
    let dir = TempDir::new().unwrap();
    let db = Arc::new(InfiniteDb::open(dir.path()).unwrap());
    let addr = spawn_server(Arc::clone(&db));
    Runtime::new().unwrap().block_on(async {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        write_request_async(&mut stream, &Request::Assert(Box::new(member(5, 5))))
            .await
            .unwrap();
        assert!(matches!(
            read_response_async(&mut stream).await.unwrap(),
            Response::Ack { .. }
        ));
        write_request_async(&mut stream, &Request::Commit)
            .await
            .unwrap();
        assert!(matches!(
            read_response_async(&mut stream).await.unwrap(),
            Response::Committed { .. }
        ));
        write_request_async(
            &mut stream,
            &Request::Fetch {
                id: NodeId::from_raw(5),
            },
        )
        .await
        .unwrap();
        assert!(matches!(
            read_response_async(&mut stream).await.unwrap(),
            Response::Claims(claims) if claims.len() == 1
        ));
    });
}

#[test]
fn concurrent_connections_parallel_writes() {
    let dir = TempDir::new().unwrap();
    let db = Arc::new(InfiniteDb::open(dir.path()).unwrap());
    let addr = spawn_server(Arc::clone(&db));
    Runtime::new().unwrap().block_on(async {
        let mut first = TcpStream::connect(addr).await.unwrap();
        let mut second = TcpStream::connect(addr).await.unwrap();
        write_request_async(&mut first, &Request::Assert(Box::new(member(6, 6))))
            .await
            .unwrap();
        write_request_async(&mut second, &Request::Assert(Box::new(member(7, 7))))
            .await
            .unwrap();
        assert!(matches!(
            read_response_async(&mut first).await.unwrap(),
            Response::Ack { .. }
        ));
        assert!(matches!(
            read_response_async(&mut second).await.unwrap(),
            Response::Ack { .. }
        ));
        write_request_async(&mut first, &Request::Commit)
            .await
            .unwrap();
        write_request_async(&mut second, &Request::Commit)
            .await
            .unwrap();
        assert!(matches!(
            read_response_async(&mut first).await.unwrap(),
            Response::Committed { .. }
        ));
        assert!(matches!(
            read_response_async(&mut second).await.unwrap(),
            Response::Committed { .. }
        ));
    });
    assert_eq!(db.inner().query(SpaceId(1)).len(), 2);
}

#[test]
fn server_get_presence_round_trip() {
    let dir = TempDir::new().unwrap();
    let db = Arc::new(InfiniteDb::open(dir.path()).unwrap());
    let addr = spawn_server(Arc::clone(&db));
    Runtime::new().unwrap().block_on(async {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        write_request_async(&mut stream, &Request::Assert(Box::new(member(8, 8))))
            .await
            .unwrap();
        read_response_async(&mut stream).await.unwrap();
        write_request_async(&mut stream, &Request::Commit)
            .await
            .unwrap();
        read_response_async(&mut stream).await.unwrap();
        write_request_async(&mut stream, &Request::SealCut)
            .await
            .unwrap();
        let Response::Cut { token } = read_response_async(&mut stream).await.unwrap() else {
            panic!("seal did not issue a cut");
        };
        write_request_async(
            &mut stream,
            &Request::Presence {
                id: NodeId::from_raw(8),
                token: Some(token),
            },
        )
        .await
        .unwrap();
        let response = read_response_async(&mut stream).await.unwrap();
        assert!(matches!(response, Response::Presence(Presence::Present(_))));
        write_request_async(
            &mut stream,
            &Request::Presence {
                id: NodeId::from_raw(8),
                token: None,
            },
        )
        .await
        .unwrap();
        assert!(matches!(
            read_response_async(&mut stream).await.unwrap(),
            Response::Error(ApiError::CutRequired)
        ));
    });
}
