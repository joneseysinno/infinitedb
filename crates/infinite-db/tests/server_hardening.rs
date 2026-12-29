//! Audit C1: hostile frames, idle sockets, and token auth.
//!
//! A frame's counts must not size an allocation the bytes cannot back, a
//! silent socket must give its slot back, and with `TokenAuth` a connection
//! does nothing before a good `Hello`.

use std::net::SocketAddr;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use infinite_db::claim::Endpoint;
use infinite_db::claim_codec::{ClaimCodecError, decode_claim, encode_claim};
use infinite_db::kind::Role;
use infinite_db::server::codec::{decode_request, decode_response, encode_response, read_payload};
use infinite_db::server::tcp::{read_response_async, write_request_async};
use infinite_db::{
    AccessLevel, ApiError, AuthToken, Claim, InfiniteDb, Kind, NodeId, Request, Response,
    RevisionId, Server, ServerConfig, SpaceGrant, SpaceId, TokenAuth, admin_grants,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::runtime::Runtime;

const TOKEN: &[u8] = b"test-token-for-space-1";

fn member(id: u128, scope: u64) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SpaceId(scope),
        Kind::new("member"),
    )
}

/// Version byte, request tag, then `body`.
fn request(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut bytes = vec![1, tag];
    bytes.extend_from_slice(body);
    bytes
}

fn huge() -> [u8; 4] {
    u32::MAX.to_le_bytes()
}

#[test]
fn a_huge_count_in_a_tiny_request_is_an_error_not_an_abort() {
    // ChartBox: container, then a lane count.
    let mut chart_box = vec![0u8; 16];
    chart_box.extend_from_slice(&huge());
    assert!(decode_request(&request(7, &chart_box)).is_err());

    // Fork: empty name, then a scope count.
    let mut fork = 0u32.to_le_bytes().to_vec();
    fork.extend_from_slice(&huge());
    assert!(decode_request(&request(12, &fork)).is_err());

    // Subscribe: a version-vector count.
    assert!(decode_request(&request(11, &huge())).is_err());

    // Responses: an id count and a claim count.
    assert!(decode_response(&request(3, &huge())).is_err());
    assert!(decode_response(&request(2, &huge())).is_err());
}

#[test]
fn a_claim_with_a_huge_endpoint_count_is_truncated() {
    let mut bytes = encode_claim(&member(1, 1));
    // Version, id, revision, session, scope, kind, directionality.
    let at = 1 + 16 + 16 + 4 + 8 + (4 + "member".len()) + 1;
    bytes[at..at + 4].copy_from_slice(&huge());
    assert_eq!(decode_claim(&bytes), Err(ClaimCodecError::Truncated));
}

#[test]
fn honest_counts_still_decode() {
    let claim = member(1, 1).with_endpoints(vec![
        Endpoint::new(Role::new("a"), NodeId::from_raw(2)),
        Endpoint::new(Role::new("b"), NodeId::from_raw(3)),
    ]);
    assert_eq!(decode_claim(&encode_claim(&claim)).unwrap(), claim);
    let ids = Response::Ids((0..1_000).map(NodeId::from_raw).collect());
    assert_eq!(
        decode_response(&encode_response(&ids).unwrap()).unwrap(),
        ids
    );
}

#[test]
fn a_frame_shorter_than_its_prefix_is_an_eof() {
    let mut bytes = (64u64 * 1024 * 1024).to_le_bytes().to_vec();
    bytes.extend_from_slice(&[1, 0, 0]);
    let err = read_payload(&mut bytes.as_slice()).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::UnexpectedEof);
}

fn serve(config: ServerConfig, grants: Vec<SpaceGrant>) -> (SocketAddr, Arc<InfiniteDb>) {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(InfiniteDb::open(dir.path()).unwrap());
    let (addr_tx, addr_rx) = std::sync::mpsc::channel();
    let server_db = Arc::clone(&db);
    thread::spawn(move || {
        let _dir = dir;
        let runtime = Runtime::new().unwrap();
        runtime.block_on(async {
            let server = Server::bind("127.0.0.1:0".parse().unwrap(), server_db, config, grants)
                .await
                .unwrap();
            addr_tx.send(server.local_addr().unwrap()).unwrap();
            let _ = server.run().await;
        });
    });
    (addr_rx.recv_timeout(Duration::from_secs(5)).unwrap(), db)
}

async fn call(stream: &mut TcpStream, request: Request) -> Response {
    write_request_async(stream, &request).await.unwrap();
    read_response_async(stream).await.unwrap()
}

#[test]
fn a_hostile_frame_closes_one_connection_and_the_server_keeps_serving() {
    let (addr, _db) = serve(ServerConfig::default(), admin_grants(&[1]));
    Runtime::new().unwrap().block_on(async {
        let mut hostile = TcpStream::connect(addr).await.unwrap();
        let mut payload = vec![0u8; 16];
        payload.extend_from_slice(&huge());
        let frame = request(7, &payload);
        hostile
            .write_all(&(frame.len() as u64).to_le_bytes())
            .await
            .unwrap();
        hostile.write_all(&frame).await.unwrap();
        let mut rest = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), hostile.read_to_end(&mut rest))
            .await
            .expect("server closed the hostile socket")
            .ok();

        let mut honest = TcpStream::connect(addr).await.unwrap();
        assert_eq!(call(&mut honest, Request::Ping).await, Response::Pong);
    });
}

#[test]
fn an_idle_connection_is_closed_and_frees_its_slot() {
    let config = ServerConfig {
        max_connections: 1,
        idle_timeout: Some(Duration::from_millis(200)),
        ..ServerConfig::default()
    };
    let (addr, _db) = serve(config, admin_grants(&[1]));
    Runtime::new().unwrap().block_on(async {
        let mut idle = TcpStream::connect(addr).await.unwrap();
        // Half a length prefix, then silence.
        idle.write_all(&[9, 9, 9]).await.unwrap();
        let mut rest = Vec::new();
        // EOF or a reset both mean the server hung up; only a hang fails.
        tokio::time::timeout(Duration::from_secs(5), idle.read_to_end(&mut rest))
            .await
            .expect("server closed the idle socket")
            .ok();

        let mut next = TcpStream::connect(addr).await.unwrap();
        let pong = tokio::time::timeout(Duration::from_secs(5), call(&mut next, Request::Ping))
            .await
            .expect("the freed slot serves a new connection");
        assert_eq!(pong, Response::Pong);
    });
}

fn auth_config() -> ServerConfig {
    let auth = TokenAuth::new()
        .with_token(
            TOKEN,
            vec![SpaceGrant {
                space: SpaceId(1),
                level: AccessLevel::ReadWrite,
            }],
        )
        .unwrap();
    ServerConfig {
        auth: Some(Arc::new(auth)),
        ..ServerConfig::default()
    }
}

#[test]
fn with_token_auth_nothing_runs_before_hello() {
    // The bind grants are ignored once auth is on.
    let (addr, db) = serve(auth_config(), admin_grants(&[1, 2]));
    Runtime::new().unwrap().block_on(async {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        assert_eq!(call(&mut stream, Request::Ping).await, Response::Pong);
        assert_eq!(
            call(&mut stream, Request::Assert(Box::new(member(1, 1)))).await,
            Response::Error(ApiError::Unauthorized)
        );
        assert_eq!(
            call(
                &mut stream,
                Request::Hello {
                    token: AuthToken::new(TOKEN.to_vec())
                }
            )
            .await,
            Response::Welcome
        );
        assert!(matches!(
            call(&mut stream, Request::Assert(Box::new(member(1, 1)))).await,
            Response::Ack { .. }
        ));
        assert_eq!(
            call(&mut stream, Request::Assert(Box::new(member(2, 2)))).await,
            Response::Error(ApiError::Unauthorized)
        );
        assert!(matches!(
            call(&mut stream, Request::Commit).await,
            Response::Committed { .. }
        ));
        assert!(matches!(
            call(
                &mut stream,
                Request::Hello {
                    token: AuthToken::new(TOKEN.to_vec())
                }
            )
            .await,
            Response::Error(ApiError::Rejected(_))
        ));
    });
    assert!(
        db.fetch_latest(NodeId::from_raw(1), infinite_db::ReadView::Live)
            .is_some()
    );
}

#[test]
fn a_wrong_token_is_refused_and_the_connection_closed() {
    let (addr, _db) = serve(auth_config(), Vec::new());
    Runtime::new().unwrap().block_on(async {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        assert_eq!(
            call(
                &mut stream,
                Request::Hello {
                    token: AuthToken::new(b"not-the-right-token".to_vec())
                }
            )
            .await,
            Response::Error(ApiError::Unauthorized)
        );
        write_request_async(&mut stream, &Request::Ping)
            .await
            .unwrap_or(());
        assert!(read_response_async(&mut stream).await.is_err());
    });
}

#[test]
fn hello_without_auth_is_rejected_and_grants_stay_the_bind_grants() {
    let (addr, _db) = serve(ServerConfig::default(), admin_grants(&[1]));
    Runtime::new().unwrap().block_on(async {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        assert!(matches!(
            call(
                &mut stream,
                Request::Hello {
                    token: AuthToken::new(TOKEN.to_vec())
                }
            )
            .await,
            Response::Error(ApiError::Rejected(_))
        ));
        assert!(matches!(
            call(&mut stream, Request::Assert(Box::new(member(1, 1)))).await,
            Response::Ack { .. }
        ));
    });
}

#[test]
fn a_request_does_not_wait_for_a_delayed_acknowledgement() {
    let (addr, _db) = serve(ServerConfig::default(), admin_grants(&[1]));
    Runtime::new().unwrap().block_on(async {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        let started = std::time::Instant::now();
        for id in 0..50 {
            let id = NodeId::from_raw(id);
            assert_eq!(
                call(&mut stream, Request::Fetch { id }).await,
                Response::Claims(Vec::new())
            );
        }
        // Replies sent in two writes took about 44 ms each.
        let took = started.elapsed();
        assert!(took < Duration::from_secs(1), "50 lookups took {took:?}");
    });
}

#[test]
fn silent_connections_do_not_lock_a_client_out() {
    for auth in [false, true] {
        let config = ServerConfig {
            max_connections: 16,
            ..if auth {
                auth_config()
            } else {
                ServerConfig::default()
            }
        };
        let (addr, _db) = serve(config, admin_grants(&[1]));
        Runtime::new().unwrap().block_on(async {
            let mut silent = Vec::new();
            for _ in 0..40 {
                silent.push(TcpStream::connect(addr).await.unwrap());
            }
            let mut honest = TcpStream::connect(addr).await.unwrap();
            let reply = tokio::time::timeout(Duration::from_secs(5), async {
                if auth {
                    let token = AuthToken::new(TOKEN.to_vec());
                    assert_eq!(
                        call(&mut honest, Request::Hello { token }).await,
                        Response::Welcome
                    );
                }
                call(&mut honest, Request::Ping).await
            })
            .await
            .expect("a full server makes room");
            assert_eq!(reply, Response::Pong);
        });
    }
}

/// One company opens far more connections than there are, over and over.
/// Another keeps one open, uses it now and then, and is never cut off.
#[test]
fn a_company_with_many_connections_leaves_the_others_theirs() {
    const OTHER: &[u8] = b"token-of-the-other-company";
    let grant = |space| {
        vec![SpaceGrant {
            space: SpaceId(space),
            level: AccessLevel::ReadWrite,
        }]
    };
    let auth = TokenAuth::new()
        .with_token(TOKEN, grant(1))
        .unwrap()
        .with_token(OTHER, grant(2))
        .unwrap();
    let config = ServerConfig {
        max_connections: 16,
        auth: Some(Arc::new(auth)),
        ..ServerConfig::default()
    };
    let (addr, _db) = serve(config, Vec::new());
    Runtime::new().unwrap().block_on(async {
        let mut quiet = TcpStream::connect(addr).await.unwrap();
        let token = AuthToken::new(OTHER.to_vec());
        assert_eq!(
            call(&mut quiet, Request::Hello { token }).await,
            Response::Welcome
        );
        let mut greedy = Vec::new();
        for _ in 0..100 {
            let mut stream = TcpStream::connect(addr).await.unwrap();
            let token = AuthToken::new(TOKEN.to_vec());
            assert_eq!(
                call(&mut stream, Request::Hello { token }).await,
                Response::Welcome
            );
            greedy.push(stream);
        }
        assert_eq!(call(&mut quiet, Request::Ping).await, Response::Pong);
        let newest = greedy.last_mut().unwrap();
        assert_eq!(call(newest, Request::Ping).await, Response::Pong);
    });
}

/// Without tokens the grants are everyone's who reaches the port.
#[test]
fn a_server_without_tokens_stays_on_its_own_computer() {
    use infinite_db::{TokenAuth, server::MIN_TOKEN_LEN};
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(InfiniteDb::open(dir.path()).unwrap());
    let bind = |addr: &str, auth: Option<TokenAuth>, grants: Vec<SpaceGrant>| {
        let config = ServerConfig {
            auth: auth.map(Arc::new),
            ..ServerConfig::default()
        };
        let bound = Server::bind(addr.parse().unwrap(), Arc::clone(&db), config, grants);
        Runtime::new().unwrap().block_on(bound).map(drop)
    };
    for addr in ["0.0.0.0:0", "[::ffff:0.0.0.0]:0"] {
        let err = bind(addr, None, admin_grants(&[1])).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
    }
    let token = [7u8; MIN_TOKEN_LEN];
    let auth = TokenAuth::new().with_token(token, admin_grants(&[1]));
    bind("0.0.0.0:0", Some(auth.unwrap()), vec![]).unwrap();
    bind("0.0.0.0:0", None, vec![]).unwrap();
    bind("127.0.0.1:0", None, admin_grants(&[1])).unwrap();
}
