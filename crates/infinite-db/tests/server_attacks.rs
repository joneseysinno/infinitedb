//! Attacks on the server by someone with a connection, with or without a
//! token of their own (D-050-99). Each one worked, or would have, before it.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::{Arc, Barrier, mpsc};
use std::thread;
use std::time::Duration;

use infinite_db::claim::Endpoint;
use infinite_db::frame::KIND_FRAME;
use infinite_db::frame_codec::encode_definition;
use infinite_db::index_recipe::IndexRecipe;
use infinite_db::kind::Role;
use infinite_db::server::api::handle_request;
use infinite_db::server::codec::{decode_request, encode_request};
use infinite_db::server::tcp::{read_response, write_request};
use infinite_db::{
    AccessLevel, ApiError, AssertionScope, AuthToken, BranchId, Claim, FrameDefinition, FrameId,
    InfiniteDb, Kind, NodeId, ReadView, Request, RequestExecutor, Response, RevisionId, Server,
    ServerConfig, Session, SpaceGrant, SpaceId, TokenAuth, VersionVector,
};

const UNAUTHORIZED: Response = Response::Error(ApiError::Unauthorized);
const TOKEN: &[u8] = b"token-of-company-one";

fn grant(scope: u64, level: AccessLevel) -> Vec<SpaceGrant> {
    vec![SpaceGrant {
        space: SpaceId(scope),
        level,
    }]
}

fn company(scope: u64) -> Session {
    let grants = grant(scope, AccessLevel::ReadWrite);
    Session::open_at_revision(BranchId::MAIN, 0, RevisionId::ZERO, grants)
}

fn note(id: u128, scope: u64, text: &str) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SpaceId(scope),
        Kind::new("note"),
    )
    .with_payload(text.as_bytes().to_vec())
}

fn assert(claim: Claim) -> Request {
    Request::Assert(Box::new(claim))
}

fn open() -> (tempfile::TempDir, InfiniteDb) {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    (dir, db)
}

fn save(db: &InfiniteDb, who: &Session, claim: Claim) {
    let said = handle_request(db, who, assert(claim));
    assert!(matches!(said, Response::Ack { .. }), "{said:?}");
    let said = handle_request(db, who, Request::Commit);
    assert!(matches!(said, Response::Committed { .. }), "{said:?}");
}

/// A frame says whose testimony it takes. One company's frame that names
/// the other's scope must not hand it over.
#[test]
fn a_frame_does_not_open_another_companys_scope() {
    let (_dir, db) = open();
    let (one, two) = (company(1), company(2));
    save(&db, &two, note(22, 2, "their pay rates"));
    let frame = FrameDefinition {
        id: FrameId(9),
        name: "mine, honestly".into(),
        assertion_scope: AssertionScope::Spaces(vec![SpaceId(1), SpaceId(2)]),
        judgment_overlay: Vec::new(),
        default_as_of: None,
    };
    let claim = note(11, 1, "").with_payload(encode_definition(&frame));
    let claim = Claim::new(
        claim.id(),
        claim.revision(),
        claim.scope(),
        Kind::new(KIND_FRAME),
    )
    .with_payload(claim.payload().to_vec());
    save(&db, &one, claim);
    save(&db, &one, note(12, 1, "mine"));
    let Response::Cut { token } = handle_request(&db, &one, Request::SealCut) else {
        panic!("no cut");
    };
    let said = handle_request(
        &db,
        &one,
        Request::IterateKind {
            frame: FrameId(9),
            scope: SpaceId(1),
            kind: Kind::new("note"),
            token: Some(token),
        },
    );
    let Response::Claims(claims) = said else {
        panic!("{said:?}");
    };
    let ids: Vec<u128> = claims.iter().map(|claim| claim.id().raw()).collect();
    assert_eq!(ids, [12]);
}

/// Both companies queue a claim under one new id, and then both commit.
#[test]
fn an_id_is_not_taken_over_between_its_claim_and_its_commit() {
    let (_dir, db) = open();
    let (one, two) = (company(1), company(2));
    let id = NodeId::from_raw(7);
    let said = handle_request(&db, &one, assert(note(7, 1, "ours")));
    assert!(matches!(said, Response::Ack { .. }));
    assert_eq!(
        handle_request(&db, &two, assert(note(7, 2, "taken"))),
        UNAUTHORIZED
    );
    // Two connections of one company may share an id, as before.
    let again = company(1);
    save(&db, &again, note(7, 1, "ours too"));
    handle_request(&db, &one, Request::Commit);
    assert_eq!(
        handle_request(&db, &two, assert(note(7, 2, "taken"))),
        UNAUTHORIZED
    );
    let latest = db.fetch_latest(id, ReadView::Live).unwrap();
    assert_eq!(latest.scope(), SpaceId(1));

    // An id whose claim was never committed is free again.
    let gone = company(1);
    handle_request(&db, &gone, assert(note(8, 1, "never mind")));
    assert_eq!(
        handle_request(&db, &two, assert(note(8, 2, "x"))),
        UNAUTHORIZED
    );
    drop(gone);
    save(&db, &two, note(8, 2, "x"));
}

#[test]
fn many_racing_companies_leave_each_id_with_its_first_owner() {
    let (_dir, db) = open();
    const IDS: u128 = 300;
    let start = Barrier::new(4);
    thread::scope(|scope| {
        for company_id in 1..=4 {
            let (db, start) = (&db, &start);
            scope.spawn(move || {
                let me = company(company_id);
                start.wait();
                for id in 0..IDS {
                    let said = handle_request(db, &me, assert(note(id, company_id, "me")));
                    if matches!(said, Response::Ack { .. }) {
                        handle_request(db, &me, Request::Commit);
                    }
                }
            });
        }
    });
    for id in 0..IDS {
        let mut owners: Vec<u64> = db
            .fetch(NodeId::from_raw(id), ReadView::Live)
            .iter()
            .map(|claim| claim.scope().0)
            .collect();
        owners.dedup();
        assert_eq!(owners.len(), 1, "id {id} was written by {owners:?}");
    }
}

/// An index recipe is for the whole database. One company's could switch
/// off the lookups of the others.
#[test]
fn an_ordinary_writer_does_not_choose_everybodys_indexes() {
    let (_dir, db) = open();
    let recipe = Claim::new(
        NodeId::from_raw(1),
        RevisionId::ZERO,
        SpaceId(1),
        Kind::new(infinite_db::index_recipe::KIND_INDEX_RECIPE),
    )
    .with_payload(IndexRecipe::new().encode());
    let kinds = [
        infinite_db::index_recipe::KIND_INDEX_RECIPE,
        "idb:index_recipe",
    ];
    for kind in kinds {
        let recipe = Claim::new(
            recipe.id(),
            recipe.revision(),
            recipe.scope(),
            Kind::new(kind),
        )
        .with_payload(recipe.payload().to_vec());
        let said = handle_request(&db, &company(1), assert(recipe));
        assert!(matches!(said, Response::Error(_)), "{kind}: {said:?}");
    }
    let link =
        note(5, 2, "").with_endpoints(vec![Endpoint::new(Role::new("a"), NodeId::from_raw(50))]);
    let two = company(2);
    save(&db, &two, link);
    db.wait_indexes().unwrap();
    let incident = Request::Incident {
        node: NodeId::from_raw(50),
        polarity: None,
        kind: Some(Kind::new("note")),
    };
    assert_eq!(
        handle_request(&db, &two, incident),
        Response::Ids(vec![NodeId::from_raw(5)])
    );
}

/// A request that finds a bug costs its sender an error, not the server a
/// thread.
#[test]
fn a_request_that_panics_does_not_stop_the_server() {
    let (_dir, db) = open();
    let handler = |_: &InfiniteDb, _: &Session, request: Request| match request {
        Request::Ping => Response::Pong,
        _ => panic!("a bug"),
    };
    let executor = RequestExecutor::start_with_handler(Arc::new(db), handler, 2, 16);
    let session = Arc::new(company(1));
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        for _ in 0..5 {
            let said = executor.submit(Request::Commit, Arc::clone(&session)).await;
            assert!(matches!(said, Ok(Response::Error(ApiError::Internal(_)))));
        }
        let ping = executor.submit(Request::Ping, session);
        let said = tokio::time::timeout(Duration::from_secs(5), ping).await;
        assert_eq!(said.expect("a thread is left").unwrap(), Response::Pong);
    });
}

fn serve(config: ServerConfig) -> (SocketAddr, Arc<InfiniteDb>, tempfile::TempDir) {
    let (dir, db) = open();
    let db = Arc::new(db);
    let (tx, rx) = mpsc::channel();
    let served = Arc::clone(&db);
    thread::spawn(move || {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let at = "127.0.0.1:0".parse().unwrap();
            let server = Server::bind(at, served, config, Vec::new()).await.unwrap();
            tx.send(server.local_addr().unwrap()).unwrap();
            let _ = server.run().await;
        });
    });
    (rx.recv().unwrap(), db, dir)
}

fn with_token() -> ServerConfig {
    let auth = TokenAuth::new()
        .with_token(TOKEN, grant(1, AccessLevel::ReadWrite))
        .unwrap();
    ServerConfig {
        auth: Some(Arc::new(auth)),
        ..ServerConfig::default()
    }
}

fn connect(addr: SocketAddr) -> TcpStream {
    let stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(20)))
        .unwrap();
    stream
}

fn ask(stream: &mut TcpStream, request: Request) -> std::io::Result<Response> {
    write_request(stream, &request)?;
    read_response(stream)
}

fn hello(addr: SocketAddr) -> TcpStream {
    let mut stream = connect(addr);
    let token = AuthToken::new(TOKEN.to_vec());
    let said = ask(&mut stream, Request::Hello { token }).unwrap();
    assert_eq!(said, Response::Welcome);
    stream
}

/// Without a token, 128 connections could each make the server hold 64 MiB.
#[test]
fn a_stranger_cannot_make_the_server_hold_a_large_request() {
    let (addr, ..) = serve(with_token());
    let mut stream = connect(addr);
    let len = 32u64 << 20;
    stream.write_all(&len.to_le_bytes()).unwrap();
    // Closed at the length: nothing more has to arrive for that.
    let mut byte = [0];
    let said = stream.read(&mut byte);
    let timed_out = |err: &std::io::Error| {
        use std::io::ErrorKind::{TimedOut, WouldBlock};
        matches!(err.kind(), TimedOut | WouldBlock)
    };
    match said {
        Ok(read) => assert_eq!(read, 0),
        Err(err) => assert!(!timed_out(&err), "the server waits for all of it"),
    }
    // With a token it is welcome.
    let mut stream = hello(addr);
    let big = note(1, 1, "").with_payload(vec![7; len as usize]);
    assert!(matches!(
        ask(&mut stream, assert(big)).unwrap(),
        Response::Ack { .. }
    ));
}

/// Claims that are never committed stay in memory.
#[test]
fn one_connection_cannot_queue_claims_without_end() {
    let config = ServerConfig {
        max_uncommitted_bytes: 1 << 20,
        ..with_token()
    };
    let (addr, db, _dir) = serve(config);
    let mut stream = hello(addr);
    let mut queued = 0;
    let refused = loop {
        let claim = note(queued, 1, "").with_payload(vec![1; 100_000]);
        match ask(&mut stream, assert(claim)).unwrap() {
            Response::Ack { .. } => queued += 1,
            other => break other,
        }
        assert!(queued < 100, "10 MB queued");
    };
    assert!(matches!(refused, Response::Error(ApiError::Rejected(_))));
    // What was taken is not lost, and there is room again afterwards.
    let said = ask(&mut stream, Request::Commit).unwrap();
    assert!(matches!(said, Response::Committed { .. }));
    for id in 0..queued {
        assert!(
            db.fetch_latest(NodeId::from_raw(id), ReadView::Live)
                .is_some()
        );
    }
    let more = note(queued, 1, "").with_payload(vec![1; 100_000]);
    let said = ask(&mut stream, assert(more)).unwrap();
    assert!(matches!(said, Response::Ack { .. }));
}

/// Every cut keeps the ledger as it was from being freed.
#[test]
fn one_connection_cannot_hoard_cuts() {
    let (_dir, db) = open();
    let one = company(1);
    save(&db, &one, note(1, 1, "x"));
    let mut tokens = Vec::new();
    for _ in 0..500 {
        let Response::Cut { token } = handle_request(&db, &one, Request::SealCut) else {
            panic!("no cut");
        };
        tokens.push(token);
    }
    let held = tokens.iter().filter(|token| one.cut(**token).is_some());
    assert!(held.count() <= 64);
    assert!(one.cut(*tokens.last().unwrap()).is_some());
}

/// An answer over the frame limit ended the connection without a word, every
/// time it was asked for.
#[test]
fn an_answer_that_is_too_large_is_cut_short_or_refused() {
    let (addr, db, _dir) = serve(with_token());
    let session = db.open_session().unwrap();
    for id in 0..10 {
        let claim = note(id, 1, "").with_payload(vec![id as u8; 8 << 20]);
        db.assert_claim(&session, claim).unwrap();
        db.commit(&session).unwrap();
    }
    for _ in 0..10 {
        let claim = note(99, 1, "").with_payload(vec![9; 8 << 20]);
        db.assert_claim(&session, claim).unwrap();
        db.commit(&session).unwrap();
    }
    let mut stream = hello(addr);
    // 160 MB of history. A feed comes in parts, and none is missing.
    let mut cursor = VersionVector::default();
    let mut got = Vec::new();
    loop {
        let subscribe = Request::Subscribe {
            cursor: cursor.clone(),
            limit: 0,
        };
        let Response::Feed(claims) = ask(&mut stream, subscribe).unwrap() else {
            panic!("no feed");
        };
        if claims.is_empty() {
            break;
        }
        for claim in claims {
            cursor.raise(claim.session(), claim.revision());
            got.push(claim.id().raw());
        }
    }
    got.sort_unstable();
    let mut wanted: Vec<u128> = (0..10).collect();
    wanted.extend([99; 10]);
    assert_eq!(got, wanted);
    let id = NodeId::from_raw(99);
    let said = ask(&mut stream, Request::Fetch { id }).unwrap();
    assert!(matches!(said, Response::Error(ApiError::Rejected(_))));
    assert_eq!(ask(&mut stream, Request::Ping).unwrap(), Response::Pong);
}

/// Change, cut and grow good requests at random. The seed is fixed.
#[test]
fn garbage_requests_are_errors() {
    let (_dir, db) = open();
    let one = company(1);
    save(&db, &one, note(1, 1, "x"));
    let good: Vec<Vec<u8>> = [
        assert(note(2, 1, "hello")),
        assert(
            note(3, 1, "end")
                .with_endpoints(vec![Endpoint::new(Role::new("a"), NodeId::from_raw(1))]),
        ),
        Request::Tombstone {
            id: NodeId::from_raw(1),
            scope: SpaceId(1),
            kind: Kind::new("note"),
        },
        Request::Commit,
        Request::ChartBox {
            container: NodeId::from_raw(1),
            lanes: Vec::new(),
        },
        Request::Subscribe {
            cursor: VersionVector::default(),
            limit: 3,
        },
        Request::Fork {
            name: "draft".into(),
            scopes: vec![SpaceId(1)],
        },
    ]
    .iter()
    .map(|request| encode_request(request).unwrap())
    .collect();
    let mut state = 0x1234_5678_9abc_def1u64;
    let mut random = move |below: usize| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state % below as u64) as usize
    };
    let mut understood = 0;
    for _ in 0..60_000 {
        let mut bytes = good[random(good.len())].clone();
        for _ in 0..1 + random(4) {
            let at = random(bytes.len());
            match random(4) {
                0 => bytes[at] ^= 1 << random(8),
                1 => bytes[at] = random(256) as u8,
                2 => bytes.truncate(at.max(1)),
                _ => bytes.insert(at, random(256) as u8),
            }
        }
        if let Ok(request) = decode_request(&bytes) {
            // Forks are kept for good, so not thousands of them.
            if !matches!(request, Request::Fork { .. }) || understood % 50 == 0 {
                handle_request(&db, &one, request);
            }
            understood += 1;
        }
    }
    assert!(understood > 1_000, "{understood}");
    let stranger = company(2);
    let id = NodeId::from_raw(1);
    let said = handle_request(&db, &stranger, Request::Fetch { id });
    assert_eq!(said, Response::Claims(Vec::new()));
}
