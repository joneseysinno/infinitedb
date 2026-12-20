//! Every wire request round-trips, and the non-monotone ones refuse a missing
//! or foreign cut token. The feed over the wire has no gaps.

use std::sync::Arc;
use std::thread;
use std::time::Duration;

use infinite_db::kind::Polarity;
use infinite_db::merge::MergeStrategy;
use infinite_db::server::codec::{
    decode_request, decode_response, encode_request, encode_response,
};
use infinite_db::server::tcp::{read_response_async, write_request_async};
use infinite_db::{
    AccessLevel, ApiError, BranchId, Claim, InfiniteDb, Kind, NodeId, Request, Response,
    RevisionId, Server, ServerConfig, Session, SpaceGrant, SpaceId, VersionVector, admin_grants,
    client_roundtrip,
};
use infinite_db_vkey::VectorKey;
use infinite_db_vkey::key::Lane;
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

fn admin() -> Session {
    Session::open_at_revision(BranchId::MAIN, 0, RevisionId::ZERO, admin_grants(&[1]))
}

fn samples() -> Vec<Request> {
    let mut cursor = VersionVector::default();
    cursor
        .0
        .insert(infinite_db::SessionId(1), RevisionId::legacy(4));
    vec![
        Request::Ping,
        Request::Assert(Box::new(member(3, 9))),
        Request::Tombstone {
            id: NodeId::from_raw(3),
            scope: SpaceId(1),
            kind: Kind::new("member"),
        },
        Request::Commit,
        Request::Fetch {
            id: NodeId::from_raw(3),
        },
        Request::Incident {
            node: NodeId::from_raw(1),
            polarity: Some(Polarity::Tail),
            kind: None,
        },
        Request::ChartCell {
            container: NodeId::from_raw(1),
            cell: VectorKey::new(vec![Lane::from_bools(&[true, false], true)]),
        },
        Request::ChartBox {
            container: NodeId::from_raw(1),
            lanes: vec![infinite_db::server::api::WireSpan {
                lo_bits: 0,
                hi_bits: 1,
                len_bits: 1,
            }],
        },
        Request::Presence {
            id: NodeId::from_raw(3),
            token: None,
        },
        Request::Presence {
            id: NodeId::from_raw(3),
            token: Some(7),
        },
        Request::IterateKind {
            frame: infinite_db::FrameId(1),
            scope: SpaceId(1),
            kind: Kind::new("member"),
            token: Some(7),
        },
        Request::SealCut,
        Request::Subscribe { cursor, limit: 1 },
        Request::Fork {
            name: "side".into(),
            scopes: vec![SpaceId(1)],
        },
        Request::Merge {
            branch: BranchId(2),
            strategy: MergeStrategy::PreferTarget,
        },
        Request::Hello {
            token: infinite_db::AuthToken::new(b"a-token-of-16-bytes".to_vec()),
        },
    ]
}

#[test]
fn every_request_and_error_roundtrips() {
    for request in samples() {
        let bytes = encode_request(&request).unwrap();
        assert_eq!(decode_request(&bytes).unwrap(), request);
    }
    let responses = [
        Response::Pong,
        Response::Ack {
            revision: RevisionId::legacy(3),
        },
        Response::Claims(vec![member(3, 9)]),
        Response::Ids(vec![NodeId::from_raw(3)]),
        Response::Presence(infinite_db::Presence::Silent),
        Response::Presence(infinite_db::Presence::Empty(Box::new(
            member(4, 0)
                .with_payload(Vec::new())
                .with_payload_state(infinite_db::claim::PayloadState::Pending),
        ))),
        Response::Presence(infinite_db::Presence::Denied(Box::new(
            member(5, 1).with_denied(true),
        ))),
        Response::Cut { token: 11 },
        Response::Feed(vec![member(3, 9)]),
        Response::Committed {
            last: RevisionId::legacy(3),
        },
        Response::Forked(BranchId(2)),
        Response::Merged { applied: 0 },
        Response::Welcome,
        Response::Error(ApiError::CutRequired),
        Response::Error(ApiError::InvalidCut),
        Response::Error(ApiError::Unauthorized),
        Response::Error(ApiError::BehindRetention),
        Response::Error(ApiError::Busy { retry_hint_ms: 100 }),
        Response::Error(ApiError::Rejected("no".into())),
        Response::Error(ApiError::Internal("down".into())),
    ];
    for response in responses {
        let bytes = encode_response(&response).unwrap();
        assert_eq!(decode_response(&bytes).unwrap(), response);
    }
    assert!(decode_request(&[2, 0]).is_err());
}

#[test]
fn a_non_monotone_request_without_a_token_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    let session = admin();
    let missing = infinite_db::server::api::handle_request(
        &db,
        &session,
        Request::Presence {
            id: NodeId::from_raw(1),
            token: None,
        },
    );
    assert!(matches!(missing, Response::Error(ApiError::CutRequired)));
    let foreign =
        Session::open_at_revision(BranchId::MAIN, 0, RevisionId::ZERO, admin_grants(&[1]));
    let token = session.issue_cut(infinite_db::SealedCut::at_ceiling(RevisionId::legacy(1)));
    let stolen = infinite_db::server::api::handle_request(
        &db,
        &foreign,
        Request::Presence {
            id: NodeId::from_raw(1),
            token: Some(token),
        },
    );
    assert!(matches!(stolen, Response::Error(ApiError::InvalidCut)));
    let frame = infinite_db::server::api::handle_request(
        &db,
        &session,
        Request::IterateKind {
            frame: infinite_db::FrameId(1),
            scope: SpaceId(1),
            kind: Kind::new("member"),
            token: None,
        },
    );
    assert!(matches!(frame, Response::Error(ApiError::CutRequired)));
}

#[test]
fn the_live_requests_run_and_the_feed_has_no_gaps() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    let session = admin();
    let assert = infinite_db::server::api::handle_request(
        &db,
        &session,
        Request::Assert(Box::new(member(5, 1))),
    );
    assert!(matches!(assert, Response::Ack { .. }));
    assert!(matches!(
        db.fetch(NodeId::from_raw(5), infinite_db::ReadView::Live)
            .len(),
        0
    ));
    let committed = infinite_db::server::api::handle_request(&db, &session, Request::Commit);
    assert!(matches!(committed, Response::Committed { .. }));
    match infinite_db::server::api::handle_request(
        &db,
        &session,
        Request::Fetch {
            id: NodeId::from_raw(5),
        },
    ) {
        Response::Claims(claims) => assert_eq!(claims.len(), 1),
        other => panic!("fetch returned {other:?}"),
    }
    let other = db.open_session().unwrap();
    db.assert_claim(&other, member(6, 2)).unwrap();
    db.commit(&other).unwrap();

    let full = match infinite_db::server::api::handle_request(
        &db,
        &session,
        Request::Subscribe {
            cursor: VersionVector::default(),
            limit: 0,
        },
    ) {
        Response::Feed(claims) => claims,
        other => panic!("feed returned {other:?}"),
    };
    let mut cursor = VersionVector::default();
    let mut got = Vec::new();
    loop {
        match infinite_db::server::api::handle_request(
            &db,
            &session,
            Request::Subscribe {
                cursor: cursor.clone(),
                limit: 1,
            },
        ) {
            Response::Feed(chunk) if chunk.is_empty() => break,
            Response::Feed(chunk) => {
                assert_eq!(chunk.len(), 1);
                let claim = &chunk[0];
                cursor.0.insert(claim.session(), claim.revision());
                got.push(claim.clone());
            }
            other => panic!("feed returned {other:?}"),
        }
    }
    assert_eq!(got, full);
    assert_eq!(full.len(), 2);

    let cut = infinite_db::server::api::handle_request(&db, &session, Request::SealCut);
    let Response::Cut { token } = cut else {
        panic!("seal returned {cut:?}");
    };
    assert!(matches!(
        infinite_db::server::api::handle_request(
            &db,
            &session,
            Request::Presence {
                id: NodeId::from_raw(5),
                token: Some(token),
            },
        ),
        Response::Presence(infinite_db::Presence::Present(_))
    ));
    let iterated = infinite_db::server::api::handle_request(
        &db,
        &session,
        Request::IterateKind {
            frame: infinite_db::FrameId(4),
            scope: SpaceId(1),
            kind: Kind::new("member"),
            token: Some(token),
        },
    );
    assert!(matches!(iterated, Response::Error(ApiError::Rejected(_))));
    assert!(matches!(
        infinite_db::server::api::handle_request(
            &db,
            &session,
            Request::Incident {
                node: NodeId::from_raw(1),
                polarity: None,
                kind: None,
            },
        ),
        Response::Ids(_)
    ));
    assert!(matches!(
        infinite_db::server::api::handle_request(
            &db,
            &session,
            Request::ChartCell {
                container: NodeId::from_raw(1),
                cell: VectorKey::new(vec![Lane::from_bools(&[true], false)]),
            },
        ),
        Response::Ids(_)
    ));
    assert!(matches!(
        infinite_db::server::api::handle_request(
            &db,
            &session,
            Request::ChartBox {
                container: NodeId::from_raw(1),
                lanes: vec![],
            },
        ),
        Response::Ids(_)
    ));
    let forked = infinite_db::server::api::handle_request(
        &db,
        &session,
        Request::Fork {
            name: "side".into(),
            scopes: vec![SpaceId(1)],
        },
    );
    let Response::Forked(branch) = forked else {
        panic!("fork returned {forked:?}");
    };
    assert!(matches!(
        infinite_db::server::api::handle_request(
            &db,
            &session,
            Request::Merge {
                branch,
                strategy: MergeStrategy::PreferTarget,
            },
        ),
        Response::Merged { .. }
    ));
    let tombstone = infinite_db::server::api::handle_request(
        &db,
        &session,
        Request::Tombstone {
            id: NodeId::from_raw(6),
            scope: SpaceId(1),
            kind: Kind::new("member"),
        },
    );
    assert!(matches!(tombstone, Response::Ack { .. }));
    assert!(matches!(
        infinite_db::server::api::handle_request(&db, &session, Request::Commit),
        Response::Committed { .. }
    ));
    let reader = Session::open_at_revision(
        BranchId::MAIN,
        0,
        RevisionId::ZERO,
        vec![SpaceGrant {
            space: SpaceId(1),
            level: AccessLevel::ReadOnly,
        }],
    );
    assert!(matches!(
        infinite_db::server::api::handle_request(
            &db,
            &reader,
            Request::Assert(Box::new(member(9, 1))),
        ),
        Response::Error(ApiError::Unauthorized)
    ));
}

#[test]
fn two_connections_commit_distinct_ids() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(InfiniteDb::open(dir.path()).unwrap());
    let (addr_tx, addr_rx) = std::sync::mpsc::channel();
    let grants = admin_grants(&[1]);
    let server_db = Arc::clone(&db);
    let _server = thread::spawn(move || {
        let runtime = Runtime::new().unwrap();
        runtime.block_on(async {
            let server = Server::bind(
                "127.0.0.1:0".parse().unwrap(),
                server_db,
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
    runtime.block_on(async {
        let mut first = TcpStream::connect(addr).await.unwrap();
        let mut second = TcpStream::connect(addr).await.unwrap();
        write_request_async(&mut first, &Request::Assert(Box::new(member(21, 1))))
            .await
            .unwrap();
        assert!(matches!(
            read_response_async(&mut first).await.unwrap(),
            Response::Ack { .. }
        ));
        write_request_async(&mut second, &Request::Assert(Box::new(member(22, 2))))
            .await
            .unwrap();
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
        let fetched = client_roundtrip(
            addr,
            Request::Fetch {
                id: NodeId::from_raw(21),
            },
        )
        .await
        .unwrap();
        assert!(matches!(fetched, Response::Claims(claims) if claims.len() == 1));
    });
}
