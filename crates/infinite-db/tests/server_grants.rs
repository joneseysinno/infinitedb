//! A connection reads and writes only the scopes it has a grant for
//! (D-050-78): two companies on one database do not see each other.

use infinite_db::claim::Endpoint;
use infinite_db::kind::Role;
use infinite_db::merge::MergeStrategy;
use infinite_db::server::api::handle_request;
use infinite_db::{
    AccessLevel, ApiError, BranchId, Claim, InfiniteDb, Kind, NodeId, Presence, Request, Response,
    RevisionId, Session, SpaceGrant, SpaceId, VersionVector, admin_grants,
};

const SHARED: u128 = 100;

fn company(scope: u64) -> Session {
    Session::open_at_revision(BranchId::MAIN, 0, RevisionId::ZERO, admin_grants(&[scope]))
}

fn link(id: u128, scope: u64) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SpaceId(scope),
        Kind::new("link"),
    )
    .with_endpoints(vec![
        Endpoint::new(Role::new("a"), NodeId::from_raw(SHARED)),
        Endpoint::new(Role::new("b"), NodeId::from_raw(SHARED + 1)),
    ])
}

fn write(db: &InfiniteDb, session: &Session, claim: Claim) {
    let asserted = handle_request(db, session, Request::Assert(Box::new(claim)));
    assert!(matches!(asserted, Response::Ack { .. }), "{asserted:?}");
    let committed = handle_request(db, session, Request::Commit);
    assert!(matches!(committed, Response::Committed { .. }));
}

struct Two {
    db: InfiniteDb,
    one: Session,
    two: Session,
    _dir: tempfile::TempDir,
}

/// Company 1 wrote claim 11, company 2 claim 22. Both name one node.
fn two() -> Two {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    let (one, two) = (company(1), company(2));
    write(&db, &one, link(11, 1));
    write(&db, &two, link(22, 2));
    Two {
        db,
        one,
        two,
        _dir: dir,
    }
}

const UNAUTHORIZED: Response = Response::Error(ApiError::Unauthorized);

#[test]
fn every_read_answers_from_the_granted_scopes_only() {
    let Two { db, one, .. } = two();
    let ask = |request| handle_request(&db, &one, request);
    let fetched = |id| match ask(Request::Fetch {
        id: NodeId::from_raw(id),
    }) {
        Response::Claims(claims) => claims.len(),
        other => panic!("{other:?}"),
    };
    assert_eq!((fetched(11), fetched(22)), (1, 0));
    assert_eq!(
        ask(Request::Incident {
            node: NodeId::from_raw(SHARED),
            polarity: None,
            kind: None,
        }),
        Response::Ids(vec![NodeId::from_raw(11)])
    );
    let Response::Feed(feed) = ask(Request::Subscribe {
        cursor: VersionVector::default(),
        limit: 0,
    }) else {
        panic!("no feed");
    };
    let ids: Vec<u128> = feed.iter().map(|claim| claim.id().raw()).collect();
    assert_eq!(ids, [11]);

    let Response::Cut { token } = ask(Request::SealCut) else {
        panic!("no cut");
    };
    let presence = |id| {
        ask(Request::Presence {
            id: NodeId::from_raw(id),
            token: Some(token),
        })
    };
    assert!(matches!(
        presence(11),
        Response::Presence(Presence::Present(_) | Presence::Empty(_))
    ));
    assert_eq!(presence(22), Response::Presence(Presence::Silent));
    let iterate = |scope| {
        ask(Request::IterateKind {
            frame: infinite_db::FrameId(1),
            scope: SpaceId(scope),
            kind: Kind::new("link"),
            token: Some(token),
        })
    };
    assert_ne!(iterate(1), UNAUTHORIZED);
    assert_eq!(iterate(2), UNAUTHORIZED);
}

#[test]
fn another_companys_id_cannot_be_written_over() {
    let Two { db, one, two, .. } = two();
    let id = NodeId::from_raw(22);
    let before = db.fetch(id, infinite_db::ReadView::Live);
    assert_eq!(
        handle_request(&db, &one, Request::Assert(Box::new(link(22, 1)))),
        UNAUTHORIZED
    );
    let bury = Request::Tombstone {
        id,
        scope: SpaceId(1),
        kind: Kind::new("link"),
    };
    assert_eq!(handle_request(&db, &one, bury), UNAUTHORIZED);
    assert_eq!(db.fetch(id, infinite_db::ReadView::Live), before);
    write(&db, &two, link(22, 2));
}

#[test]
fn a_branch_is_merged_only_by_someone_who_may_write_all_of_it() {
    let Two { db, one, two, .. } = two();
    let fork = |session: &Session, name: &str, scope| {
        handle_request(
            &db,
            session,
            Request::Fork {
                name: name.into(),
                scopes: vec![SpaceId(scope)],
            },
        )
    };
    assert_eq!(fork(&one, "theirs", 2), UNAUTHORIZED);
    let Response::Forked(branch) = fork(&two, "draft", 2) else {
        panic!("no fork");
    };
    db.inner().append_branch(branch, vec![link(23, 2)]).unwrap();
    let merge = || Request::Merge {
        branch,
        strategy: MergeStrategy::PreferSource,
    };
    assert_eq!(handle_request(&db, &one, merge()), UNAUTHORIZED);
    assert_eq!(
        handle_request(&db, &two, merge()),
        Response::Merged { applied: 1 }
    );
}

#[test]
fn a_read_only_grant_reads() {
    let Two { db, .. } = two();
    let reader = Session::open_at_revision(
        BranchId::MAIN,
        0,
        RevisionId::ZERO,
        vec![SpaceGrant {
            space: SpaceId(2),
            level: AccessLevel::ReadOnly,
        }],
    );
    let id = NodeId::from_raw(22);
    let Response::Claims(claims) = handle_request(&db, &reader, Request::Fetch { id }) else {
        panic!("no claims");
    };
    assert_eq!(claims.len(), 1);
}
