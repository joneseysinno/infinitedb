//! D-050-61: system kind spellings (CF5), kind definitions (CF9) and unary
//! claims (CF10), from phase 1 of the claim format audit.

use std::time::Duration;

use infinite_db::claim::Endpoint;
use infinite_db::index_recipe::IndexRecipe;
use infinite_db::kind::{Directionality, Polarity, Role, SystemKind, SystemKindNames};
use infinite_db::kind_catalog::DirectionalityPolicy;
use infinite_db::kind_definition::KindDefinitionClaim;
use infinite_db::open::OpenOptions;
use infinite_db::storage_error::StorageError;
use infinite_db::tags::TagId;
use infinite_db::validate::ValidateError;
use infinite_db::{Claim, EngineError, InfiniteDb, Kind, NodeId, RevisionId, SpaceId};

const SCOPE: SpaceId = SpaceId(1);

fn prefixed_only() -> OpenOptions {
    OpenOptions {
        system_kind_names: Some(SystemKindNames::PrefixedOnly),
        ..OpenOptions::default()
    }
}

fn kitchen(kind: &str) -> Claim {
    Claim::new(
        NodeId::from_raw(1),
        RevisionId::ZERO,
        SCOPE,
        Kind::new(kind),
    )
    .with_payload(b"Kitchen".to_vec())
}

fn assert_one(db: &InfiniteDb, claim: Claim) -> Result<(), EngineError> {
    let session = db.open_session()?;
    db.assert_claim(&session, claim)?;
    db.commit(&session)?;
    Ok(())
}

fn refused(result: Result<(), EngineError>) -> ValidateError {
    match result {
        Err(EngineError::Validation(err)) => err,
        other => panic!("expected a validation error, got {other:?}"),
    }
}

#[test]
fn by_default_both_spellings_are_the_system_kind() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    assert_eq!(
        db.inner().system_kind_names(),
        SystemKindNames::BareAndPrefixed
    );
    assert_eq!(
        refused(assert_one(&db, kitchen("place"))),
        ValidateError::PlaceShape
    );
    assert_eq!(
        refused(assert_one(&db, kitchen("idb:place"))),
        ValidateError::PlaceShape
    );
}

#[test]
fn prefixed_only_frees_the_bare_names_for_users() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open_with(dir.path(), prefixed_only()).unwrap();
    for (id, kind) in [
        (1u128, "place"),
        (2, "chart"),
        (3, "judgment"),
        (4, "frame"),
    ] {
        let claim = Claim::new(
            NodeId::from_raw(id),
            RevisionId::ZERO,
            SCOPE,
            Kind::new(kind),
        )
        .with_payload(b"an app's own meaning".to_vec());
        assert_one(&db, claim).unwrap_or_else(|err| panic!("{kind}: {err}"));
    }
    assert_eq!(
        refused(assert_one(&db, kitchen("idb:place"))),
        ValidateError::PlaceShape
    );
    drop(db);

    // The rule is kept with the database.
    let db = InfiniteDb::open(dir.path()).unwrap();
    assert_eq!(
        db.inner().system_kind_names(),
        SystemKindNames::PrefixedOnly
    );
    assert_eq!(
        db.inner()
            .fetch_latest(NodeId::from_raw(1), infinite_db::ReadView::Live)
            .unwrap()
            .payload(),
        b"an app's own meaning"
    );
}

#[test]
fn the_rule_is_fixed_when_the_database_is_created() {
    let dir = tempfile::tempdir().unwrap();
    drop(InfiniteDb::open(dir.path()).unwrap());
    let err = InfiniteDb::open_with(dir.path(), prefixed_only())
        .err()
        .unwrap();
    assert!(
        matches!(
            err,
            EngineError::Storage(StorageError::SystemKindNamesMismatch {
                stored: SystemKindNames::BareAndPrefixed,
                requested: SystemKindNames::PrefixedOnly,
            })
        ),
        "{err:?}"
    );

    let dir = tempfile::tempdir().unwrap();
    drop(InfiniteDb::open_with(dir.path(), prefixed_only()).unwrap());
    let back = OpenOptions {
        system_kind_names: Some(SystemKindNames::BareAndPrefixed),
        ..OpenOptions::default()
    };
    assert!(matches!(
        InfiniteDb::open_with(dir.path(), back).err().unwrap(),
        EngineError::Storage(StorageError::SystemKindNamesMismatch { .. })
    ));
}

#[test]
fn a_default_database_writes_no_rule_file() {
    let dir = tempfile::tempdir().unwrap();
    drop(InfiniteDb::open(dir.path()).unwrap());
    assert!(!dir.path().join("meta").join("system_kinds.bin").exists());
}

#[test]
fn an_unknown_kind_in_the_reserved_namespace_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    assert_eq!(
        refused(assert_one(&db, kitchen("idb:room"))),
        ValidateError::ReservedKind {
            kind: "idb:room".into()
        }
    );
    // Other prefixes that only look alike are ordinary.
    assert_one(&db, kitchen("idb.reader:room")).unwrap();
}

#[test]
fn a_bare_recipe_is_an_ordinary_claim_where_bare_names_are_free() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open_with(dir.path(), prefixed_only()).unwrap();
    let recipe = IndexRecipe::new().with_tags([TagId(7)]);
    // Spelled bare, it declares nothing here.
    let bare = Claim::new(
        NodeId::from_raw(9),
        RevisionId::ZERO,
        SCOPE,
        Kind::new("index_recipe"),
    )
    .with_payload(recipe.encode());
    assert_one(&db, bare).unwrap();
    db.inner().wait_index_plan(Duration::from_secs(30)).unwrap();
    assert!(
        db.inner().tag_indexed(TagId(1)),
        "no recipe is live: everything is indexed"
    );
    // Spelled for this database, it does.
    let named = recipe.claim_named(NodeId::from_raw(10), SCOPE, db.inner().system_kind_names());
    assert_eq!(named.kind().as_str(), "idb:index_recipe");
    assert_one(&db, named).unwrap();
    db.inner().wait_index_plan(Duration::from_secs(30)).unwrap();
    assert!(db.inner().tag_indexed(TagId(7)));
    assert!(!db.inner().tag_indexed(TagId(1)));
}

#[test]
fn builders_write_the_spelling_the_database_uses() {
    assert_eq!(
        SystemKindNames::BareAndPrefixed
            .kind_for(SystemKind::IndexRecipe)
            .as_str(),
        "index_recipe"
    );
    assert_eq!(
        SystemKindNames::PrefixedOnly
            .kind_for(SystemKind::IndexRecipe)
            .as_str(),
        "idb:index_recipe"
    );
    assert_eq!(
        SystemKindNames::BareAndPrefixed
            .kind_for(SystemKind::KindDefinition)
            .as_str(),
        "idb:kind_definition"
    );
}

// CF9 -----------------------------------------------------------------------

#[test]
fn kinds_describe_themselves_with_claims() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    let wall = KindDefinitionClaim::new("IfcWall", "utf-8 STEP arguments, IFC4")
        .with_description("A vertical construction that bounds or subdivides space")
        .with_owner("buildingSMART")
        .with_roles(["relating", "related"])
        .with_directionality(DirectionalityPolicy::ObligateDirected);
    assert_one(&db, wall.claim(NodeId::from_raw(50), SCOPE)).unwrap();
    let defs = db.inner().kind_definitions();
    assert_eq!(defs["IfcWall"], vec![wall.clone()]);
    drop(db);
    let db = InfiniteDb::open(dir.path()).unwrap();
    assert_eq!(db.inner().kind_definitions()["IfcWall"], vec![wall]);

    let broken = Claim::new(
        NodeId::from_raw(51),
        RevisionId::ZERO,
        SCOPE,
        SystemKind::KindDefinition.kind(),
    )
    .with_payload(b"not a definition".to_vec());
    assert!(matches!(
        refused(assert_one(&db, broken)),
        ValidateError::KindDefinitionMalformed(_)
    ));
}

// CF10 ----------------------------------------------------------------------

#[test]
fn a_claim_about_one_node_is_accepted() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    let red = Claim::new(
        NodeId::from_raw(60),
        RevisionId::ZERO,
        SCOPE,
        Kind::new("has_colour"),
    )
    .with_endpoints(vec![Endpoint::new(
        Role::new("subject"),
        NodeId::from_raw(5),
    )])
    .with_payload(b"red".to_vec());
    assert_one(&db, red).unwrap();
    let directed = Claim::new(
        NodeId::from_raw(61),
        RevisionId::ZERO,
        SCOPE,
        Kind::new("points_at"),
    )
    .with_directionality(Directionality::Directed)
    .with_endpoints(vec![
        Endpoint::new(Role::new("from"), NodeId::from_raw(5)).with_polarity(Polarity::Tail),
    ]);
    assert!(matches!(
        refused(assert_one(&db, directed)),
        ValidateError::DirectedEdgeMissingHead { .. }
    ));
}
