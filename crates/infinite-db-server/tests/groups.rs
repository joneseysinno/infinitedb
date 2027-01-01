//! Companies that share a server, each with a group of databases.

mod common;

use common::World;
use infinite_db_sync::protocol::{Access, Code, CodeMade, DatabaseInfo, Guest, Invite, Login};
use infinite_db_sync::{Method, Remote, SyncError};
use serde_json::Value;

fn code(result: Result<impl Sized, SyncError>) -> Option<Code> {
    result.err().and_then(|err| err.code())
}

fn company(world: &World, group: &str, access: Access) -> Login {
    let grant = infinite_db_sync::protocol::NewCode {
        name: group.into(),
        databases: [(group.to_string(), access)].into(),
        admin: false,
        replaces: None,
        valid_for_ms: None,
    };
    let admin = world.remote(&world.admin);
    let made: CodeMade = admin.call(Method::Post, "/v1/admin/codes", &grant).unwrap();
    Remote::enrol_over(&*world.net, &made.code).unwrap()
}

fn make(remote: &Remote, name: &str) -> Result<Value, SyncError> {
    remote.call(Method::Put, &format!("/v1/db/{name}"), &())
}

fn names(remote: &Remote) -> Vec<String> {
    let all: Vec<DatabaseInfo> = remote.call(Method::Get, "/v1/db", &()).unwrap();
    all.into_iter().map(|db| db.name).collect()
}

fn info(remote: &Remote, name: &str) -> Result<Value, SyncError> {
    remote.call(Method::Get, &format!("/v1/db/{name}"), &())
}

#[test]
fn a_company_looks_after_its_own_databases_and_sees_no_others() {
    let world = World::new(1);
    let acme = world.remote(&company(&world, "acme-*", Access::write()));
    let bob = world.remote(&company(&world, "bob-*", Access::write()));
    let reader = world.remote(&company(&world, "acme-*", Access::read()));

    make(&acme, "acme-house").unwrap();
    make(&acme, "acme-office").unwrap();
    make(&acme, "acme-house").unwrap();
    make(&bob, "bob-office").unwrap();
    assert_eq!(names(&acme), ["acme-house", "acme-office"]);
    assert_eq!(names(&bob), ["bob-office"]);
    assert_eq!(names(&reader), ["acme-house", "acme-office"]);

    // Outside its group a login is told nothing.
    for name in ["bob-office", "bob-new", "acmeoffice", common::DB] {
        assert_eq!(code(make(&acme, name)), Some(Code::NotFound), "{name}");
        assert_eq!(code(info(&acme, name)), Some(Code::NotFound), "{name}");
    }
    assert_eq!(code(make(&reader, "acme-new")), Some(Code::Forbidden));
    assert_eq!(code(make(&acme, "acme-../x")), Some(Code::NotFound));
    assert_eq!(names(&acme).len(), 2);
    for path in ["databases", "logins"] {
        let asked: Result<Value, _> = acme.call(Method::Get, &format!("/v1/admin/{path}"), &());
        assert_eq!(code(asked), Some(Code::Forbidden));
    }

    // Bob is let into one of them.
    let invite = Invite {
        name: "Bob".into(),
        write: true,
        valid_for_ms: None,
    };
    let made: CodeMade = acme
        .call(Method::Post, "/v1/db/acme-house/codes", &invite)
        .unwrap();
    let guest = Remote::enrol_over(&*world.net, &made.code).unwrap();
    let id = guest.id.clone();
    let guest = world.remote(&guest);
    assert_eq!(names(&guest), ["acme-house"]);
    info(&guest, "acme-house").unwrap();
    assert_eq!(code(info(&guest, "acme-office")), Some(Code::NotFound));
    let more: Result<Value, _> = guest.call(Method::Post, "/v1/db/acme-house/codes", &invite);
    assert_eq!(code(more), Some(Code::Forbidden));
    let none: Result<Value, _> = bob.call(Method::Post, "/v1/db/acme-house/codes", &invite);
    assert_eq!(code(none), Some(Code::NotFound));

    // And out again, at once.
    let guests = || -> Vec<Guest> {
        acme.call(Method::Get, "/v1/db/acme-house/logins", &())
            .unwrap()
    };
    assert_eq!(guests().len(), 1);
    assert_eq!((guests()[0].id.as_str(), guests()[0].write), (&*id, true));
    let path = format!("/v1/db/acme-house/logins/{id}");
    let _: Value = acme.call(Method::Delete, &path, &()).unwrap();
    assert!(guests().is_empty());
    assert_eq!(code(info(&guest, "acme-house")), Some(Code::NotFound));
}
