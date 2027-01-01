//! Requests that somebody forged, blew up or had no right to make.

mod common;

use std::sync::Arc;
use std::sync::atomic::Ordering;

use common::*;
use infinite_db::replica::{ReplicaId, Writer};
use infinite_db::{Claim, CommitNote, HlcStamp, Kind, NodeId, RevisionId, SessionId, SpaceId};
use infinite_db_server::Server;
use infinite_db_sync::files::file_hash;
use infinite_db_sync::protocol::{
    Access, ChangeDatabase, ChangeLogin, Code, DbInfo, Login, LoginInfo, NewDatabase, Receipt,
};
use infinite_db_sync::wire::{Push, Save};
use infinite_db_sync::{Link, Method, Remote, Request, SyncError, Transport};

/// A hand made client: it sends what it is told to.
struct Forger<'a> {
    world: &'a World,
    login: Login,
    replica: ReplicaId,
    number: u64,
}

impl<'a> Forger<'a> {
    fn new(world: &'a World, access: Access) -> Self {
        Self {
            world,
            login: world.login("forger", access),
            replica: ReplicaId(666),
            number: 1,
        }
    }

    fn claim(&self, id: u128, text: &str) -> Claim {
        self.claim_at(id, text, self.world.now.load(Ordering::SeqCst))
    }

    fn claim_at(&self, id: u128, text: &str, ms: u64) -> Claim {
        let at = RevisionId::from_stamp(HlcStamp {
            physical_ms: ms,
            logical: 0,
            session: 7,
            sequence: id as u32,
        });
        note(id, 1, text).at_revision(at).with_session(SessionId(7))
    }

    fn save(&self, claims: Vec<Claim>) -> Save {
        let writer = Writer {
            replica: self.replica,
            session: SessionId(7),
        };
        Save {
            writers: [(SessionId(7), writer)].into(),
            claims,
        }
    }

    fn post(&self, body: Vec<u8>) -> Result<Receipt, Code> {
        ask_as(
            self.world,
            &self.login,
            Method::Post,
            &format!("/v1/db/{DB}/saves"),
            body,
        )
        .map(|body| serde_json::from_slice(&body).unwrap())
    }

    fn push(&self, saves: &[Save]) -> Push {
        let server = self.world.server();
        let _ = server.database(DB).unwrap();
        let info: DbInfo = self
            .world
            .remote(&self.world.login("looker", Access::read()))
            .call_get(&format!("/v1/db/{DB}"));
        Push {
            edition: info.edition.0,
            replica: self.replica,
            number: self.number,
            id: 1,
            saves: saves.iter().map(Save::encode).collect(),
        }
    }

    fn send(&self, saves: &[Save]) -> Result<Receipt, Code> {
        self.post(self.push(saves).encode())
    }
}

trait CallGet {
    fn call_get<T: serde::de::DeserializeOwned>(&self, path: &str) -> T;
}

impl CallGet for Remote {
    fn call_get<T: serde::de::DeserializeOwned>(&self, path: &str) -> T {
        self.call(Method::Get, path, &()).unwrap()
    }
}

/// The body of the answer, or what the server called the mistake.
fn ask_as(
    world: &World,
    login: &Login,
    method: Method,
    path: &str,
    body: Vec<u8>,
) -> Result<Vec<u8>, Code> {
    let request = Request {
        method,
        path: path.into(),
        token: Some(login.token()),
        body,
    };
    let response = world.net.send(&request).unwrap();
    if response.status == 200 {
        return Ok(response.body);
    }
    let body: infinite_db_sync::protocol::ErrorBody =
        serde_json::from_slice(&response.body).unwrap();
    Err(body.code)
}

fn saves_there(world: &World) -> usize {
    let hosted = world.server().database(DB).unwrap();
    hosted.db().inner().commits_from(0).unwrap().len()
}

#[test]
fn a_save_in_another_name_is_refused() {
    let world = World::new(1);
    let mut ann = world.pc("ann");
    ann.save(&[1], "ann's", false);
    ann.link.sync().unwrap();
    let mut forger = Forger::new(&world, Access::write());
    // In its own name it works, so what follows fails for its name alone.
    let fine = forger.save(vec![forger.claim(50, "mine")]);
    forger.send(&[fine]).unwrap();
    forger.number = 2;
    let before = saves_there(&world);

    let anns = ann.db.inner().replica_id().unwrap();
    let mut save = forger.save(vec![forger.claim(1, "forged")]);
    save.writers.get_mut(&SessionId(7)).unwrap().replica = anns;
    assert_eq!(forger.send(&[save.clone()]), Err(Code::ForeignWriter));
    // Nor by saying to be her whole database, or the server's.
    forger.replica = anns;
    assert_eq!(forger.send(&[save.clone()]), Err(Code::ReplicaTaken));
    let hosted = world.server().database(DB).unwrap();
    forger.replica = hosted.db().inner().replica_id().unwrap();
    save.writers.get_mut(&SessionId(7)).unwrap().replica = forger.replica;
    assert_eq!(forger.send(&[save]), Err(Code::ReplicaTaken));
    drop(hosted);

    // Nobody can be written into one save with the sender.
    forger.replica = ReplicaId(666);
    let other = forger.claim(2, "two");
    let at = RevisionId::from_stamp(HlcStamp {
        session: 8,
        ..other.revision().stamp()
    });
    let other = other.at_revision(at).with_session(SessionId(8));
    let mut two = forger.save(vec![forger.claim(1, "one"), other]);
    let writer = Writer {
        replica: anns,
        session: SessionId(8),
    };
    assert_eq!(forger.send(&[two.clone()]), Err(Code::Malformed));
    two.writers.insert(SessionId(8), writer);
    assert_eq!(forger.send(&[two]), Err(Code::Malformed));
    // And the session of a claim is the one of its revision.
    let odd = forger.claim(3, "odd").with_session(SessionId(9));
    let mut odd = forger.save(vec![odd]);
    odd.writers.insert(SessionId(9), odd.writers[&SessionId(7)]);
    assert_eq!(forger.send(&[odd]), Err(Code::Malformed));
    assert_eq!(saves_there(&world), before);
}

#[test]
fn the_same_revision_with_other_words_is_refused() {
    let world = World::new(1);
    let mut forger = Forger::new(&world, Access::write());
    let first = forger.save(vec![forger.claim(1, "said")]);
    forger.send(&[first]).unwrap();
    forger.number = 2;
    // The save before it is kept, and the one after it is not.
    let saves = ["new", "said otherwise", "never"];
    let saves = [2, 1, 3].map(|id| forger.save(vec![forger.claim(id, saves[id as usize % 3])]));
    assert_eq!(forger.send(&saves), Err(Code::Twin));
    let hosted = world.server().database(DB).unwrap();
    assert_eq!(latest(hosted.db(), 1).unwrap(), "said");
    assert!(latest(hosted.db(), 2).is_some());
    assert_eq!(latest(hosted.db(), 3), None);
    // It gave no receipt, so the same number is still to come.
    forger.send(&saves[..1]).unwrap();
}

#[test]
fn a_save_from_the_future_waits() {
    let world = World::new(1);
    let forger = Forger::new(&world, Access::write());
    let now = world.now.load(Ordering::SeqCst);
    let ahead = |ms| forger.save(vec![forger.claim_at(1, "x", now + ms)]);
    assert_eq!(forger.send(&[ahead(300_001)]), Err(Code::ClockAhead));
    assert_eq!(forger.send(&[ahead(u64::MAX >> 20)]), Err(Code::ClockAhead));
    assert_eq!(saves_there(&world), 0);
    // An administrator may let one in that would wait for years.
    let change = ChangeDatabase {
        max_ahead_ms: Some(400_000),
        recovering: None,
    };
    let admin = world.remote(&world.admin);
    let path = format!("/v1/admin/databases/{DB}");
    let _: serde_json::Value = admin.call(Method::Post, &path, &change).unwrap();
    forger.send(&[ahead(300_001)]).unwrap();
}

#[test]
fn a_login_sees_and_changes_only_what_it_was_given() {
    let world = World::new(1);
    let server = world.server();
    server.create("other").unwrap();
    let mut ann = world.pc("ann");
    ann.save(&[1], "secret", false);
    ann.link.sync().unwrap();

    let reader = world.login("reader", Access::read());
    let forger = Forger::new(&world, Access::write());
    let get = |login: &Login, path: &str| ask_as(&world, login, Method::Get, path, vec![]);
    // A database it was not given looks like one that does not exist.
    for name in ["other", "none", "..", "%2e%2e", ""] {
        for rest in ["", "/saves", "/saves?after=0", "/files/aa"] {
            let path = format!("/v1/db/{name}{rest}");
            assert_eq!(get(&reader, &path), Err(Code::NotFound), "{path}");
        }
        let path = format!("/v1/db/{name}/saves");
        let push = forger.push(&[]).encode();
        let sent = ask_as(&world, &forger.login, Method::Post, &path, push);
        assert_eq!(sent, Err(Code::NotFound), "{path}");
    }
    // To read is not to write.
    let push = forger.push(&[forger.save(vec![forger.claim(1, "x")])]);
    let path = format!("/v1/db/{DB}/saves");
    let sent = ask_as(&world, &reader, Method::Post, &path, push.encode());
    assert_eq!(sent, Err(Code::Forbidden));
    let path = format!("/v1/db/{DB}/files/{}", file_hash(b"f"));
    let sent = ask_as(&world, &reader, Method::Put, &path, b"f".to_vec());
    assert_eq!(sent, Err(Code::Forbidden));
    // Nor to administer.
    for (method, path) in [
        (Method::Get, "logins"),
        (Method::Get, "databases"),
        (Method::Post, "databases"),
        (Method::Post, "codes"),
        (Method::Post, "databases/project-1/backup"),
        (Method::Delete, &format!("logins/{}", world.admin.id)),
    ] {
        let path = format!("/v1/admin/{path}");
        let asked = ask_as(&world, &forger.login, method, &path, b"{}".to_vec());
        assert_eq!(asked, Err(Code::Forbidden), "{path}");
    }
    // And an administrator was not given the databases' contents.
    let asked = get(&world.admin, &format!("/v1/db/{DB}"));
    assert_eq!(asked, Err(Code::NotFound));
}

#[test]
fn a_login_for_a_part_stays_in_it() {
    let world = World::new(1);
    let mut ann = world.pc("ann");
    let session = ann.db.open_session().unwrap();
    for (id, space) in [(1, 1), (2, 2)] {
        let claims = vec![note(id, space, &format!("space {space}"))];
        ann.db.assert_claims(&session, claims).unwrap();
    }
    ann.db
        .commit_with(&session, &CommitNote::new("both"))
        .unwrap();
    ann.link.sync().unwrap();

    let part = Access {
        write: true,
        web: false,
        spaces: Some([1].into()),
        kinds: None,
    };
    let login = world.login("guest", part.clone());
    let mut guest = world.pc_as("guest", login);
    guest.link.sync().unwrap();
    assert_eq!(guest.latest(1).unwrap(), "space 1");
    assert_eq!(guest.latest(2), None, "it was not for the guest");
    guest.save(&[1], "changed", false);
    guest.link.sync().unwrap();
    ann.link.sync().unwrap();
    assert_eq!(ann.latest(1).unwrap(), "changed");

    let forger = Forger::new(&world, part);
    let refused = |claim: Claim| {
        let sent = forger.send(&[forger.save(vec![claim])]);
        assert_eq!(sent, Err(Code::OutsideGrant));
    };
    let moved = |claim: Claim, space: u64, kind: &str| {
        Claim::new(
            claim.id(),
            claim.revision(),
            SpaceId(space),
            Kind::new(kind),
        )
        .with_session(claim.session())
    };
    refused(moved(forger.claim(9, ""), 2, "note"));
    // A claim in its own part that would take the place of one outside.
    refused(forger.claim(2, "taken over"));
    // What decides for the whole database.
    let recipe = infinite_db::index_recipe::IndexRecipe::default().encode();
    refused(moved(forger.claim(9, ""), 1, "idb:index_recipe").with_payload(recipe));
    // And somebody else's word about their commit.
    let notes = ann.db.inner().export_claims();
    let hers = notes
        .iter()
        .find(|claim| claim.payload() == b"both")
        .unwrap();
    let at = forger.claim(1, "").revision();
    let fake = Claim::new(hers.id(), at, hers.scope(), hers.kind().clone());
    refused(
        fake.with_session(SessionId(7))
            .with_payload(b"lie".to_vec()),
    );
}

#[test]
fn what_is_too_large_or_malformed_is_refused_whole() {
    let world = World::with(1, |options| {
        options.push_saves = 3;
        options.push_bytes = 10_000;
    });
    let forger = Forger::new(&world, Access::write());
    let save = |id| forger.save(vec![forger.claim(id, "x")]);
    let many: Vec<Save> = (1..5).map(save).collect();
    assert_eq!(forger.send(&many), Err(Code::TooLarge));
    let bytes = forger.push(&many[..2]).encode();
    for cut in 0..bytes.len() {
        assert_eq!(forger.post(bytes[..cut].to_vec()), Err(Code::Malformed));
    }
    // A good save before a bad one is not kept either.
    let mut push = forger.push(&many[..1]);
    push.saves.push(vec![0; 8]);
    assert_eq!(forger.post(push.encode()), Err(Code::Malformed));
    // A chart that no reader could read.
    let chart = Claim::new(
        NodeId::from_raw(1),
        forger.claim(1, "").revision(),
        SpaceId(1),
        Kind::new("idb:chart"),
    );
    let chart = forger.save(vec![chart.with_session(SessionId(7))]);
    assert_eq!(forger.send(&[chart]), Err(Code::Malformed));
    assert_eq!(saves_there(&world), 0);

    // The connector says so, and keeps the rest going.
    let mut ann = world.pc("ann");
    (1..10).for_each(|id| ann.save(&[id], "small", false));
    let session = ann.db.open_session().unwrap();
    let large = note(11, 1, &"large".repeat(3_000));
    ann.db.assert_claims(&session, vec![large]).unwrap();
    ann.db.commit(&session).unwrap();
    ann.save(&[12], "after", false);
    let err = ann.link.sync().unwrap_err();
    assert!(matches!(err, SyncError::SaveTooLarge { limit: 10_000, .. }));
    assert_eq!(saves_there(&world), 9);
    assert_eq!(ann.link.waiting().unwrap(), 2);
}

#[test]
fn a_revoked_login_is_out_at_once() {
    let world = World::new(1);
    let mut ann = world.pc("ann");
    ann.link.sync().unwrap();
    let admin = world.remote(&world.admin);
    // Less than before, at once.
    let path = format!("/v1/admin/logins/{}", ann.login.id);
    let change = ChangeLogin {
        databases: [(DB.to_string(), Access::read())].into(),
    };
    let _: serde_json::Value = admin.call(Method::Post, &path, &change).unwrap();
    ann.save(&[1], "too late", false);
    let report = ann.link.sync().unwrap();
    assert_eq!((report.sent, report.waiting), (0, 1));
    let _: serde_json::Value = admin.call(Method::Delete, &path, &()).unwrap();
    let err = ann.link.sync().unwrap_err();
    assert_eq!(err.code(), Some(Code::Unauthorized));
    // Also after a restart, and it is still listed.
    let server = world.net.take();
    drop(Arc::into_inner(server).unwrap());
    world.net.set(Some(
        Server::open(world.server_dir(), world.options()).unwrap(),
    ));
    assert!(ann.link.sync().is_err());
    let logins: Vec<LoginInfo> = admin.call_get("/v1/admin/logins");
    assert!(
        logins
            .iter()
            .any(|login| login.name == "ann" && login.revoked)
    );
}

#[test]
fn secrets_are_needed_used_once_and_not_kept() {
    let world = World::new(1);
    let ann = world.login("ann", Access::write());
    let path = format!("/v1/db/{DB}");
    let wrong = |id: &str, secret: &str| {
        let login = Login {
            id: id.into(),
            secret: secret.into(),
        };
        let asked = ask_as(&world, &login, Method::Get, &path, vec![]);
        assert_eq!(asked, Err(Code::Unauthorized));
    };
    wrong(&ann.id, &world.admin.secret);
    wrong(&ann.id, "");
    wrong("", "");
    wrong("nobody", &ann.secret);
    wrong(&ann.id, &ann.secret[..63]);
    // No login at all.
    let request = Request {
        method: Method::Get,
        path,
        token: None,
        body: vec![],
    };
    assert_eq!(world.net.send(&request).unwrap().status, 401);

    let grant = infinite_db_sync::protocol::NewCode {
        name: "bo".into(),
        databases: Default::default(),
        admin: false,
        replaces: None,
        valid_for_ms: Some(1000),
    };
    let admin = world.remote(&world.admin);
    let code = || -> infinite_db_sync::protocol::CodeMade {
        admin.call(Method::Post, "/v1/admin/codes", &grant).unwrap()
    };
    let used = code().code;
    Remote::enrol_over(&*world.net, &used).unwrap();
    assert!(Remote::enrol_over(&*world.net, &used).is_err());
    let old = code().code;
    world.now.fetch_add(1001, Ordering::SeqCst);
    assert!(Remote::enrol_over(&*world.net, &old).is_err());

    let kept = std::fs::read_to_string(world.server_dir().join("control.json")).unwrap();
    for secret in [&ann.secret, &world.admin.secret, &used, &old] {
        assert!(!kept.contains(secret.as_str()));
    }
    // Guessing codes soon has to wait.
    let guess = || Remote::enrol_over(&*world.net, "guess").unwrap_err().code();
    assert!((0..30).any(|_| guess() == Some(Code::SlowDown)));
}

#[test]
fn one_login_cannot_keep_the_others_waiting() {
    let world = World::with(1, |options| options.requests.burst = 20.0);
    let (ann, bo) = (
        world.login("ann", Access::read()),
        world.login("bo", Access::read()),
    );
    let path = format!("/v1/db/{DB}");
    let ask = |login| ask_as(&world, login, Method::Get, &path, vec![]);
    for _ in 0..20 {
        ask(&ann).unwrap();
    }
    assert_eq!(ask(&ann), Err(Code::SlowDown));
    ask(&bo).unwrap();
}

#[test]
fn a_copied_laptop_may_not_send() {
    let world = World::new(1);
    let mut ann = world.pc("ann");
    ann.save(&[1], "first", false);
    ann.link.sync().unwrap();
    // The whole folder is copied, and both are used from then on.
    let Pc {
        name,
        dir,
        login,
        db,
        link,
        ..
    } = ann;
    drop((link, db));
    let copy = world.dir.path().join("copy");
    copy_dir(&dir, &copy);
    let mut ann = Pc::open(&name, &dir, world.remote(&login), login.clone());
    let mut twin = Pc::open("twin", &copy, world.remote(&login), login.clone());
    ann.save(&[2], "ann", false);
    ann.link.sync().unwrap();
    twin.save(&[3], "twin", false);
    assert!(matches!(twin.link.sync(), Err(SyncError::Copied)));
    // It still receives, and its work is not lost: a new database takes it.
    assert_eq!(saves_there(&world), 2);
    let unsent = twin.link.unsent().unwrap();
    assert_eq!(unsent.len(), 1);
    let fresh = world.dir.path().join("fresh");
    std::fs::create_dir_all(&fresh).unwrap();
    let mut fresh = Pc::open("fresh", &fresh, world.remote(&login), login);
    fresh.link.sync().unwrap();
    assert_eq!(
        fresh.latest(1).unwrap(),
        "first",
        "an own older save comes too"
    );
    fresh.save(&[3], "twin", false);
    fresh.link.sync().unwrap();
    // The login has moved on to the new database.
    ann.save(&[4], "ann", false);
    assert!(matches!(ann.link.sync(), Err(SyncError::Copied)));
}

fn copy_dir(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let to = to.join(entry.file_name());
        match entry.file_type().unwrap().is_dir() {
            true => copy_dir(&entry.path(), &to),
            false => drop(std::fs::copy(entry.path(), to).unwrap()),
        }
    }
}

#[test]
fn a_new_login_takes_over_from_an_old_one() {
    let world = World::new(1);
    let mut ann = world.pc("ann");
    ann.save(&[1], "first", false);
    ann.link.sync().unwrap();
    ann.save(&[2], "second", false);
    let login = world.login_for("ann", Access::write(), Some(&ann.login));
    assert_eq!(
        ann.link.sync().unwrap_err().code(),
        Some(Code::Unauthorized)
    );
    let Pc { dir, db, link, .. } = ann;
    drop(link);
    // Also when what the sync remembered is gone.
    std::fs::remove_dir_all(dir.join("sync")).unwrap();
    let mut link = Link::open(world.remote(&login), DB, db, dir.join("sync")).unwrap();
    assert_eq!(link.sync().unwrap().waiting, 0);
    assert_eq!(saves_there(&world), 2);
}

#[test]
fn files_are_what_their_name_says() {
    let world = World::new(1);
    let (ann, bo) = (world.pc("ann"), world.pc("bo"));
    let hash = ann.link.put_file(b"a drawing".to_vec()).unwrap();
    assert_eq!(ann.link.put_file(b"a drawing".to_vec()).unwrap(), hash);
    assert_eq!(bo.link.get_file(&hash).unwrap().unwrap(), b"a drawing");
    assert_eq!(bo.link.get_file(&file_hash(b"none")).unwrap(), None);
    let put = |name: &str| {
        let path = format!("/v1/db/{DB}/files/{name}");
        ask_as(&world, &ann.login, Method::Put, &path, b"other".to_vec())
    };
    for name in [&hash, "..", "", "%2e%2e%2fcontrol.json"] {
        assert_eq!(put(name), Err(Code::Malformed), "{name}");
    }
    let path = format!("/v1/db/{DB}/files/../../../control.json");
    let asked = ask_as(&world, &ann.login, Method::Get, &path, vec![]);
    assert_eq!(asked, Err(Code::NotFound));
}

#[test]
fn a_second_server_cannot_open_the_folder() {
    let world = World::new(1);
    let second = Server::open(world.server_dir(), world.options());
    assert_eq!(second.err().unwrap().kind(), std::io::ErrorKind::WouldBlock);
    let admin = world.remote(&world.admin);
    let bad = NewDatabase {
        name: "../up".into(),
    };
    let made: Result<serde_json::Value, _> = admin.call(Method::Post, "/v1/admin/databases", &bad);
    assert_eq!(made.unwrap_err().code(), Some(Code::Malformed));
}
