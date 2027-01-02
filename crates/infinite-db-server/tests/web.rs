//! Programs without a database of their own, reading and saving as JSON.

mod common;

use std::collections::BTreeSet;
use std::sync::atomic::Ordering;

use common::{DB, START_MS, World, note};
use infinite_db::claim::Endpoint;
use infinite_db::kind::Role;
use infinite_db::{Claim, CommitNote, Kind, NodeId, ReadView, RevisionId, SpaceId, TagId, TagSet};
use infinite_db_sync::meaning::{Format, Meaning, definition_id};
use infinite_db_sync::protocol::{Access, Login};
use infinite_db_sync::{Method, Request, Transport};
use serde_json::{Value, json};

struct Program<'a> {
    world: &'a World,
    login: Login,
}

fn hex(id: u128) -> String {
    format!("{id:032x}")
}

impl<'a> Program<'a> {
    fn new(world: &'a World, access: Access) -> Self {
        let login = world.login("program", access);
        Self { world, login }
    }

    fn send(&self, method: Method, path: &str, body: &[u8]) -> std::io::Result<(u16, Value)> {
        let answer = self.world.net.send(&Request {
            method,
            path: format!("/v1/db/{DB}/{path}"),
            token: Some(self.login.token()),
            body: body.to_vec(),
        })?;
        Ok((answer.status, serde_json::from_slice(&answer.body).unwrap()))
    }

    fn get(&self, path: &str) -> Value {
        let (status, body) = self.send(Method::Get, path, b"").unwrap();
        assert_eq!(status, 200, "{path}: {body}");
        body
    }

    fn save(&self, body: Value) -> (u16, Value) {
        let body = body.to_string();
        self.send(Method::Post, "changes", body.as_bytes()).unwrap()
    }

    fn saved(&self, body: Value) -> Value {
        let (status, answer) = self.save(body);
        assert_eq!(status, 200, "{answer}");
        answer
    }

    fn describe(&self, body: Value) -> (u16, Value) {
        let body = body.to_string();
        self.send(Method::Put, "kinds", body.as_bytes()).unwrap()
    }
}

fn write(world: &World, claims: Vec<Claim>) {
    let wrote = world.server().edit(DB, |db| {
        let session = db.open_session()?;
        db.assert_claims(&session, claims)?;
        db.commit(&session).map(|_| ())
    });
    wrote.unwrap();
}

fn link(id: u128, from: u128, to: u128) -> Claim {
    let end = |role: &str, id| Endpoint::new(Role::new(role), NodeId::from_raw(id));
    let kind = Kind::new("joins");
    Claim::new(NodeId::from_raw(id), RevisionId::ZERO, SpaceId(9), kind)
        .with_endpoints(vec![end("a", from), end("b", to)])
}

fn ids(answer: &Value) -> Vec<u128> {
    let all = answer["records"].as_array().unwrap().iter();
    let ids = all.map(|record| record["id"].as_str().unwrap());
    ids.map(|id| u128::from_str_radix(id, 16).unwrap())
        .collect()
}

#[test]
fn a_program_reads_what_the_database_has() {
    let world = World::new(1);
    let program = Program::new(&world, Access::read());
    assert_eq!(program.get("records?space=1")["records"], json!([]));
    let mut tags = TagSet::new();
    tags.insert(TagId(5), u64::MAX);
    write(
        &world,
        vec![
            note(1, 1, "beam").with_tags(tags),
            note(2, 1, "post"),
            note(3, 1, "wall"),
            link(11, 1, 2),
            link(12, 1, 3),
        ],
    );
    let before = program.get(&format!("records/{}", hex(1)));
    let record = &before["record"];
    assert_eq!(record["space"], 1);
    assert_eq!(record["kind"], "note");
    assert_eq!(record["bytes"], "YmVhbQ==", "nobody said that it is text");
    assert_eq!(record["tags"]["5"], "18446744073709551615");

    write(
        &world,
        vec![
            note(1, 1, "longer beam"),
            note(2, 1, "").with_tombstone(true),
        ],
    );
    let now = program.get(&format!("records/{}", hex(1)));
    assert_eq!(now["record"]["bytes"], "bG9uZ2VyIGJlYW0=");
    let gone = program.get(&format!("records/{}", hex(2)));
    assert_eq!(gone["record"]["deleted"], true);
    assert!(gone["record"].get("bytes").is_none());

    // The moment of the first answer is still there, also for a list, a
    // tag and a walk, and after a restart.
    let at = before["moment"].as_str().unwrap();
    for _ in 0..2 {
        assert_eq!(program.get(&format!("records/{}?at={at}", hex(1))), before);
        let list = |more: &str| ids(&program.get(&format!("records?space=1{more}")));
        assert_eq!(list(""), [1, 3]);
        assert_eq!(list(&format!("&at={at}")), [1, 2, 3]);
        let tagged = format!("&tag=5&value={}", u64::MAX);
        assert_eq!(list(&tagged), Vec::<u128>::new());
        assert_eq!(list(&format!("{tagged}&at={at}")), [1]);
        let around = |more: &str| program.get(&format!("records/{}/around?{more}", hex(1)));
        assert_eq!(ids(&around("")), [1, 11, 12, 3]);
        assert_eq!(ids(&around(&format!("at={at}"))), [1, 11, 12, 2, 3]);
        assert_eq!(ids(&around("depth=1")), [1, 11, 12]);
        let less = around("limit=2");
        assert_eq!(
            (ids(&less), &less["truncated"]),
            (vec![1, 11], &json!(true))
        );
        assert_eq!(around("limit=4")["truncated"], false);
        drop(world.net.take());
        world.net.set(Some(world.open(world.options())));
    }

    let history = program.get(&format!("records/{}/history", hex(1)));
    assert_eq!(history["records"][0], now["record"]);
    assert_eq!(history["records"][1], before["record"]);
    let links = program.get(&format!("records/{}/links?kind=joins", hex(1)));
    assert_eq!(ids(&links), [11, 12]);
    let ends = &links["records"][0]["links"];
    assert_eq!(ends[1], json!({"role": "b", "record": hex(2)}));
}

#[test]
fn pages_of_one_moment_miss_nothing_and_repeat_nothing() {
    let world = World::new(2);
    let program = Program::new(&world, Access::read());
    write(&world, (1..=25).map(|id| note(id, 1, "x")).collect());
    let mut found = Vec::new();
    let mut page = program.get("records?space=1&limit=10");
    let at = page["moment"].as_str().unwrap().to_string();
    loop {
        found.extend(ids(&page));
        // Somebody works meanwhile.
        write(&world, vec![note(100 + found.len() as u128, 1, "new")]);
        write(&world, vec![note(24, 1, "").with_tombstone(true)]);
        let Some(next) = page["next"].as_str() else {
            break;
        };
        page = program.get(&format!("records?space=1&limit=10&at={at}&after={next}"));
    }
    assert_eq!(found, (1..=25).collect::<Vec<_>>());

    for n in 0..7 {
        write(&world, vec![note(1, 1, &n.to_string())]);
    }
    let path = format!("records/{}/history?limit=5", hex(1));
    let first = program.get(&path);
    let rest = program.get(&format!("{path}&skip={}", first["next"].as_str().unwrap()));
    assert_eq!((ids(&first).len(), ids(&rest).len()), (5, 3));
    assert!(rest.get("next").is_none());
}

#[test]
fn a_time_is_a_moment_too() {
    let world = World::new(3);
    let (program, mut pc) = (Program::new(&world, Access::read()), world.pc("ann"));
    for (day, text) in [(1, "first"), (2, "second")] {
        let ms = START_MS + day * 86_400_000;
        world.now.store(ms, Ordering::SeqCst);
        pc.clock_at(ms);
        pc.save(&[1], text, false);
        pc.link.sync().unwrap();
    }
    let size = |day: u64| {
        let at = START_MS + day * 86_400_000 + 3_600_000;
        program.send(Method::Get, &format!("records/{}?at={at}", hex(1)), b"")
    };
    assert_eq!(size(0).unwrap().0, 404);
    assert_eq!(size(1).unwrap().1["record"]["bytes"], "Zmlyc3Q=");
    assert_eq!(size(2).unwrap().1["record"]["bytes"], "c2Vjb25k");
}

/// Everything about a record that the login may not see is answered, byte
/// for byte, as if it had never been.
#[test]
fn a_hidden_record_is_like_none() {
    let world = World::new(4);
    let part = Access {
        spaces: Some([1, 9].into()),
        ..Access::web()
    };
    let program = Program::new(&world, part);
    write(&world, vec![note(1, 1, "mine"), note(2, 2, "secret")]);
    // One that moved out of sight, with a past that was in it.
    write(&world, vec![note(3, 1, "was mine")]);
    write(&world, vec![note(3, 2, "secret")]);
    write(
        &world,
        vec![link(11, 1, 2), link(12, 1, 99), link(13, 2, 99)],
    );
    let never = 77;
    for what in ["", "/history", "/links", "/around"] {
        let ask = |id| {
            let path = format!("records/{}{what}", hex(id));
            program.send(Method::Get, &path, b"").unwrap()
        };
        let none = ask(never);
        assert!(what == "/links" || none.0 == 404);
        assert_eq!(ask(3), none, "{what}");
        if what != "/links" {
            assert_eq!(ask(2), none, "{what}");
        }
    }
    assert_eq!(ids(&program.get("records?space=2")), Vec::<u128>::new());
    assert_eq!(ids(&program.get("records?space=1")), [1]);
    let around = program.get(&format!("records/{}/around?depth=6", hex(1)));
    assert_eq!(ids(&around), [1, 11, 12]);
    assert!(!around.to_string().contains("c2VjcmV0"));

    // Nor can it be written over, in its own space or under its own id.
    for (id, space) in [(2, 2), (2, 1), (3, 1), (5, 2)] {
        let (status, answer) = program.save(json!({"changes": [
            {"id": hex(id), "space": space, "kind": "note", "bytes": ""},
        ]}));
        assert_eq!((status, &answer["code"]), (403, &json!("outside_grant")));
        assert!(answer.get("current").is_none());
    }
    let pinned = json!({"changes": [{"id": hex(6), "space": 1, "kind": "note", "bytes": "",
        "links": [{"role": "r", "record": hex(2), "revision": "x"}]}]});
    let (status, known) = program.save(pinned.clone());
    let other = pinned.to_string().replace(&hex(2), &hex(never));
    let (_, unknown) = program.save(serde_json::from_str(&other).unwrap());
    assert_eq!((status, known), (400, unknown));
}

/// Two programs read a record, and both change it. Every time one of them
/// does, and the other hears that it did not.
#[test]
fn of_two_at_once_one_is_told() {
    let world = World::new(5);
    let programs = [0, 1].map(|_| Program::new(&world, Access::web()));
    let mut now = Value::Null;
    for round in 0..200 {
        let change = |who: usize| {
            json!({"changes": [{"id": hex(1), "space": 1, "kind": "note",
                "based_on": now, "bytes": "AAAA", "tags": {"1": round, "2": who}}]})
        };
        let both = std::thread::scope(|scope| {
            let all = [0, 1].map(|who| {
                let (program, body) = (&programs[who], change(who));
                scope.spawn(move || program.save(body))
            });
            all.map(|one| one.join().unwrap())
        });
        let won = both.iter().position(|(status, _)| *status == 200).unwrap();
        let (status, lost) = &both[1 - won];
        now = both[won].1["saved"][0]["revision"].clone();
        assert_eq!((*status, &lost["code"]), (409, &json!("conflict")));
        assert_eq!((&lost["current"], &lost["change"]), (&now, &json!(0)));
        let record = programs[0].get(&format!("records/{}", hex(1)));
        assert_eq!(record["record"]["tags"]["2"], won.to_string());
    }
    let server = world.server().database(DB).unwrap();
    assert_eq!(
        server.db().inner().claims_for(NodeId::from_raw(1)).len(),
        200
    );
}

/// The network loses requests and answers, and the server dies. Whoever asks
/// again until there is an answer has saved once.
#[test]
fn a_retry_never_saves_twice() {
    let world = World::new(6);
    let program = Program::new(&world, Access::web());
    world.net.loses.store(3, Ordering::SeqCst);
    for n in 0..60 {
        let body = json!({"retry_key": format!("import {n}"), "note": "a row", "changes": [
            {"space": 1, "kind": "note", "bytes": "AAAA"},
            {"space": 1, "kind": "note", "bytes": "AAAA"},
        ]})
        .to_string();
        let send = || loop {
            if let Ok(answer) = program.send(Method::Post, "changes", body.as_bytes()) {
                return answer;
            }
            if n % 7 == 0 {
                let server = world.net.take();
                common::forget(server.database(DB).unwrap().db());
                server.testing_unlock();
                std::mem::forget(server);
                world.net.set(Some(world.open(world.options())));
            }
        };
        let first = send();
        assert_eq!(first.0, 200, "{}", first.1);
        assert_eq!(send(), first, "a retry hears the same");
    }
    world.net.loses.store(0, Ordering::SeqCst);
    let all = program.get("records?space=1&limit=1000");
    assert_eq!(ids(&all).len(), 120);
    let server = world.server().database(DB).unwrap();
    assert_eq!(server.db().inner().commits_from(0).unwrap().len(), 60);

    let other = json!({"retry_key": "import 0", "changes": [
        {"space": 1, "kind": "note", "bytes": "BBBB"}]});
    let (status, answer) = program.save(other.clone());
    assert_eq!((status, &answer["code"]), (409, &json!("conflict")));
    // The key is the login's own.
    let second = Program::new(&world, Access::web());
    assert_eq!(second.save(other).0, 200);
}

#[test]
fn a_save_is_whole_or_not_at_all() {
    let world = World::new(7);
    let program = Program::new(&world, Access::web());
    write(&world, vec![note(1, 1, "there")]);
    let good = json!({"id": hex(50), "space": 1, "kind": "note", "bytes": ""});
    let edit = |change: Value| {
        let mut all = good.clone();
        let fields = change.as_object().unwrap().clone();
        all.as_object_mut().unwrap().extend(fields);
        all
    };
    let bad = [
        (409, json!({"id": hex(1)})),
        (409, json!({"id": hex(51), "based_on": "x"})),
        (400, good.clone()),
        (400, json!({"id": "1"})),
        (400, json!({"id": null})),
        (400, json!({"id": hex(51), "kind": ""})),
        (400, json!({"id": hex(51), "kind": "idb:index_recipe"})),
        (400, json!({"id": hex(51), "kind": "idb:new"})),
        (400, json!({"id": hex(51), "kind": "place"})),
        (400, json!({"id": hex(51), "space": u64::MAX.to_string()})),
        (
            400,
            json!({"id": hex(51), "space": (u64::MAX - 1).to_string()}),
        ),
        (400, json!({"id": hex(51), "space": -1})),
        (400, json!({"id": hex(51), "value": "x"})),
        (400, json!({"id": hex(51), "bytes": "%"})),
        (
            400,
            json!({"id": hex(51), "bytes": null, "value": "no definition"}),
        ),
        (400, json!({"id": hex(51), "bytes": null})),
        (400, json!({"id": hex(51), "delete": true})),
        (400, json!({"id": hex(51), "tags": {"code": 1}})),
        (
            400,
            json!({"id": hex(51), "directed": true, "links": [{"role": "a", "record": hex(1)}]}),
        ),
        (
            400,
            json!({"id": hex(51), "links": [{"role": "", "record": hex(1)}]}),
        ),
        (400, json!({"id": hex(51), "typo": 1})),
    ];
    for (status, change) in bad {
        let (got, answer) = program.save(json!({"changes": [good, edit(change.clone())]}));
        assert_eq!(got, status, "{change}: {answer}");
        let there = program.send(Method::Get, &format!("records/{}", hex(50)), b"");
        assert_eq!(there.unwrap().0, 404, "{change}");
    }
    for body in [
        "",
        "[]",
        "{}",
        r#"{"changes":[]}"#,
        "{\"changes\":[{",
        "null",
    ] {
        let answer = program.send(Method::Post, "changes", body.as_bytes());
        assert_eq!(answer.unwrap().0, 400, "{body}");
    }
    for path in [
        "records",
        "records?space=x",
        "records?space=1&knd=note",
        "records?space=1&tag=1",
        "records?space=1&tag=code&value=1",
        "records?space=1&after=1",
        "records?space=1&at=x",
        "records/1",
        "kinds",
    ] {
        let answer = program.send(Method::Get, path, b"").unwrap();
        assert_eq!(answer.0, 400, "{path}");
    }
    let edition = program.get("records?space=1")["moment"].as_str().unwrap()[..32].to_string();
    for (status, at) in [
        (404, format!("{edition}.999")),
        (409, format!("{}.0", hex(1))),
    ] {
        let answer = program.send(Method::Get, &format!("records?space=1&at={at}"), b"");
        assert_eq!(answer.unwrap().0, status, "{at}");
    }
}

/// Saving over the web is a permission of its own, and syncing another.
#[test]
fn only_who_was_given_it_saves() {
    let world = World::new(8);
    let body = json!({"changes": [{"id": hex(1), "space": 1, "kind": "note", "bytes": ""}]});
    let note = json!([{"space": 1, "kind": "note", "encoding": "utf-8"}]);
    for (access, describes) in [(Access::read(), 403), (Access::write(), 200)] {
        let program = Program::new(&world, access);
        assert_eq!(program.save(body.clone()).0, 403);
        assert_eq!(program.describe(note.clone()).0, describes);
    }
    let program = Program::new(&world, Access::web());
    let (status, _) = program.send(Method::Post, "saves", b"").unwrap();
    assert_eq!(status, 403);
    assert_eq!(program.save(body).0, 200);

    let part = Access {
        kinds: Some(["price".to_string()].into()),
        ..Access::web()
    };
    let part = Program::new(&world, part);
    let price = json!({"changes": [{"id": hex(2), "space": 1, "kind": "price", "bytes": ""}]});
    assert_eq!(part.save(price).0, 200);
    let define = |kind: &str| {
        part.describe(json!([{"space": 1, "kind": kind, "encoding": "json"}]))
            .0
    };
    assert_eq!(
        (define("price"), define("note"), define("idb:chart")),
        (200, 403, 403)
    );
    // All of a list or nothing, and only what is new.
    let price = json!({"space": 1, "kind": "price", "encoding": "utf-8"});
    let (status, answer) = part.describe(json!([price, note[0]]));
    assert_eq!((status, &answer["change"]), (403, &json!(1)));
    let moment = || part.get("kinds?space=1")["moment"].clone();
    let before = moment();
    for written in [1, 0] {
        assert_eq!(part.describe(json!([price])).1["written"], written);
        assert_ne!(moment(), before);
    }
    assert_eq!(part.get("kinds?space=1")["kinds"][0]["encoding"], "utf-8");
    // It is not one of the records.
    let listed = |query: &str| {
        let whole = Program::new(&world, Access::read());
        let found = whole.get(&format!("records?space=1{query}"));
        let ids = found["records"].as_array().unwrap().iter();
        ids.filter(|r| r["kind"] == "idb:kind_definition").count()
    };
    assert_eq!((listed(""), listed("&kind=idb:kind_definition")), (0, 2));
    let other = Program {
        world: &world,
        login: world.admin.clone(),
    };
    assert_eq!(
        other.send(Method::Get, "records?space=1", b"").unwrap().0,
        404
    );
}

/// A program that never saw the code of the one that wrote a beam reads its
/// size by name.
#[test]
fn a_described_kind_is_read_by_name() {
    let world = World::new(9);
    let (program, mut pc) = (Program::new(&world, Access::read()), world.pc("ann"));
    // Made on a computer, in numbered CBOR behind two bytes: `[3, [], "W10x22"]`.
    let mut floor = TagSet::new();
    floor.insert(TagId(16), 5);
    let beam = b"\xC5\x01\x83\x03\x80\x66W10x22".to_vec();
    let beam = Claim::new(
        NodeId::from_raw(1),
        RevisionId::ZERO,
        SpaceId(4),
        Kind::new("beam"),
    )
    .with_payload(beam)
    .with_tags(floor);
    let save = |claims| {
        let session = pc.db.open_session().unwrap();
        pc.db.assert_claims(&session, claims).unwrap();
        pc.db.commit_with(&session, &CommitNote::new("s")).unwrap();
    };
    save(vec![beam]);
    pc.link.sync().unwrap();
    let path = format!("records/{}", hex(1));
    let before = program.get(&path);
    assert!(before["record"].get("value").is_none());

    let meaning = Meaning::of(Format::Cbor)
        .skipping(2)
        .field("0", "level")
        .field("2", "size")
        .tag(16, "floor");
    let space = SpaceId(4);
    let definition =
        infinite_db::kind_definition::KindDefinitionClaim::new("beam", meaning.encoding())
            .with_description("One beam.");
    save(vec![definition.claim(definition_id(space, "beam"), space)]);
    pc.link.sync().unwrap();
    // Also as it was before anybody had written that down.
    let at = before["moment"].as_str().unwrap();
    for path in [path.clone(), format!("{path}?at={at}")] {
        let record = &program.get(&path)["record"];
        assert_eq!(
            record["value"],
            json!({"level": 3, "1": [], "size": "W10x22"})
        );
        assert_eq!(record["tags"], json!({"floor": "5"}));
    }
    let found = program.get("records?space=4&kind=beam&tag=floor&value=5");
    assert_eq!(ids(&found), [1]);
    let kinds = program.get("kinds?space=4");
    assert_eq!(kinds["kinds"][0]["description"], "One beam.");
    assert_eq!(kinds["kinds"][0]["fields"]["2"]["name"], "size");

    // Numbered fields are for the program that numbers them.
    let writer = Program::new(&world, Access::web());
    let (status, _) = writer.save(json!({"changes": [
        {"id": hex(2), "space": 4, "kind": "beam", "value": {"size": "W12"}}]}));
    assert_eq!(status, 400);
}

/// A program puts its own record beside a beam, changes, deletes and brings
/// it back, and computers that sync get all of it.
#[test]
fn what_a_program_saves_reaches_every_computer() {
    let world = World::new(10);
    let (program, mut pc) = (Program::new(&world, Access::web()), world.pc("ann"));
    pc.save(&[1], "W10x22", false);
    pc.link.sync().unwrap();
    let (status, _) = program.describe(json!([{"space": 20, "kind": "revit.size",
        "encoding": "json", "tags": {"1": "checked"}, "owner": "Revit"}]));
    assert_eq!(status, 200);
    let beam = program.get(&format!("records/{}", hex(1)))["record"].clone();
    // Exactly this beam: a later one is another matter.
    let change = json!({"retry_key": "r1", "note": "from the model", "changes": [{
        "space": 20, "kind": "revit.size", "value": {"size": "W12x26", "weight": 26.10},
        "tags": {"checked": 1},
        "links": [{"role": "says", "record": hex(1), "revision": beam["revision"]}],
    }]});
    let saved = program.saved(change)["saved"][0].clone();
    let path = format!("records/{}", saved["id"].as_str().unwrap());
    let record = program.get(&path)["record"].clone();
    assert_eq!(record["value"]["size"], "W12x26");
    assert_eq!(record["tags"], json!({"checked": "1"}));
    assert_eq!(record["links"][0]["revision"], beam["revision"]);
    let around = program.get(&format!("records/{}/around", hex(1)));
    assert_eq!(around["records"][1]["id"], saved["id"]);

    pc.link.sync().unwrap();
    let id = u128::from_str_radix(saved["id"].as_str().unwrap(), 16).unwrap();
    let read = |pc: &common::Pc| pc.db.fetch_latest(NodeId::from_raw(id), ReadView::Live);
    let claim = read(&pc).unwrap();
    assert_eq!(claim.payload(), br#"{"size":"W12x26","weight":26.1}"#);
    let own = pc.db.fetch_latest(NodeId::from_raw(1), ReadView::Live);
    assert_eq!(claim.endpoints()[0].pin(), Some(own.unwrap().revision()));

    let change = |based_on: &Value, more: Value| {
        let mut change = json!({"id": saved["id"], "space": 20, "kind": "revit.size",
            "based_on": based_on});
        let more = more.as_object().unwrap().clone();
        change.as_object_mut().unwrap().extend(more);
        let answer = program.saved(json!({"changes": [change]}));
        answer["saved"][0]["revision"].clone()
    };
    let deleted = change(&saved["revision"], json!({"delete": true}));
    pc.link.sync().unwrap();
    assert!(read(&pc).is_none());
    let again = program.save(json!({"changes": [{"id": saved["id"], "space": 20,
        "kind": "revit.size", "based_on": deleted, "delete": true}]}));
    assert_eq!(again.0, 400);
    let back = change(&deleted, json!({"value": {"size": "W14"}}));
    change(&back, json!({"state": "pending"}));
    pc.link.sync().unwrap();
    assert!(read(&pc).unwrap().is_pending());
    let history = program.get(&format!("{path}/history"));
    assert_eq!(ids(&history).len(), 4);

    // Another computer's own save is the newer one: the program is told.
    let old = program.get(&format!("records/{}", hex(1)))["record"]["revision"].clone();
    pc.save(&[1], "W10x30", false);
    pc.link.sync().unwrap();
    let (status, _) = program.save(json!({"changes": [
        {"id": hex(1), "space": 1, "kind": "note", "based_on": old, "bytes": ""}]}));
    assert_eq!(status, 409);
}

/// A change here replaces the record. What it cannot say is not dropped
/// without a word.
#[test]
fn what_a_change_cannot_keep_is_named() {
    let world = World::new(11);
    let program = Program::new(&world, Access::web());
    let validity = infinite_db::claim::WorldValidity {
        from_ms: Some(1),
        to_ms: None,
    };
    write(
        &world,
        vec![note(1, 1, "x").with_world_validity(Some(validity))],
    );
    let record = program.get(&format!("records/{}", hex(1)))["record"].clone();
    assert_eq!(record["more"], json!(["world_time"]));
    let mut change = json!({"id": hex(1), "space": 1, "kind": "note",
        "based_on": record["revision"], "bytes": ""});
    let (status, answer) = program.save(json!({"changes": [change]}));
    assert!(status == 400 && answer["message"].as_str().unwrap().contains("world_time"));
    change["drop_more"] = true.into();
    program.saved(json!({"changes": [change]}));
}

/// The description names every request there is, and no other.
#[test]
fn the_description_is_of_this_server() {
    let world = World::new(12);
    let program = Program::new(&world, Access::web());
    let answer = world.net.send(&Request {
        method: Method::Get,
        path: "/v1/openapi.json".into(),
        token: Some(program.login.token()),
        body: Vec::new(),
    });
    let text: Value = serde_json::from_slice(&answer.unwrap().body).unwrap();
    let mut named = BTreeSet::new();
    for (path, methods) in text["paths"].as_object().unwrap() {
        for (method, _) in methods
            .as_object()
            .unwrap()
            .iter()
            .filter(|(k, _)| *k != "parameters")
        {
            named.insert(format!("{method} {path}"));
            let path = path.replace("{db}", DB).replace("{id}", &hex(1));
            let method = match method.as_str() {
                "get" => Method::Get,
                "put" => Method::Put,
                "post" => Method::Post,
                other => panic!("{other}"),
            };
            let path = path.strip_prefix(&format!("/v1/db/{DB}/")).unwrap();
            let (_, answer) = program.send(method, path, b"").unwrap();
            let no_route = path.starts_with("records/") || answer["code"] != "not_found";
            assert!(no_route, "{path}: {answer}");
        }
    }
    assert_eq!(named.len(), 8, "{named:?}");
}
