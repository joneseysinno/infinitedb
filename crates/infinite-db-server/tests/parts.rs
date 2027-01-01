//! One database kept in step with several on the server, each a part of it.

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

use common::{World, latest, note};
use infinite_db::replica::ReplicaId;
use infinite_db::{Claim, CommitNote, Database, InfiniteDb, StoredNote};
use infinite_db_sync::protocol::{Access, Login, NewCode};
use infinite_db_sync::{Choice, Link, Method, Remote, SharedJournal, SyncError};

/// The ids of each part. An id that joins one later takes what was said of
/// it before along.
type Parts = Arc<Mutex<BTreeMap<String, BTreeSet<u128>>>>;

struct Part(String, Parts);

impl Part {
    fn has(&self, claim: &Claim) -> bool {
        let parts = self.1.lock().unwrap();
        parts[&self.0].contains(&claim.id().raw())
    }
}

/// A claim that says `+7` ties id 7 to the parts its own id is in.
fn ties(claim: &Claim) -> Option<u128> {
    let text = std::str::from_utf8(claim.payload()).ok()?;
    text.strip_prefix('+')?.parse().ok()
}

impl Choice for Part {
    fn send(&mut self, db: &Database, save: Vec<Claim>) -> Result<Vec<Claim>, SyncError> {
        let (notes, claims): (Vec<_>, Vec<_>) = save
            .into_iter()
            .partition(|claim| StoredNote::from_claim(claim).is_some());
        let mut sent: Vec<Claim> = claims.into_iter().filter(|c| self.has(c)).collect();
        if sent.is_empty() {
            return Ok(sent);
        }
        for joined in sent.clone().iter().filter_map(ties) {
            sent.extend(db.claims_for(infinite_db::NodeId::from_raw(joined)));
        }
        sent.extend(notes);
        Ok(sent)
    }

    fn receive(
        &mut self,
        _: &Database,
        _: ReplicaId,
        save: Vec<Claim>,
    ) -> Result<Vec<Claim>, SyncError> {
        Ok(save
            .into_iter()
            .filter(|c| StoredNote::from_claim(c).is_some() || self.has(c))
            .collect())
    }
}

fn login(world: &World, name: &str, databases: &[&str]) -> Login {
    let grant = NewCode {
        name: name.into(),
        databases: databases
            .iter()
            .map(|db| (db.to_string(), Access::write()))
            .collect(),
        admin: false,
        replaces: None,
        valid_for_ms: None,
    };
    let code: infinite_db_sync::protocol::CodeMade = world
        .remote(&world.admin)
        .call(Method::Post, "/v1/admin/codes", &grant)
        .unwrap();
    Remote::enrol_over(&*world.net, &code.code).unwrap()
}

struct Home {
    db: Arc<InfiniteDb>,
    links: Vec<Link>,
}

fn home(world: &World, name: &str, login: &Login, parts: &Parts, keep: &[&str]) -> Home {
    let dir = world.dir.path().join(name);
    let db = Arc::new(InfiniteDb::open(dir.join("db")).unwrap());
    let journal = SharedJournal::open(dir.join("sync").join("journal"), &db).unwrap();
    let links = keep.iter().map(|part| {
        Link::open_part(
            world.remote(login),
            part,
            Arc::clone(&db),
            dir.join("sync").join(part),
            &journal,
            Box::new(Part(part.to_string(), Arc::clone(parts))),
        )
        .unwrap()
    });
    let links = links.collect();
    Home { db, links }
}

impl Home {
    fn save(&self, rows: &[(u128, &str)]) {
        let session = self.db.open_session().unwrap();
        let claims = rows.iter().map(|(id, text)| note(*id, 1, text)).collect();
        self.db.assert_claims(&session, claims).unwrap();
        self.db
            .commit_with(&session, &CommitNote::new("who"))
            .unwrap();
    }

    /// Until everything went through.
    fn sync(&mut self) {
        for link in &mut self.links {
            while link.sync().is_err() || link.waiting().unwrap() > 0 {}
        }
    }
}

/// Every text the server has of a database.
fn texts(world: &World, name: &str) -> Vec<String> {
    let dir = world.dir.path().join(format!("look-{name}"));
    let _ = std::fs::remove_dir_all(&dir);
    let login = login(world, &format!("look-{name}"), &[name]);
    let db = Arc::new(InfiniteDb::open(dir.join("db")).unwrap());
    let mut link = Link::open(
        world.remote(&login),
        name,
        Arc::clone(&db),
        dir.join("sync"),
    );
    while link.as_mut().unwrap().sync().is_err() {}
    let mut texts: Vec<String> = db
        .inner()
        .export_claims()
        .iter()
        .filter(|claim| StoredNote::from_claim(claim).is_none())
        .map(|claim| String::from_utf8(claim.payload().to_vec()).unwrap())
        .collect();
    texts.sort();
    texts
}

#[test]
fn each_part_goes_to_its_own_database_and_nowhere_else() {
    for seed in 1..6 {
        let world = World::new(seed);
        for name in ["a", "b", "office"] {
            world.server().create(name).unwrap();
        }
        let of = |ids: &[u128]| ids.iter().copied().collect::<BTreeSet<_>>();
        let parts: Parts = Arc::new(Mutex::new(
            [
                ("a".to_string(), of(&[1, 2])),
                ("b".to_string(), of(&[3])),
                ("office".to_string(), of(&[8, 9])),
            ]
            .into(),
        ));
        let pc = login(&world, "pc", &["a", "b", "office"]);
        let partner = login(&world, "partner", &["a"]);
        let mut home = home_of(&world, &pc, &parts);
        home.save(&[(1, "a1"), (3, "b3"), (9, "pay 41")]);
        home.save(&[(9, "pay 42")]);
        home.save(&[(8, "file one")]);
        world.net.loses.store(4, Ordering::SeqCst);
        home.sync();
        // The file is put on project `a`: what was said of it before goes too,
        // also from a session of an earlier run.
        parts.lock().unwrap().get_mut("a").unwrap().insert(8);
        home.save(&[(2, "+8"), (9, "pay 43")]);
        home.sync();
        world.net.loses.store(0, Ordering::SeqCst);
        assert_eq!(texts(&world, "a"), ["+8", "a1", "file one"]);
        assert_eq!(texts(&world, "b"), ["b3"]);
        assert_eq!(
            texts(&world, "office"),
            ["file one", "pay 41", "pay 42", "pay 43"]
        );

        // A partner has a part, and cannot put anything beside it.
        let wide: Parts = Arc::new(Mutex::new([("a".to_string(), of(&[1, 2, 8, 9]))].into()));
        let mut other = self::home(&world, "partner", &partner, &wide, &["a"]);
        other.sync();
        assert_eq!(latest(&other.db, 1).as_deref(), Some("a1"));
        assert_eq!(latest(&other.db, 9), None);
        other.save(&[(1, "a1 again"), (9, "pay 99")]);
        other.sync();
        home.sync();
        assert_eq!(latest(&home.db, 1).as_deref(), Some("a1 again"));
        assert_eq!(latest(&home.db, 9).as_deref(), Some("pay 43"));
        assert!(
            !texts(&world, "office").contains(&"a1 again".to_string()),
            "what came for one part went on to another"
        );
    }
}

fn home_of(world: &World, pc: &Login, parts: &Parts) -> Home {
    home(world, "pc", pc, parts, &["a", "b", "office"])
}
