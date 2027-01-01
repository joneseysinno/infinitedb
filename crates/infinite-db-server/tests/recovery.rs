//! What the server does after a crash in the middle of a save, and after its
//! database was put back from a backup.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use common::*;
use infinite_db_server::Server;
use infinite_db_sync::Method;
use infinite_db_sync::protocol::{BackupMade, ChangeDatabase, Code};
use infinite_db_sync::wire::{Push, Save};

fn stop(world: &World) {
    let server = Arc::into_inner(world.net.take());
    drop(server.expect("nobody else has the server"));
}

fn start(world: &World) {
    world.net.set(Some(world.open(world.options())));
}

/// Half of a save is in the database when the power goes. Nobody gets the
/// half, and everybody gets the whole as one save.
#[test]
fn a_save_cut_in_two_by_a_crash_arrives_whole() {
    let world = World::new(1);
    let (mut ann, mut bo) = (world.pc("ann"), world.pc("bo"));
    ann.save(&[1], "before", false);
    ann.link.sync().unwrap();
    bo.link.sync().unwrap();
    ann.save(&[1, 2, 3, 4], "whole", false);
    let commit = *ann.db.inner().commits_from(1).unwrap().last().unwrap();
    let save = Save::read(ann.db.inner(), &[commit]).unwrap();
    let half = Save {
        claims: save.claims[..2].to_vec(),
        ..save.clone()
    };
    let edition = ann.link.info().unwrap().edition;
    let replica = ann.db.inner().replica_id().unwrap();
    // What the server writes down before it stores a push.
    let push = Push {
        edition: edition.0,
        replica,
        number: 2,
        id: 99,
        saves: vec![save.encode()],
    };
    let key = format!("{}/{:032x}\n", ann.login.id, replica.0);
    let incoming = [key.as_bytes(), &push.encode()].concat();
    stop(&world);
    let folder = world.server_dir().join("databases").join(DB);
    std::fs::write(folder.join("incoming"), incoming).unwrap();
    let db = infinite_db::InfiniteDb::open(folder.join("db")).unwrap();
    half.import(db.inner(), replica).unwrap();
    drop(db);

    start(&world);
    assert_eq!(bo.link.sync().unwrap().received, 1);
    assert_eq!(commits(&bo.db)["whole"], vec![5]);
    assert!(!folder.join("incoming").exists());
    // And the sender, who never heard of it, sends it again. This is how it
    // remembers a push without an answer.
    let note = ann.dir.join("sync/link.json");
    let text = std::fs::read_to_string(&note).unwrap();
    let sending = format!("\"sending\": {{\"id\": \"{:032x}\", \"to\": 2}}", 99);
    std::fs::write(&note, text.replace("\"sending\": null", &sending)).unwrap();
    let mut ann = ann.die();
    assert_eq!(ann.link.sync().unwrap().sent, 1);
    assert_eq!(bo.link.sync().unwrap().received, 0);
    assert_eq!(contents(&bo.db), contents(&ann.db));
}

#[test]
fn work_since_the_backup_comes_back_from_the_computers() {
    let world = World::new(1);
    let (mut ann, mut bo, mut cy) = (world.pc("ann"), world.pc("bo"), world.pc("cy"));
    for (n, pc) in [&mut ann, &mut bo, &mut cy].into_iter().enumerate() {
        pc.save(&[n as u128 + 1], "before", false);
        pc.link.sync().unwrap();
    }
    let admin = world.remote(&world.admin);
    let path = format!("/v1/admin/databases/{DB}");
    let backup: BackupMade = admin
        .call(Method::Post, &format!("{path}/backup"), &())
        .unwrap();
    assert!(backup.damaged.is_empty());
    for (n, pc) in [&mut ann, &mut bo, &mut cy].into_iter().enumerate() {
        pc.save(&[n as u128 + 10], &format!("since {n}"), false);
        pc.link.sync().unwrap();
    }
    // The server's own work too.
    let edit = world.server().edit(DB, |db| {
        let session = db.open_session()?;
        db.assert_claims(&session, vec![note(20, 1, "by the server")])?;
        db.commit(&session)
    });
    edit.unwrap();
    bo.link.sync().unwrap();
    assert_eq!(bo.latest(20).unwrap(), "by the server");
    // Cy's computer is gone. Only bo has what cy did.
    assert_eq!(bo.latest(12).unwrap(), "since 2");
    drop(cy);

    stop(&world);
    let aside = infinite_db_server::restore(
        &world.server_dir(),
        DB,
        std::path::Path::new(&backup.folder),
    );
    assert!(aside.unwrap().exists());
    start(&world);
    let server = world.server();
    let there = |id| latest(server.database(DB).unwrap().db(), id);
    assert_eq!((there(3).as_deref(), there(12)), (Some("before"), None));
    for _ in 0..2 {
        ann.link.sync().unwrap();
        bo.link.sync().unwrap();
    }
    assert_eq!(there(12).unwrap(), "since 2");
    assert_eq!(there(20).unwrap(), "by the server");
    let everything = contents(server.database(DB).unwrap().db());
    assert_eq!(contents(&ann.db), everything);
    assert_eq!(contents(&bo.db), everything);
    // Once it is over, each sends its own again and nothing else.
    let change = ChangeDatabase {
        recovering: Some(false),
        max_ahead_ms: None,
    };
    let _: serde_json::Value = admin.call(Method::Post, &path, &change).unwrap();
    ann.save(&[1], "after", false);
    assert_eq!(ann.link.sync().unwrap().sent, 1);
    bo.link.sync().unwrap();
    assert_eq!(bo.latest(1).unwrap(), "after");
}

/// Somebody copied an older database into the folder and said nothing.
#[test]
fn an_older_database_in_the_folder_is_noticed() {
    let world = World::new(1);
    let mut ann = world.pc("ann");
    ann.save(&[1], "one", false);
    ann.link.sync().unwrap();
    let folder = world.server_dir().join("databases").join(DB);
    let backup = world.dir.path().join("by-hand");
    let server = world.server();
    server.database(DB).unwrap().db().backup(&backup).unwrap();
    drop(server);
    ann.save(&[2], "two", false);
    ann.link.sync().unwrap();
    let edition = ann.link.info().unwrap().edition;
    stop(&world);
    std::fs::remove_dir_all(folder.join("db")).unwrap();
    infinite_db::backup::restore(&backup, folder.join("db")).unwrap();
    start(&world);
    ann.link.sync().unwrap();
    assert_ne!(ann.link.info().unwrap().edition, edition);
    let server = world.server();
    assert_eq!(latest(server.database(DB).unwrap().db(), 2).unwrap(), "two");
}

/// The computer loses the last saves it sent. The server has them.
#[test]
fn a_computer_gets_back_what_it_lost() {
    let world = World::new(1);
    let ann = world.pc("ann");
    ann.save(&[1], "one", false);
    let backup = world.dir.path().join("laptop-backup");
    ann.db.backup(&backup).unwrap();
    ann.save(&[2], "two", false);
    let mut ann = ann;
    ann.link.sync().unwrap();
    let Pc {
        name,
        dir,
        login,
        db,
        link,
        ..
    } = ann;
    drop((link, db));
    std::fs::remove_dir_all(dir.join("db")).unwrap();
    infinite_db::backup::restore(&backup, dir.join("db")).unwrap();
    let mut ann = Pc::open(&name, &dir, world.remote(&login), login);
    assert_eq!(ann.latest(2), None);
    ann.link.sync().unwrap();
    assert_eq!(ann.latest(2).unwrap(), "two");
    ann.save(&[3], "three", false);
    assert_eq!(ann.link.sync().unwrap().waiting, 0);
}

/// Every place where a push can stop, one after another.
#[test]
fn a_push_that_stops_anywhere_is_finished() {
    for stop_at in 0..8 {
        let count = Arc::new(AtomicU64::new(u64::MAX));
        let steps = Arc::clone(&count);
        let world = World::with(1, move |options| {
            let steps = Arc::clone(&steps);
            options.testing_step =
                Arc::new(move |step| match steps.fetch_sub(1, Ordering::SeqCst) {
                    0 => Err(std::io::Error::other(format!("stopped before {step}"))),
                    _ => Ok(()),
                });
        });
        let (mut ann, mut bo) = (world.pc("ann"), world.pc("bo"));
        for n in 1..5 {
            ann.save(&[n, n + 1], &format!("save {n}"), false);
        }
        count.store(stop_at, Ordering::SeqCst);
        let first = ann.link.sync();
        if let Err(err) = &first {
            assert_eq!(err.code(), Some(Code::Unavailable));
        }
        // Four imports, and three steps after them.
        assert_eq!(first.is_err(), stop_at < 7, "{stop_at}");
        bo.link.sync().unwrap();
        assert_eq!(commits(&bo.db).len(), 4, "stopped at {stop_at}");
        ann.link.sync().unwrap();
        assert_eq!(bo.link.sync().unwrap().received, 0);
        assert_eq!(contents(&bo.db), contents(&ann.db));
    }
}

#[test]
fn a_server_that_restarts_still_knows_everyone() {
    let world = World::new(1);
    let mut ann = world.pc("ann");
    for round in 0..3 {
        ann.save(&[round], "x", false);
        assert_eq!(ann.link.sync().unwrap().sent, 1);
        stop(&world);
        assert!(Server::init(world.server_dir()).is_err(), "it is in use");
        start(&world);
    }
    let mut bo = world.pc("bo");
    assert_eq!(bo.link.sync().unwrap().received, 3);
}
