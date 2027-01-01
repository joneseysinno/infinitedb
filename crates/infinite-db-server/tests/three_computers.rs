//! Three computers edit without the network, sync when they can, crash, lose
//! answers and have wrong clocks. In the end all have everything.

mod common;

use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use common::*;
use infinite_db_server::{Options, Server};
use infinite_db_sync::SyncError;
use infinite_db_sync::protocol::Code;

const MINUTE: u64 = 60_000;
const IDS: u128 = 40;

/// Let the server stop before one in so many steps of storing a push.
fn stumbling(options: &mut Options, one_in: &Arc<AtomicU64>, seed: u64) {
    let one_in = Arc::clone(one_in);
    let rng = std::sync::Mutex::new(Rng(seed));
    options.testing_step = Arc::new(move |step| {
        let one_in = one_in.load(Ordering::SeqCst);
        if one_in > 0 && rng.lock().unwrap().below(one_in) == 0 {
            return Err(io::Error::other(format!("stopped before {step}")));
        }
        Ok(())
    });
}

/// The server's process is killed.
fn kill_server(world: &World, options: Options) {
    let server = world.net.take();
    // Opening it may stumble as well, over a push it has to finish.
    let hosted = std::iter::repeat_with(|| server.database(DB)).find_map(Result::ok);
    forget(hosted.unwrap().db());
    server.testing_unlock();
    std::mem::forget(server);
    world
        .net
        .set(Some(Server::open(world.server_dir(), options).unwrap()));
}

fn run(seed: u64) {
    let mut rng = Rng(seed * 7919 + 1);
    let stumbles = Arc::new(AtomicU64::new(25));
    let world = World::with(seed + 1, |options| stumbling(options, &stumbles, seed + 5));
    let mut pcs: Vec<Option<Pc>> = ["ann", "bo", "cy"]
        .map(|name| Some(world.pc(name)))
        .into_iter()
        .collect();
    world.net.loses.store(12, Ordering::SeqCst);
    // One is right, one is two minutes fast, and one twenty: more than the
    // server takes.
    let ahead = [0, 2 * MINUTE, 20 * MINUTE];
    let mut made: BTreeMap<String, usize> = BTreeMap::new();
    let (mut late, mut lost) = (0, 0);
    for turn in 0..300 {
        let who = rng.below(3) as usize;
        let now = world.now.fetch_add(rng.below(3_000), Ordering::SeqCst);
        let pc = pcs[who].as_ref().unwrap();
        match rng.below(20) {
            0..12 => {
                pc.clock_at(now + ahead[who]);
                let count = 1 + rng.below(5) as u128;
                let first = 1 + rng.below(IDS as u64 - 5) as u128;
                let ids: Vec<u128> = (first..first + count).collect();
                let text = format!("{} {turn}", pc.name);
                pc.save(&ids, &text, rng.below(6) == 0);
                made.insert(text, ids.len() + 1);
            }
            12..18 => match pcs[who].as_mut().unwrap().link.sync() {
                Ok(report) => {
                    if let Some(refused) = report.refused {
                        assert_eq!(refused.reason.code, Code::ClockAhead);
                        assert!(report.waiting > 0);
                        late += 1;
                    }
                }
                Err(SyncError::Offline(_)) => lost += 1,
                Err(err) if err.code() == Some(Code::Unavailable) => lost += 1,
                Err(err) => panic!("{err}"),
            },
            18 => pcs[who] = pcs[who].take().map(Pc::die),
            _ => {
                let mut options = world.options();
                stumbling(&mut options, &stumbles, seed + turn);
                kill_server(&world, options);
            }
        }
    }
    assert!(
        late > 0 && lost > 0,
        "seed {seed} tried nothing: {late} {lost}"
    );

    // The network is good again, and time passes.
    world.net.loses.store(0, Ordering::SeqCst);
    stumbles.store(0, Ordering::SeqCst);
    world.now.fetch_add(60 * MINUTE, Ordering::SeqCst);
    for _ in 0..2 {
        for pc in pcs.iter_mut().flatten() {
            let report = pc.link.sync().unwrap();
            assert_eq!((report.refused, report.waiting), (None, 0));
        }
    }
    let server = world.server().database(DB).unwrap();
    let everything = contents(server.db());
    let latest = shown(server.db(), IDS);
    for pc in pcs.iter_mut().flatten() {
        assert_eq!(contents(&pc.db), everything, "seed {seed}, {}", pc.name);
        assert_eq!(shown(&pc.db, IDS), latest, "seed {seed}, {}", pc.name);
        // No save is missing, in two parts, or here twice.
        let found = commits(&pc.db);
        let expected = made.iter().map(|(text, n)| (text.clone(), vec![*n]));
        assert_eq!(found, expected.collect(), "seed {seed}, {}", pc.name);
        // And there is nothing left to say.
        let idle = pc.link.sync().unwrap();
        assert_eq!((idle.sent, idle.received), (0, 0));
    }
}

/// `INFINITE_DB_SYNC_SEEDS=40-80` tries others.
#[test]
fn all_end_equal_and_no_save_is_lost() {
    let seeds = std::env::var("INFINITE_DB_SYNC_SEEDS").unwrap_or("1-4".into());
    let (first, last) = seeds.split_once('-').expect("first-last");
    let next = AtomicU64::new(first.parse().unwrap());
    let last = last.parse().unwrap();
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                loop {
                    match next.fetch_add(1, Ordering::SeqCst) {
                        seed if seed <= last => run(seed),
                        _ => break,
                    }
                }
            });
        }
    });
}
