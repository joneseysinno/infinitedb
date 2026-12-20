//! One-claim commits from N lanes (local probe).
use infinite_db::options::ReverseIndex;
use infinite_db::{Claim, Database, Kind, NodeId, OpenOptions, RevisionId, SpaceId};
use std::sync::Arc;
use std::time::Instant;

fn run(lanes: u128, index: bool) {
    let dir = tempfile::tempdir().unwrap();
    let opts = OpenOptions {
        reverse_index: if index {
            ReverseIndex::All
        } else {
            ReverseIndex::Only(Default::default())
        },
        checkpoint_commits: std::env::var("CK")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(64),
        // DW=<ms>: durability window (D-050-51).
        durability_window: std::env::var("DW")
            .ok()
            .and_then(|v| v.parse().ok())
            .map(std::time::Duration::from_millis),
        ..OpenOptions::default()
    };
    let db = Arc::new(Database::open_with(dir.path(), opts).unwrap());
    let per = 2000u128;
    let t = Instant::now();
    let hs: Vec<_> = (0..lanes)
        .map(|l| {
            let db = Arc::clone(&db);
            std::thread::spawn(move || {
                let s = db.open_session().unwrap();
                for i in 0..per {
                    let id =
                        (l * per + i + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15_F39C_C060_5CED_C835);
                    db.import_claims(
                        &s,
                        vec![Claim::new(
                            NodeId::from_raw(id),
                            RevisionId::ZERO,
                            SpaceId(1),
                            Kind::new("member"),
                        )],
                    )
                    .unwrap();
                    db.commit(&s).unwrap();
                }
            })
        })
        .collect();
    for h in hs {
        h.join().unwrap();
    }
    let el = t.elapsed().as_secs_f64();
    println!(
        "lanes {lanes} index {index}: {:.0} commits/s",
        (lanes * per) as f64 / el
    );
}
fn main() {
    for index in [true, false] {
        for lanes in [1, 2, 4, 8] {
            run(lanes, index);
        }
    }
}
