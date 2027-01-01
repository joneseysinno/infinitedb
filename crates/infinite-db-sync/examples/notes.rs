//! The smallest program to sync: a database of notes.
//!
//! ```sh
//! cargo run -p infinite-db-sync --example notes FOLDER          # show them
//! cargo run -p infinite-db-sync --example notes FOLDER "hello"  # add one
//! infinite-db-sync sync URL LOGIN-FILE NAME FOLDER
//! ```

use infinite_db::{Claim, InfiniteDb, Kind, NodeId, RevisionId, SpaceId};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let (folder, text) = match &args[..] {
        [folder] => (folder, None),
        [folder, text] => (folder, Some(text)),
        _ => return Err("notes FOLDER [TEXT]".into()),
    };
    let db = InfiniteDb::open(folder)?;
    if let Some(text) = text {
        // An id that no other computer picks at the same time.
        let id = NodeId::from_raw(u128::from_ne_bytes(random()));
        let note = Claim::new(id, RevisionId::ZERO, SpaceId(1), Kind::new("note"));
        let session = db.open_session()?;
        db.assert_claims(&session, vec![note.with_payload(text.clone().into_bytes())])?;
        db.commit(&session)?;
    }
    for note in db.inner().export_claims() {
        println!("{}", String::from_utf8_lossy(note.payload()));
    }
    Ok(())
}

fn random() -> [u8; 16] {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes).expect("the system has random numbers");
    bytes
}
