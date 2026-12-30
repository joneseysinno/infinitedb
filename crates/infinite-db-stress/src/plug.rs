//! Pull the plug. `scripts/plug.c` stops the writer dead at a chosen fsync,
//! rename, unlink or truncate and keeps a mirror with only what was fsynced.
//! Whatever a commit promised must be in that mirror.

use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::{Command, Stdio};

use infinite_db::InfiniteDb;

use crate::breaks::{groups, missing};
use crate::util::*;

struct Run {
    acked: u64,
    said: String,
}

/// One writer under the shim until operation `at`, 0 for `secs` seconds.
fn write(shim: &str, dir: &Path, shadow: &Path, next: u64, seed: u64, env: &[(&str, u64)]) -> Run {
    let mut child = Command::new(std::env::current_exe().unwrap());
    child
        .args(["writer", dir.to_str().unwrap()])
        .args([next.to_string(), seed.to_string()])
        .env("LD_PRELOAD", shim)
        .env("PLUG_DIR", dir)
        .env("PLUG_SHADOW", shadow)
        .env("WRITER_GOES_ON", "1")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    for (name, value) in env {
        child.env(name, value.to_string());
    }
    let mut child = child.spawn().unwrap();
    let last = BufReader::new(child.stdout.take().unwrap())
        .lines()
        .map_while(Result::ok)
        .last();
    let mut said = String::new();
    std::io::Read::read_to_string(&mut child.stderr.take().unwrap(), &mut said).ok();
    child.wait().unwrap();
    Run {
        acked: last
            .and_then(|line| line.parse::<u64>().ok())
            .map_or(next, |group| group + 1),
        said,
    }
}

fn verdict(shadow: &Path, acked: u64) -> Result<u64, String> {
    if !shadow.exists() {
        return if acked == 0 {
            Ok(0)
        } else {
            Err(format!("{acked} acked and nothing on the disk"))
        };
    }
    let db = InfiniteDb::open(shadow).map_err(|err| format!("does not open: {err}"))?;
    let found = groups(&db)?;
    match missing(&found, acked) {
        Some(group) => Err(format!("acked group {group} of {acked} is gone")),
        None => Ok(found.len() as u64),
    }
}

/// `rounds` worlds of each kind, `workers` at a time.
/// - `power`: the plug is pulled while writing.
/// - `twice`: the program dies, starts again on the same disk, and then the
///   plug is pulled.
/// - `eio`: one fsync fails, the program goes on, then the plug is pulled.
pub fn run(shim: &str, rounds: u64) -> bool {
    println!("\n# plug: {rounds} rounds of each kind");
    let mut good = true;
    for kind in ["power", "twice", "eio"] {
        let next = std::sync::atomic::AtomicU64::new(0);
        let bad = std::sync::Mutex::new(Vec::new());
        let commits = std::sync::atomic::AtomicU64::new(0);
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| {
                    loop {
                        // `SEED=n` with 1 round replays one of them.
                        let from = std::env::var("SEED").map_or(0, |n| n.parse().unwrap());
                        let seed = from + next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        if seed >= from + rounds {
                            return;
                        }
                        let world = tempfile::tempdir().unwrap();
                        let (dir, shadow) = (world.path().join("db"), world.path().join("disk"));
                        let mut rng = Rng(seed ^ 0x9106);
                        let at = 1 + rng.below(400);
                        let mut env = vec![("PLUG_AT", at)];
                        if kind == "eio" {
                            env = vec![
                                ("PLUG_AT", at + 200),
                                ("PLUG_FAIL", 1 + rng.below(at)),
                                ("PLUG_PAGE", 128),
                            ];
                        }
                        let mut run = write(shim, &dir, &shadow, 0, seed, &env);
                        if kind == "twice" {
                            let first = run.acked;
                            let env = [("PLUG_AT", 1 + rng.below(100))];
                            run = write(shim, &dir, &shadow, first, seed + 1, &env);
                        }
                        commits.fetch_add(run.acked, std::sync::atomic::Ordering::Relaxed);
                        let found = verdict(&shadow, run.acked);
                        if let Err(why) = found {
                            let said: String = run.said.chars().take(300).collect();
                            bad.lock().unwrap().push((seed, why, said));
                        }
                    }
                });
            }
        });
        let mut bad = bad.into_inner().unwrap();
        bad.sort();
        println!(
            "  {kind}: {} commits returned, {} of {rounds} rounds lost something",
            commits.into_inner(),
            bad.len()
        );
        for (seed, why, said) in bad.iter().take(5) {
            println!("    BAD seed {seed}: {why} {said}");
        }
        good &= bad.is_empty();
    }
    good
}
