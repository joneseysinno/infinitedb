//! Syncs one database folder from the command line.

use std::error::Error;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use infinite_db::InfiniteDb;
use infinite_db_sync::files::write_atomic;
use infinite_db_sync::{Link, Remote, SyncError, SyncReport};

const USAGE: &str = "\
Keeps an infinite-db database in step with its copy on an infinite-db-server.

  infinite-db-sync enrol URL CODE LOGIN-FILE
      Trade a code from the administrator for this computer's login.
  infinite-db-sync sync URL LOGIN-FILE NAME FOLDER [--follow]
      Sync the database in FOLDER with the server's NAME. An empty or missing
      FOLDER becomes a copy. --follow goes on until it is stopped.
  infinite-db-sync put URL LOGIN-FILE NAME FOLDER FILE
  infinite-db-sync get URL LOGIN-FILE NAME FOLDER HASH FILE
      Store a file beside the server's database, and fetch one.

What the sync remembers is in FOLDER.sync. Close the program that uses FOLDER
first: one process has a database open at a time.
";

type Outcome = Result<(), Box<dyn Error>>;

fn main() -> std::process::ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let outcome = match &args[..] {
        ["enrol", url, code, login] => enrol(url, code, Path::new(login)),
        ["sync", url, login, name, folder] => sync(url, login, name, folder, false),
        ["sync", url, login, name, folder, "--follow"] => sync(url, login, name, folder, true),
        ["put", url, login, name, folder, file] => put(url, login, name, folder, file),
        ["get", url, login, name, folder, hash, file] => get(url, login, name, folder, hash, file),
        _ => {
            eprint!("{USAGE}");
            return 2.into();
        }
    };
    match outcome {
        Ok(()) => 0.into(),
        Err(err) => {
            eprintln!("infinite-db-sync: {err}");
            1.into()
        }
    }
}

fn enrol(url: &str, code: &str, file: &Path) -> Outcome {
    if file.exists() {
        return Err(format!("{} is there already", file.display()).into());
    }
    let login = Remote::enrol(url, code)?;
    write_atomic(file, &serde_json::to_vec_pretty(&login)?)?;
    println!("This computer's login is in {}.", file.display());
    Ok(())
}

fn open(url: &str, login: &str, name: &str, folder: &str) -> Result<Link, Box<dyn Error>> {
    let login = serde_json::from_slice(&std::fs::read(login)?)?;
    let remote = Remote::connect(url, &login)?;
    let folder = folder.trim_end_matches(['/', '\\']);
    let db = Arc::new(InfiniteDb::open(folder)?);
    Ok(Link::open(remote, name, db, format!("{folder}.sync"))?)
}

fn tell(report: &SyncReport) {
    let SyncReport {
        sent,
        received,
        waiting,
        ..
    } = report;
    println!("sent {sent}, received {received}, waiting {waiting}");
    if let Some(refused) = &report.refused {
        println!("the server did not take a save: {}", refused.reason.message);
    }
    if report.clock_ahead_ms.abs() > 60_000 {
        let seconds = report.clock_ahead_ms / 1000;
        println!("this computer's clock is {seconds} seconds ahead of the server's");
    }
}

fn sync(url: &str, login: &str, name: &str, folder: &str, follow: bool) -> Outcome {
    let mut link = open(url, login, name, folder)?;
    let mut pause = Duration::from_secs(1);
    loop {
        let done = link.sync().and_then(|report| {
            if !follow || report.sent + report.received > 0 || report.refused.is_some() {
                tell(&report);
            }
            match follow {
                true => link.wait(Duration::from_secs(25)).map(|_| ()),
                false => Ok(()),
            }
        });
        match done {
            Ok(()) => pause = Duration::from_secs(1),
            // What time may mend.
            Err(err @ SyncError::Offline(_)) if follow => {
                eprintln!("{err}; trying again in {} seconds", pause.as_secs());
                std::thread::sleep(pause);
                pause = (pause * 2).min(Duration::from_secs(60));
            }
            Err(err) => return Err(err.into()),
        }
        if !follow {
            return Ok(());
        }
    }
}

fn put(url: &str, login: &str, name: &str, folder: &str, file: &str) -> Outcome {
    let bytes = std::fs::read(file)?;
    println!("{}", open(url, login, name, folder)?.put_file(bytes)?);
    Ok(())
}

fn get(url: &str, login: &str, name: &str, folder: &str, hash: &str, file: &str) -> Outcome {
    let bytes = open(url, login, name, folder)?.get_file(hash)?;
    let bytes = bytes.ok_or("the server does not have that file")?;
    Ok(write_atomic(Path::new(file), &bytes)?)
}
