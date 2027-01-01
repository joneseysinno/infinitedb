//! The server as a program, and what its administrator does.

use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use infinite_db_server::{Options, Server, http, restore};
use infinite_db_sync::files::write_atomic;
use infinite_db_sync::protocol::{
    Access, BackupMade, ChangeDatabase, CodeMade, DatabaseInfo, LoginInfo, NewCode, NewDatabase,
};
use infinite_db_sync::{Method, Remote};
use serde_json::Value;
use tokio::net::TcpListener;

const USAGE: &str = "\
Keeps the shared copies of many infinite-db databases.

On the server:
  infinite-db-server init DATA LOGIN-FILE
      Make a data folder, and write its administrator's login to a file.
  infinite-db-server serve DATA [--listen 127.0.0.1:8420] [--backups FOLDER]
      Answer requests. Plain HTTP: put HTTPS in front of it.
  infinite-db-server restore DATA NAME BACKUP
      Put a backup in the place of a database. Stop the server first.

From anywhere, as an administrator (URL such as https://sync.example.com):
  infinite-db-server admin URL LOGIN-FILE databases
  infinite-db-server admin URL LOGIN-FILE create NAME
  infinite-db-server admin URL LOGIN-FILE backup NAME
  infinite-db-server admin URL LOGIN-FILE recovered NAME
      After a restore, when every computer has synced.
  infinite-db-server admin URL LOGIN-FILE logins
  infinite-db-server admin URL LOGIN-FILE code WHO [NAME | NAME:read]...
      [--admin] [--replaces LOGIN-ID]
      Make a code that a computer trades for a login, once, within a day.
  infinite-db-server admin URL LOGIN-FILE token WHO [NAME:read | NAME:web]...
      [--spaces 1,2] [--kinds a,b]
      Make a login for a program without a database of its own, and print what
      it sends behind `Bearer `. With :web it may save too. It sees only the
      spaces and kinds that are named, when there are some.
  infinite-db-server admin URL LOGIN-FILE revoke LOGIN-ID
";

type Outcome = Result<(), Box<dyn Error>>;

fn main() -> std::process::ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let outcome = match &args[..] {
        ["init", data, login] => init(data, Path::new(login)),
        ["serve", data, rest @ ..] => serve(data, rest),
        ["restore", data, name, backup] => put_back(data, name, backup),
        ["admin", url, login, rest @ ..] => admin(url, Path::new(login), rest),
        _ => {
            eprint!("{USAGE}");
            return 2.into();
        }
    };
    match outcome {
        Ok(()) => 0.into(),
        Err(err) => {
            eprintln!("infinite-db-server: {err}");
            1.into()
        }
    }
}

fn init(data: &str, login_file: &Path) -> Outcome {
    if login_file.exists() {
        return Err(format!("{} is there already", login_file.display()).into());
    }
    let login = Server::init(data)?;
    write_atomic(login_file, &serde_json::to_vec_pretty(&login)?)?;
    println!("The administrator's login is in {}.", login_file.display());
    println!("It is the only copy. Keep it off the server.");
    Ok(())
}

/// The value after `flag`, which may come once.
fn flag<'a>(args: &mut Vec<&'a str>, flag: &str) -> Result<Option<&'a str>, String> {
    let Some(at) = args.iter().position(|arg| *arg == flag) else {
        return Ok(None);
    };
    args.remove(at);
    match at < args.len() {
        true => Ok(Some(args.remove(at))),
        false => Err(format!("{flag} needs a value")),
    }
}

fn serve(data: &str, args: &[&str]) -> Outcome {
    let mut args = args.to_vec();
    let listen = flag(&mut args, "--listen")?.unwrap_or("127.0.0.1:8420");
    let backups = flag(&mut args, "--backups")?.map(PathBuf::from);
    let backups = backups.unwrap_or_else(|| Path::new(data).join("backups"));
    if let Some(unknown) = args.first() {
        return Err(format!("{unknown} is not an option").into());
    }
    let server = Arc::new(Server::open(data, Options::new(backups))?);
    let runtime = tokio::runtime::Runtime::new()?;
    runtime.block_on(async {
        let listener = TcpListener::bind(listen).await?;
        println!("listening on http://{}", listener.local_addr()?);
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let served = http::serve(server, listener, async {
            let _ = stopped.await;
        });
        let asked = async {
            asked_to_stop().await;
            let _ = stop.send(());
            // Who waits for news would keep it up for longer.
            tokio::time::sleep(Duration::from_secs(5)).await;
        };
        tokio::select! {
            served = served => served,
            () = asked => Ok(()),
        }
    })?;
    Ok(())
}

async fn asked_to_stop() {
    let interrupt = tokio::signal::ctrl_c();
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut terminate = signal(SignalKind::terminate()).expect("a signal handler");
        tokio::select! {
            _ = interrupt => {}
            _ = terminate.recv() => {}
        }
    }
    #[cfg(not(unix))]
    let _ = interrupt.await;
}

fn put_back(data: &str, name: &str, backup: &str) -> Outcome {
    let aside = restore(Path::new(data), name, Path::new(backup))?;
    println!(
        "Done. The database that was there is now {}.",
        aside.display()
    );
    println!("Start the server, let every computer sync, then run `admin ... recovered {name}`.");
    Ok(())
}

/// `NAME` to sync with, `NAME:read` or `NAME:web`.
fn granted(arg: &str) -> (String, Access) {
    match arg.rsplit_once(':') {
        Some((name, "read")) => (name.to_string(), Access::read()),
        Some((name, "web")) => (name.to_string(), Access::web()),
        _ => (arg.to_string(), Access::write()),
    }
}

fn admin(url: &str, login_file: &Path, args: &[&str]) -> Outcome {
    let login = serde_json::from_slice(&std::fs::read(login_file)?)?;
    let remote = Remote::connect(url, &login)?;
    let nothing = Value::Null;
    match args {
        ["databases"] => {
            let all: Vec<DatabaseInfo> =
                remote.call(Method::Get, "/v1/admin/databases", &nothing)?;
            all.iter()
                .for_each(|database| println!("{}", database.name));
        }
        ["create", name] => {
            let database = NewDatabase {
                name: name.to_string(),
            };
            let _: Value = remote.call(Method::Post, "/v1/admin/databases", &database)?;
        }
        ["backup", name] => {
            let path = format!("/v1/admin/databases/{name}/backup");
            let made: BackupMade = remote.call(Method::Post, &path, &nothing)?;
            println!("{} ({} bytes)", made.folder, made.bytes);
            if !made.damaged.is_empty() {
                let damaged = made.damaged.join(", ");
                return Err(format!("damaged, keep older backups: {damaged}").into());
            }
        }
        ["recovered", name] => {
            let change = ChangeDatabase {
                recovering: Some(false),
                max_ahead_ms: None,
            };
            let path = format!("/v1/admin/databases/{name}");
            let _: Value = remote.call(Method::Post, &path, &change)?;
        }
        ["logins"] => {
            let all: Vec<LoginInfo> = remote.call(Method::Get, "/v1/admin/logins", &nothing)?;
            for login in all {
                let mut what: Vec<String> = Vec::new();
                what.extend(login.revoked.then(|| "revoked".into()));
                what.extend(login.admin.then(|| "administrator".into()));
                for (name, access) in login.databases {
                    let how = match (access.write, access.web) {
                        (true, _) => "",
                        (false, true) => ":web",
                        (false, false) => ":read",
                    };
                    let part = if access.is_whole() { "" } else { " (a part)" };
                    what.push(format!("{name}{how}{part}"));
                }
                println!("{}  {}  {}", login.id, login.name, what.join(", "));
            }
        }
        ["code", who, rest @ ..] => {
            let mut rest = rest.to_vec();
            let replaces = flag(&mut rest, "--replaces")?.map(str::to_string);
            let count = rest.len();
            rest.retain(|arg| *arg != "--admin");
            let admin = rest.len() < count;
            let databases = rest.iter().map(|arg| granted(arg)).collect();
            let code = NewCode {
                name: who.to_string(),
                databases,
                admin,
                replaces,
                valid_for_ms: None,
            };
            let made: CodeMade = remote.call(Method::Post, "/v1/admin/codes", &code)?;
            println!("{}", made.code);
        }
        ["token", who, rest @ ..] => {
            let mut rest = rest.to_vec();
            let list = |text: &str| text.split(',').map(str::to_string).collect::<Vec<_>>();
            let spaces = flag(&mut rest, "--spaces")?.map(list);
            let spaces = spaces.map(|all| all.iter().map(|n| n.parse()).collect());
            let spaces: Option<BTreeSet<u64>> = spaces.transpose()?;
            let kinds = flag(&mut rest, "--kinds")?.map(list);
            let kinds: Option<BTreeSet<String>> = kinds.map(|all| all.into_iter().collect());
            let mut databases = BTreeMap::new();
            for arg in rest {
                let (name, mut access) = granted(arg);
                if access.write {
                    let why = "say what it may do, as in";
                    return Err(format!("{arg}: {why} {arg}:read or {arg}:web").into());
                }
                access.spaces.clone_from(&spaces);
                access.kinds.clone_from(&kinds);
                databases.insert(name, access);
            }
            let code = NewCode {
                name: who.to_string(),
                databases,
                admin: false,
                replaces: None,
                valid_for_ms: None,
            };
            let made: CodeMade = remote.call(Method::Post, "/v1/admin/codes", &code)?;
            println!("{}", Remote::enrol(url, &made.code)?.token());
        }
        ["revoke", id] => {
            let path = format!("/v1/admin/logins/{id}");
            let _: Value = remote.call(Method::Delete, &path, &nothing)?;
        }
        _ => return Err(format!("not a command\n\n{USAGE}").into()),
    }
    Ok(())
}
