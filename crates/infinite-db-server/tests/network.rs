//! The real program, over real connections.

mod common;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use common::{DB, commits, contents, note};
use infinite_db::{CommitNote, InfiniteDb};
use infinite_db_sync::protocol::{Code, Login};
use infinite_db_sync::{Connector, Http, Link, Method, Remote, Request, SyncError, Transport};
use serde_json::{Value, json};

struct Running {
    dir: tempfile::TempDir,
    child: Child,
    url: String,
}

fn program() -> Command {
    Command::new(env!("CARGO_BIN_EXE_infinite-db-server"))
}

fn launch(dir: &std::path::Path, listen: &str) -> (Child, String) {
    let mut child = program()
        .arg("serve")
        .arg(dir.join("data"))
        .args(["--listen", listen])
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut line = String::new();
    let out = child.stdout.take().unwrap();
    BufReader::new(out).read_line(&mut line).unwrap();
    let url = line
        .trim()
        .strip_prefix("listening on ")
        .unwrap()
        .to_string();
    (child, url)
}

impl Running {
    fn start() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let made = program()
            .arg("init")
            .args([dir.path().join("data"), dir.path().join("admin")])
            .output()
            .unwrap();
        assert!(made.status.success());
        let (child, url) = launch(dir.path(), "127.0.0.1:0");
        let running = Self { dir, child, url };
        running.admin(&["create", DB]);
        running
    }

    fn admin(&self, args: &[&str]) -> String {
        let done = program()
            .args(["admin", &self.url])
            .arg(self.dir.path().join("admin"))
            .args(args)
            .output()
            .unwrap();
        let err = String::from_utf8_lossy(&done.stderr);
        assert!(done.status.success(), "{args:?}: {err}");
        String::from_utf8(done.stdout).unwrap().trim().to_string()
    }

    fn login(&self, name: &str) -> Login {
        let code = self.admin(&["code", name, DB]);
        Remote::enrol(&self.url, &code).unwrap()
    }

    fn pc(&self, name: &str) -> (Arc<InfiniteDb>, Connector) {
        let remote = Remote::connect(&self.url, &self.login(name)).unwrap();
        let dir = self.dir.path().join(name);
        let db = Arc::new(InfiniteDb::open(&dir).unwrap());
        let mut connector = Connector::new(remote);
        connector
            .keep(DB, Arc::clone(&db), dir.with_extension("sync"))
            .unwrap();
        (db, connector)
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn save(db: &InfiniteDb, id: u128, text: &str) {
    let session = db.open_session().unwrap();
    db.assert_claims(&session, vec![note(id, 1, text), note(id + 1, 1, text)])
        .unwrap();
    db.commit_with(&session, &CommitNote::new(text)).unwrap();
}

fn only(connector: &mut Connector) -> &mut Link {
    connector.link(DB).unwrap()
}

/// Four computers save and sync at the same time, and the server is killed
/// again and again while they do.
#[test]
fn computers_sync_at_once_while_the_server_is_killed() {
    let mut running = Running::start();
    let mut pcs: Vec<_> = (0..4).map(|n| running.pc(&format!("pc{n}"))).collect();
    let address = running.url.strip_prefix("http://").unwrap().to_string();
    std::thread::scope(|scope| {
        let workers: Vec<_> = pcs
            .iter_mut()
            .enumerate()
            .map(|(n, (db, connector))| {
                scope.spawn(move || {
                    for round in 0..40 {
                        save(db, (round * 7 + n as u128) % 30, &format!("{n} {round}"));
                        match only(connector).sync() {
                            Ok(_) | Err(SyncError::Offline(_)) => {}
                            Err(err) if err.code() == Some(Code::Unavailable) => {}
                            Err(err) => panic!("{err}"),
                        }
                        std::thread::sleep(Duration::from_millis(20));
                    }
                })
            })
            .collect();
        while !workers.iter().all(|worker| worker.is_finished()) {
            std::thread::sleep(Duration::from_millis(300));
            running.child.kill().unwrap();
            running.child.wait().unwrap();
            running.child = launch(running.dir.path(), &address).0;
        }
    });
    for _ in 0..2 {
        for (_, connector) in &mut pcs {
            for (name, outcome) in connector.sync_all() {
                assert_eq!(outcome.unwrap().waiting, 0, "{name}");
            }
        }
    }
    let everything = contents(&pcs[0].0);
    for (db, _) in &pcs {
        assert_eq!(contents(db), everything);
        let commits = commits(db);
        assert_eq!(commits.len(), 160);
        assert!(commits.values().all(|sizes| sizes == &[3]), "{commits:?}");
    }
}

#[test]
fn who_waits_hears_of_a_save_at_once() {
    let running = Running::start();
    let ((ann, mut anns), (bo, mut bos)) = (running.pc("ann"), running.pc("bo"));
    only(&mut anns).sync().unwrap();
    only(&mut bos).sync().unwrap();
    std::thread::scope(|scope| {
        let waiting = scope.spawn(|| {
            let start = Instant::now();
            let news = only(&mut bos).wait(Duration::from_secs(20)).unwrap();
            (news, start.elapsed())
        });
        std::thread::sleep(Duration::from_millis(500));
        save(&ann, 1, "now");
        only(&mut anns).sync().unwrap();
        let (news, took) = waiting.join().unwrap();
        assert!(news && took >= Duration::from_millis(400) && took < Duration::from_secs(10));
    });
    only(&mut bos).sync().unwrap();
    assert_eq!(contents(&ann), contents(&bo));
    // Nothing new: it waits as long as it was told, and no longer.
    assert!(!only(&mut bos).wait(Duration::from_millis(200)).unwrap());

    let hash = only(&mut anns).put_file(vec![7; 3 << 20]).unwrap();
    let file = only(&mut bos).get_file(&hash).unwrap();
    assert_eq!(file.unwrap(), vec![7; 3 << 20]);

    let logins = running.admin(&["logins"]);
    let line = logins.lines().find(|line| line.contains("ann")).unwrap();
    running.admin(&["revoke", line.split(' ').next().unwrap()]);
    let err = only(&mut anns).sync().unwrap_err();
    assert_eq!(err.code(), Some(Code::Unauthorized));
}

/// The first line of the answer to `request`.
fn raw(url: &str, request: &str) -> String {
    let mut stream = TcpStream::connect(url.strip_prefix("http://").unwrap()).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    stream.write_all(request.as_bytes()).unwrap();
    let mut answer = Vec::new();
    let mut part = [0; 1024];
    while !answer.contains(&b'\n') {
        match stream.read(&mut part).unwrap() {
            0 => break,
            n => answer.extend_from_slice(&part[..n]),
        }
    }
    let text = String::from_utf8_lossy(&answer);
    text.lines().next().unwrap_or_default().to_string()
}

/// A stranger is turned away before the body, and a body before it arrives.
#[test]
fn a_large_body_is_refused_before_it_is_sent() {
    let running = Running::start();
    let login = running.login("ann");
    let path = format!("/v1/db/{DB}/saves");
    let post = |token: &str, length: &str| {
        let head = format!("POST {path} HTTP/1.1\r\nHost: x\r\n{token}{length}\r\n");
        raw(&running.url, &head)
    };
    let token = format!("Authorization: Bearer {}\r\n", login.token());
    let gib = "Content-Length: 1073741824\r\n";
    assert!(post("", gib).contains(" 401 "));
    assert!(post("Authorization: Bearer x.y\r\n", gib).contains(" 401 "));
    assert!(post(&token, gib).contains(" 413 "));
    assert!(post(&token, "").contains(" 400 "));
    assert!(post(&token, "Transfer-Encoding: chunked\r\n").contains(" 400 "));
    let enrol = format!("POST /v1/enrol HTTP/1.1\r\nHost: x\r\n{gib}\r\n");
    assert!(raw(&running.url, &enrol).contains(" 413 "));
    assert!(raw(&running.url, "nonsense\r\n\r\n").contains(" 400 "));
}

#[test]
fn a_login_is_not_sent_in_the_clear() {
    for url in [
        "http://example.com",
        "example.com",
        "ftp://x",
        "http://127.0.0.1.example.com",
    ] {
        assert!(Http::new(url).is_err(), "{url}");
    }
    for url in [
        "https://example.com",
        "http://127.0.0.1:8420",
        "http://localhost",
    ] {
        assert!(Http::new(url).is_ok(), "{url}");
    }
}

/// A program sends each save until it hears that it is done, while the server
/// is killed again and again. Every save is there, once.
#[test]
fn a_program_saves_once_while_the_server_is_killed() {
    let mut running = Running::start();
    let token = running.admin(&["token", "script", &format!("{DB}:web")]);
    let address = running.url.strip_prefix("http://").unwrap().to_string();
    let url = running.url.clone();
    std::thread::scope(|scope| {
        let workers: Vec<_> = (0..3)
            .map(|who| {
                let (url, token) = (url.clone(), token.clone());
                scope.spawn(move || {
                    let http = Http::new(&url).unwrap();
                    for n in 0..60 {
                        let body = json!({"retry_key": format!("{who} {n}"), "changes": [
                            {"space": 1, "kind": "row", "bytes": ""},
                            {"space": 1, "kind": "row", "bytes": ""}]});
                        let request = Request {
                            method: Method::Post,
                            path: format!("/v1/db/{DB}/changes"),
                            token: Some(token.clone()),
                            body: body.to_string().into_bytes(),
                        };
                        loop {
                            match http.send(&request).map(|answer| answer.status) {
                                Ok(200) => break,
                                Ok(503) | Err(_) => std::thread::sleep(Duration::from_millis(20)),
                                Ok(status) => panic!("{status}"),
                            }
                        }
                        std::thread::sleep(Duration::from_millis(15));
                    }
                })
            })
            .collect();
        while !workers.iter().all(|worker| worker.is_finished()) {
            std::thread::sleep(Duration::from_millis(250));
            running.child.kill().unwrap();
            running.child.wait().unwrap();
            running.child = launch(running.dir.path(), &address).0;
        }
    });
    let answer = Http::new(&url).unwrap().send(&Request {
        method: Method::Get,
        path: format!("/v1/db/{DB}/records?space=1&limit=1000"),
        token: Some(token),
        body: Vec::new(),
    });
    let all: Value = serde_json::from_slice(&answer.unwrap().body).unwrap();
    let records = all["records"].as_array().unwrap();
    assert_eq!(records.len(), 360);
    let moment = all["moment"].as_str().unwrap();
    assert!(moment.ends_with(".180"), "{moment}");
}

/// `examples/infinite_db.py` beside a computer that syncs: they read the same.
#[test]
fn a_python_script_reads_and_saves() {
    let python = |args: &[&str], token: &str, url: &str| {
        let mut python = Command::new("python3");
        python
            .args(args)
            .current_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/examples"));
        python
            .env("INFINITE_DB_URL", url)
            .env("INFINITE_DB_TOKEN", token);
        python.env("PYTHONDONTWRITEBYTECODE", "1").output()
    };
    if python(&["-c", ""], "", "").is_err() {
        eprintln!("skipped: no python3 here");
        return;
    }
    let running = Running::start();
    let run = |args: &[&str], token: &str| {
        let done = python(args, token, &running.url).unwrap();
        let err = String::from_utf8_lossy(&done.stderr).to_string();
        (
            String::from_utf8(done.stdout)
                .unwrap()
                .replace("\r\n", "\n"),
            err,
        )
    };
    let (ann, mut anns) = running.pc("ann");
    let writer = running.admin(&["token", "script", &format!("{DB}:web"), "--spaces", "7"]);
    let reader = running.admin(&["token", "sheet", &format!("{DB}:read"), "--kinds", "beam"]);
    let script = format!(
        r#"
from infinite_db import Conflict, Database
db = Database("{DB}")
db.describe(7, "beam", "json", tags={{"1": "floor"}})
beam = {{"space": 7, "kind": "beam", "value": {{"mark": "B1", "size": "W10x22"}}, "tags": {{"floor": 2}}}}
saved = db.save([beam, dict(beam, value={{"mark": "B2", "size": "=W12x26"}})], note="from a script")
b1 = db.record(saved[0]["id"])
new = dict(beam, id=b1["id"], based_on=b1["revision"], value=dict(b1["value"], size="W10x30"))
db.save([new])
try:
    db.save([new])
    print("nobody was told")
except Conflict as told:
    assert told.current == db.record(b1["id"])["revision"]
print(sorted((r["value"]["mark"], r["value"]["size"]) for r in db.records(7, "beam", tag="floor", value=2)))
"#
    );
    let (out, err) = run(&["-c", &script], &writer);
    assert_eq!(out, "[('B1', 'W10x30'), ('B2', '=W12x26')]\n", "{err}");

    let (table, err) = run(&["infinite_db.py", DB, "7", "beam"], &reader);
    let mut rows: Vec<&str> = table.lines().skip(1).collect();
    rows.sort_by_key(|row| row.contains("B2"));
    assert!(
        table.starts_with("\u{feff}id,mark,size,floor\n"),
        "{table}{err}"
    );
    assert!(rows[0].ends_with(",B1,W10x30,2") && rows[1].ends_with(",B2,'=W12x26,2"));
    only(&mut anns).sync().unwrap();
    for row in rows {
        let (id, rest) = row.split_once(',').unwrap();
        let id = infinite_db::NodeId::from_raw(u128::from_str_radix(id, 16).unwrap());
        let claim = ann.fetch_latest(id, infinite_db::ReadView::Live).unwrap();
        let value: Value = serde_json::from_slice(claim.payload()).unwrap();
        let text = |name: &str| value[name].as_str().unwrap().to_string();
        let size = text("size").replace('=', "'=");
        assert_eq!(rest, format!("{},{size},2", text("mark")));
    }
    // Nothing of another kind, and no word that it is there.
    save(&ann, 1, "private");
    only(&mut anns).sync().unwrap();
    let (out, _) = run(&["infinite_db.py", DB, "1", "note"], &reader);
    assert_eq!(out, "\u{feff}id\n");

    let logins = running.admin(&["logins"]);
    assert!(
        logins.contains(&format!("script  {DB}:web (a part)")),
        "{logins}"
    );
}
