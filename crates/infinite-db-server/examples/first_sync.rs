//! How long the first sync of a database with many saves takes, and what the
//! server needs for it. `first_sync [SAVES] [PART]`: with PART, PART saves
//! are made and sent at a time, and the time of each round shows whether it grows.

use std::io;
use std::sync::Arc;
use std::time::Instant;

use infinite_db::{Claim, InfiniteDb, Kind, NodeId, RevisionId, SpaceId};
use infinite_db_server::{Options, Server};
use infinite_db_sync::protocol::{Access, CodeMade, NewCode};
use infinite_db_sync::{Link, Method, Remote, Request, Response, Transport};

struct Direct(Server);

impl Transport for Direct {
    fn send(&self, request: &Request) -> io::Result<Response> {
        let login = request
            .token
            .as_ref()
            .and_then(|token| self.0.identify(token).ok());
        let (path, query) = request.path.split_once('?').unwrap_or((&request.path, ""));
        let (body, method) = (&request.body, request.method);
        let answer = self.0.handle(login.as_deref(), method, path, query, body);
        Ok(Response {
            status: answer.status,
            body: answer.body,
        })
    }
}

fn memory() -> String {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let line = status.lines().find(|line| line.starts_with("VmRSS"));
    let kb: u64 = line
        .and_then(|l| l.split_whitespace().nth(1)?.parse().ok())
        .unwrap_or(0);
    format!("{} MB", kb / 1024)
}

fn main() {
    let mut args = std::env::args()
        .skip(1)
        .map(|a| a.parse::<usize>().expect("a number"));
    let saves = args.next().unwrap_or(8_000);
    let part = args.next().unwrap_or(saves);
    let ids = args.next().unwrap_or(1_000);
    let dir = std::env::temp_dir().join(format!("first-sync-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let admin = Server::init(dir.join("server")).unwrap();
    let server = Server::open(dir.join("server"), Options::new(dir.join("backups"))).unwrap();
    let net = Arc::new(Direct(server));
    let grant = NewCode {
        name: "here".into(),
        databases: [("first-*".to_string(), Access::write())].into(),
        admin: false,
        replaces: None,
        valid_for_ms: None,
    };
    let admin = Remote::over(net.clone(), &admin);
    let code: CodeMade = admin.call(Method::Post, "/v1/admin/codes", &grant).unwrap();
    let remote = Remote::over(net.clone(), &Remote::enrol_over(&*net, &code.code).unwrap());
    let _: serde_json::Value = remote.call(Method::Put, "/v1/db/first-many", &()).unwrap();
    let open = |name: &str| Arc::new(InfiniteDb::open(dir.join(name)).unwrap());
    let db = open("here");
    let mut link = Link::open(remote.clone(), "first-many", db.clone(), dir.join("link")).unwrap();
    let session = db.open_session().unwrap();
    let mut made = 0;
    while made < saves {
        let started = Instant::now();
        for _ in 0..part.min(saves - made) {
            made += 1;
            // One session writes them all, over records it has written before.
            let claims = (0..3).map(|i| {
                let id = NodeId::from_raw((made % ids * 10 + i) as u128 + 1);
                let claim = Claim::new(id, RevisionId::ZERO, SpaceId(1), Kind::new("note"));
                claim.with_payload(vec![7; 200])
            });
            db.assert_claims(&session, claims.collect()).unwrap();
            db.commit(&session).unwrap();
        }
        let wrote = started.elapsed();
        let started = Instant::now();
        link.sync().unwrap();
        println!(
            "{made} saves: made in {wrote:.1?}, sent in {:.1?}, {}",
            started.elapsed(),
            memory()
        );
    }
    let started = Instant::now();
    let mut other = Link::open(remote, "first-many", open("there"), dir.join("other")).unwrap();
    other.sync().unwrap();
    println!(
        "a second computer got them in {:.1?}, {}",
        started.elapsed(),
        memory()
    );
    drop((link, other, db));
    std::fs::remove_dir_all(dir).unwrap();
}
