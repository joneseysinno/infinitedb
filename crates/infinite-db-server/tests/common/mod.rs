//! A server and computers in one process, on a network that loses things.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use infinite_db::{
    Claim, CommitNote, HlcStamp, InfiniteDb, Kind, NodeId, ReadView, RevisionId, SpaceId,
};
use infinite_db_server::{Options, Server};
use infinite_db_sync::protocol::{Access, CodeMade, Login, NewCode};
use infinite_db_sync::{Link, Method, Remote, Request, Response, Transport};

pub const DB: &str = "project-1";
/// After any claim that the computer's real clock can make, so that the
/// clocks of a test are what it says.
pub const START_MS: u64 = 2_500_000_000_000;

pub struct Rng(pub u64);

impl Rng {
    pub fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

/// Where the requests go. The server behind it can die and come back.
pub struct Net {
    server: Mutex<Option<Arc<Server>>>,
    /// Loses a request, or an answer, one time in so many. Zero never does.
    pub loses: AtomicU64,
    rng: Mutex<Rng>,
}

impl Net {
    pub fn server(&self) -> Arc<Server> {
        Arc::clone(self.server.lock().unwrap().as_ref().unwrap())
    }

    pub fn set(&self, server: Option<Server>) {
        *self.server.lock().unwrap() = server.map(Arc::new);
    }

    pub fn take(&self) -> Arc<Server> {
        self.server.lock().unwrap().take().unwrap()
    }
}

pub fn ask(server: &Server, request: &Request) -> Response {
    let (path, query) = request.path.split_once('?').unwrap_or((&request.path, ""));
    let login = request.token.as_ref().map(|token| server.identify(token));
    let answer = match login.transpose() {
        Ok(login) => server.handle(login.as_deref(), request.method, path, query, &request.body),
        Err(refusal) => refusal.into(),
    };
    Response {
        status: answer.status,
        body: answer.body,
    }
}

impl Transport for Net {
    fn send(&self, request: &Request) -> io::Result<Response> {
        let lost = match self.loses.load(Ordering::SeqCst) {
            0 => None,
            one_in => Some(self.rng.lock().unwrap().below(one_in)),
        };
        if lost == Some(0) {
            return Err(io::Error::other("the request was lost"));
        }
        let answer = ask(&self.server(), request);
        if lost == Some(1) {
            return Err(io::Error::other("the answer was lost"));
        }
        Ok(answer)
    }
}

pub struct World {
    pub dir: tempfile::TempDir,
    pub net: Arc<Net>,
    pub admin: Login,
    pub now: Arc<AtomicU64>,
}

impl World {
    pub fn new(seed: u64) -> Self {
        Self::with(seed, |_| {})
    }

    pub fn with(seed: u64, set: impl Fn(&mut Options)) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let admin = Server::init(dir.path().join("server")).unwrap();
        let net = Arc::new(Net {
            server: Mutex::new(None),
            loses: AtomicU64::new(0),
            rng: Mutex::new(Rng(seed)),
        });
        let world = Self {
            dir,
            net,
            admin,
            now: Arc::new(AtomicU64::new(START_MS)),
        };
        let mut options = world.options();
        set(&mut options);
        world.net.set(Some(world.open(options)));
        world.server().create(DB).unwrap();
        world
    }

    pub fn server_dir(&self) -> PathBuf {
        self.dir.path().join("server")
    }

    pub fn options(&self) -> Options {
        let mut options = Options::new(self.dir.path().join("backups"));
        let now = Arc::clone(&self.now);
        options.clock = Box::new(move || now.load(Ordering::SeqCst));
        options.requests.burst = 1e12;
        options.bytes.burst = 1e15;
        options
    }

    pub fn open(&self, options: Options) -> Server {
        Server::open(self.server_dir(), options).unwrap()
    }

    pub fn server(&self) -> Arc<Server> {
        self.net.server()
    }

    pub fn remote(&self, login: &Login) -> Remote {
        Remote::over(self.net.clone(), login)
    }

    pub fn login(&self, name: &str, access: Access) -> Login {
        self.login_for(name, access, None)
    }

    pub fn login_for(&self, name: &str, access: Access, replaces: Option<&Login>) -> Login {
        let grant = NewCode {
            name: name.into(),
            databases: [(DB.to_string(), access)].into(),
            admin: false,
            replaces: replaces.map(|login| login.id.clone()),
            valid_for_ms: None,
        };
        let admin = self.remote(&self.admin);
        let code: CodeMade = admin.call(Method::Post, "/v1/admin/codes", &grant).unwrap();
        Remote::enrol_over(&*self.net, &code.code).unwrap()
    }

    pub fn pc(&self, name: &str) -> Pc {
        let login = self.login(name, Access::write());
        self.pc_as(name, login)
    }

    pub fn pc_as(&self, name: &str, login: Login) -> Pc {
        let dir = self.dir.path().join(name);
        std::fs::create_dir_all(&dir).unwrap();
        Pc::open(name, &dir, self.remote(&login), login)
    }
}

pub struct Pc {
    pub name: String,
    pub dir: PathBuf,
    pub login: Login,
    remote: Remote,
    pub db: Arc<InfiniteDb>,
    pub link: Link,
}

pub fn note(id: u128, space: u64, text: &str) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SpaceId(space),
        Kind::new("note"),
    )
    .with_payload(text.into())
}

impl Pc {
    pub fn open(name: &str, dir: &Path, remote: Remote, login: Login) -> Self {
        let db = Arc::new(InfiniteDb::open(dir.join("db")).unwrap());
        let link = Link::open(remote.clone(), DB, Arc::clone(&db), dir.join("sync")).unwrap();
        Self {
            name: name.into(),
            dir: dir.into(),
            login,
            remote,
            db,
            link,
        }
    }

    /// Set the clock: what is written from now on is dated `ms` or later.
    /// That a database never dates a claim before one it has is what makes
    /// it so. The claim that does it is a save too.
    pub fn clock_at(&self, ms: u64) {
        let at = RevisionId::from_stamp(HlcStamp {
            physical_ms: ms,
            logical: 0,
            session: 4_000_000_000,
            sequence: (ms % 1_000_000_000) as u32 + 1,
        });
        let claim = note(at.stamp().pack(), 1, "clock").at_revision(at);
        self.db.inner().merge_claims(vec![claim]).unwrap();
    }

    /// One save: each id gets `text`, and the last of them is a delete when
    /// `delete` says so.
    pub fn save(&self, ids: &[u128], text: &str, delete: bool) {
        let session = self.db.open_session().unwrap();
        let mut claims: Vec<Claim> = ids.iter().map(|id| note(*id, 1, text)).collect();
        if let (true, Some(last)) = (delete, claims.last_mut()) {
            *last = last.clone().with_tombstone(true);
        }
        self.db.assert_claims(&session, claims).unwrap();
        self.db
            .commit_with(&session, &CommitNote::new(text))
            .unwrap();
    }

    /// The process ends here, in the middle of whatever it was doing.
    pub fn die(self) -> Self {
        let Self {
            name,
            dir,
            login,
            remote,
            db,
            link,
        } = self;
        drop(link);
        forget(&db);
        std::mem::forget(db);
        Self::open(&name, &dir, remote, login)
    }

    pub fn latest(&self, id: u128) -> Option<String> {
        latest(&self.db, id)
    }
}

/// Give up a database as a process that is killed does.
pub fn forget(db: &InfiniteDb) {
    while db.inner().testing_is_sealing() {
        std::thread::yield_now();
    }
    db.inner().testing_release_folder();
}

pub fn latest(db: &InfiniteDb, id: u128) -> Option<String> {
    let claim = db.fetch_latest(NodeId::from_raw(id), ReadView::Live)?;
    let text = String::from_utf8(claim.payload().to_vec()).unwrap();
    (!claim.tombstone()).then_some(text)
}

/// Everything in a database, said the same way on every computer: by writer
/// and time, what was written.
pub fn contents(db: &InfiniteDb) -> Vec<String> {
    let db = db.inner();
    let mut all: Vec<String> = db
        .export_claims()
        .iter()
        .map(|claim| {
            let writer = db.writer_of(claim.session()).unwrap();
            let at = claim.revision().stamp();
            format!(
                "{:032x} {} {}.{}.{} {} {} {}",
                writer.replica.0,
                writer.session.0,
                at.physical_ms,
                at.logical,
                at.sequence,
                claim.id().raw(),
                claim.tombstone(),
                String::from_utf8_lossy(claim.payload()),
            )
        })
        .collect();
    all.sort();
    all
}

/// The latest value of each id of `ids`.
pub fn shown(db: &InfiniteDb, ids: u128) -> Vec<Option<String>> {
    (1..=ids).map(|id| latest(db, id)).collect()
}

/// How many claims each commit has, by what it says in all of them. Fails
/// when a commit says two things.
pub fn commits(db: &InfiniteDb) -> BTreeMap<String, Vec<usize>> {
    let mut out: BTreeMap<String, Vec<usize>> = BTreeMap::new();
    for commit in db.inner().commits_from(0).unwrap() {
        let claims = db.inner().commit_claims(&commit).unwrap();
        let text = String::from_utf8(claims[0].payload().to_vec()).unwrap();
        for claim in &claims {
            assert_eq!(claim.payload(), text.as_bytes(), "two saves in one commit");
        }
        out.entry(text).or_default().push(claims.len());
    }
    out.remove("clock");
    out
}
