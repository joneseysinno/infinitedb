use std::collections::HashMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use fs4::fs_std::FileExt;
use infinite_db::{EngineError, EngineRuntime, InfiniteDb, OpenOptions, RuntimeOptions};
use infinite_db_sync::Method;
use infinite_db_sync::files::{
    file_hash, is_file_hash, random_id, read_if_there, sync_dir, write_atomic,
};
use infinite_db_sync::protocol::{
    Access, BackupMade, ChangeDatabase, ChangeLogin, Code, CodeMade, DatabaseInfo, DbInfo, Enrol,
    ErrorBody, Guest, Id, Invite, Limits, Login, LoginInfo, NewCode, NewDatabase, group,
    is_db_name,
};
use infinite_db_sync::wire::Push;
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::sync::watch;

use crate::control::{Control, LoginRecord};
use crate::hosted::{self, Hosted, Sender, Step};
use crate::limits::{Buckets, Rate};
use crate::web;

/// Databases one login may have made for one database here, one after another.
const MAX_REPLICAS: usize = 1000;
const DAY_MS: u64 = 24 * 60 * 60 * 1000;

pub struct Options {
    /// The largest push. One save has to fit in it.
    pub push_bytes: usize,
    pub push_saves: u32,
    pub file_bytes: usize,
    /// How much of the saves goes into one answer.
    pub page_bytes: usize,
    /// Requests and bytes of each login.
    pub requests: Rate,
    pub bytes: Rate,
    /// Decoded blocks of all databases together that stay in memory.
    pub block_cache_bytes: u64,
    /// Where backups go. Another disk, if there is one.
    pub backups: PathBuf,
    /// Unix milliseconds. Tests bring their own.
    pub clock: Box<dyn Fn() -> u64 + Send + Sync>,
    #[doc(hidden)]
    pub testing_step: Step,
}

impl Options {
    pub fn new(backups: impl Into<PathBuf>) -> Self {
        Self {
            push_bytes: 64 << 20,
            push_saves: 500,
            file_bytes: 64 << 20,
            page_bytes: 8 << 20,
            requests: Rate {
                per_second: 50.0,
                burst: 500.0,
            },
            bytes: Rate {
                per_second: (20 << 20) as f64,
                burst: (512 << 20) as f64,
            },
            block_cache_bytes: 128 << 20,
            backups: backups.into(),
            clock: Box::new(|| {
                let now = SystemTime::now().duration_since(UNIX_EPOCH);
                now.map_or(0, |now| now.as_millis() as u64)
            }),
            testing_step: Arc::new(|_| Ok(())),
        }
    }
}

/// A request that was not done, and why.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal(pub ErrorBody);

impl Refusal {
    pub(crate) fn new(code: Code, message: impl Into<String>) -> Self {
        Self(ErrorBody::new(code, message))
    }

    pub(crate) fn about(mut self, save: usize) -> Self {
        self.0.save = Some(save as u32);
        self
    }

    pub(crate) fn unavailable() -> Self {
        Self::new(
            Code::Unavailable,
            "the server cannot do this now; try again",
        )
    }

    pub(crate) fn unauthorized() -> Self {
        Self::new(Code::Unauthorized, "no such login, or it was revoked")
    }

    pub(crate) fn edition() -> Self {
        Self::new(Code::Edition, "the database was put back from a backup")
    }

    pub(crate) fn slow_down(wait_ms: u64) -> Self {
        let mut refusal = Self::new(Code::SlowDown, "too much at once");
        refusal.0.retry_after_ms = Some(wait_ms);
        refusal
    }

    pub(crate) fn not_found() -> Self {
        Self::new(Code::NotFound, "no such thing, or not for this login")
    }

    pub(crate) fn forbidden() -> Self {
        Self::new(Code::Forbidden, "this login may not do that")
    }

    pub(crate) fn status(&self) -> u16 {
        match self.0.code {
            Code::Unauthorized => 401,
            Code::NotFound => 404,
            Code::Forbidden | Code::ForeignWriter | Code::OutsideGrant => 403,
            Code::Edition
            | Code::Copied
            | Code::ReplicaTaken
            | Code::Behind
            | Code::Twin
            | Code::Conflict => 409,
            Code::TooLarge => 413,
            Code::SlowDown => 429,
            Code::Unavailable => 503,
            _ => 400,
        }
    }
}

/// Details stay in the server's log: they name paths and ids.
impl From<EngineError> for Refusal {
    fn from(err: EngineError) -> Self {
        eprintln!("infinite-db-server: {err}");
        Self::unavailable()
    }
}

impl From<io::Error> for Refusal {
    fn from(err: io::Error) -> Self {
        EngineError::Io(err).into()
    }
}

pub struct Answer {
    pub status: u16,
    pub json: bool,
    pub body: Vec<u8>,
}

impl Answer {
    pub(crate) fn json(value: &impl Serialize) -> Self {
        Self {
            status: 200,
            json: true,
            body: serde_json::to_vec(value).expect("plain data"),
        }
    }

    fn bytes(body: Vec<u8>) -> Self {
        Self {
            status: 200,
            json: false,
            body,
        }
    }
}

impl From<Refusal> for Answer {
    fn from(refusal: Refusal) -> Self {
        Self {
            status: refusal.status(),
            ..Self::json(&refusal.0)
        }
    }
}

type Slot = Arc<Mutex<Option<Arc<Hosted>>>>;

/// Everything in one data folder. One process has it open at a time.
pub struct Server {
    dir: PathBuf,
    options: Options,
    runtime: EngineRuntime,
    control: Mutex<Control>,
    databases: Mutex<HashMap<String, Slot>>,
    requests: Buckets<String>,
    bytes: Buckets<String>,
    enrolling: Buckets<()>,
    lock: fs::File,
}

fn lock(dir: &Path) -> io::Result<fs::File> {
    fs::create_dir_all(dir)?;
    let file = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(dir.join("server.lock"))?;
    match FileExt::try_lock_exclusive(&file)? {
        true => Ok(file),
        false => Err(io::Error::new(
            io::ErrorKind::WouldBlock,
            format!("another server has {} open", dir.display()),
        )),
    }
}

fn database_dir(dir: &Path, name: &str) -> PathBuf {
    dir.join("databases").join(name)
}

/// Put a backup in the place of database `name`, with the server stopped.
/// Returns where the old database is now.
///
/// The database gets a new edition, so every computer sends again what it has
/// and nothing made since the backup is lost that some computer still holds.
/// Until `recovering` is switched off, they may hand in each other's saves.
pub fn restore(dir: &Path, name: &str, backup: &Path) -> Result<PathBuf, EngineError> {
    let _lock = lock(dir)?;
    let known = Control::load(dir)?.is_some_and(|control| control.databases.contains(name));
    if !known {
        let why = format!("no database {name} in {}", dir.display());
        return Err(io::Error::new(io::ErrorKind::NotFound, why).into());
    }
    let options = Options::new("");
    hosted::restore(&database_dir(dir, name), backup, (options.clock)())
}

pub(crate) fn parse<T: DeserializeOwned>(body: &[u8]) -> Result<T, Refusal> {
    serde_json::from_slice(body).map_err(|err| Refusal::new(Code::Malformed, err.to_string()))
}

/// The value of `name` in a query.
pub(crate) fn query<'a>(query: &'a str, name: &str) -> Option<&'a str> {
    let pairs = query.split('&').filter_map(|pair| pair.split_once('='));
    pairs.filter(|(key, _)| *key == name).map(|(_, v)| v).next()
}

fn number(text: Option<&str>) -> Result<u64, Refusal> {
    text.map_or(Ok(0), str::parse)
        .map_err(|_| Refusal::new(Code::Malformed, "not a number"))
}

impl Server {
    /// Make a data folder. Returns the login of its first administrator,
    /// which is not kept anywhere else.
    pub fn init(dir: impl AsRef<Path>) -> io::Result<Login> {
        let dir = dir.as_ref();
        let _lock = lock(dir)?;
        if Control::load(dir)?.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!("{} is a data folder already", dir.display()),
            ));
        }
        let mut control = Control::default();
        let login = control.add_login("administrator".into(), true, Default::default());
        control.save(dir)?;
        Ok(login)
    }

    pub fn open(dir: impl AsRef<Path>, options: Options) -> io::Result<Self> {
        let dir = dir.as_ref().to_path_buf();
        let lock = lock(&dir)?;
        let control = Control::load(&dir)?.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                format!("{} is not a data folder; run init first", dir.display()),
            )
        })?;
        Ok(Self {
            runtime: EngineRuntime::new(RuntimeOptions {
                block_cache_bytes: Some(options.block_cache_bytes),
                ..RuntimeOptions::default()
            })?,
            control: Mutex::new(control),
            databases: Mutex::default(),
            requests: Buckets::new(options.requests),
            bytes: Buckets::new(options.bytes),
            enrolling: Buckets::new(Rate {
                per_second: 1.0,
                burst: 20.0,
            }),
            dir,
            options,
            lock,
        })
    }

    /// Let another process, or a test, open the folder while this is not
    /// dropped.
    #[doc(hidden)]
    pub fn testing_unlock(&self) {
        FileExt::unlock(&self.lock).expect("a lock held");
    }

    fn now_ms(&self) -> u64 {
        (self.options.clock)()
    }

    fn control(&self) -> std::sync::MutexGuard<'_, Control> {
        self.control.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Change who may do what, on the disk first.
    fn change<T>(
        &self,
        change: impl FnOnce(&mut Control) -> Result<T, Refusal>,
    ) -> Result<T, Refusal> {
        let mut control = self.control();
        let mut next = control.clone();
        let out = change(&mut next)?;
        next.save(&self.dir)?;
        *control = next;
        Ok(out)
    }

    /// The database `name`, opened if it is not.
    pub fn database(&self, name: &str) -> Result<Arc<Hosted>, Refusal> {
        if !self.control().databases.contains(name) {
            return Err(Refusal::not_found());
        }
        let slot = {
            let mut slots = self.databases.lock().unwrap_or_else(|e| e.into_inner());
            Arc::clone(slots.entry(name.into()).or_default())
        };
        let mut slot = slot.lock().unwrap_or_else(|e| e.into_inner());
        if slot.as_ref().is_some_and(|hosted| hosted.is_broken()) {
            *slot = None;
        }
        if let Some(hosted) = &*slot {
            return Ok(Arc::clone(hosted));
        }
        let hosted = Arc::new(Hosted::open(
            &database_dir(&self.dir, name),
            self.engine_options(),
            Arc::clone(&self.options.testing_step),
        )?);
        *slot = Some(Arc::clone(&hosted));
        Ok(hosted)
    }

    fn engine_options(&self) -> OpenOptions {
        let mut options = OpenOptions {
            runtime: Some(self.runtime.clone()),
            saved_catalogue: true,
            index_memory_bytes: Some(4 << 20),
            ..OpenOptions::default()
        };
        // For many small databases: what is not sealed stays in memory.
        options.io.hot_segment_seal_threshold = 2048;
        options
    }

    /// Make a database. Nothing happens to one that is there.
    pub fn create(&self, name: &str) -> Result<(), Refusal> {
        if !is_db_name(name) {
            return Err(Refusal::new(
                Code::Malformed,
                "a name is up to 64 of a-z, 0-9, - and _, and starts with a letter or digit",
            ));
        }
        self.change(|control| {
            control.databases.insert(name.into());
            Ok(())
        })?;
        self.database(name).map(|_| ())
    }

    /// Change a database here on the server. See [`Hosted::edit`].
    pub fn edit<T>(
        &self,
        name: &str,
        change: impl FnOnce(&InfiniteDb) -> Result<T, EngineError>,
    ) -> Result<T, Refusal> {
        Ok(self.database(name)?.edit(change)?)
    }

    /// Who `token` is, for [`Self::handle`].
    pub fn identify(&self, token: &str) -> Result<String, Refusal> {
        let id = self.control().identify(token);
        let id = id.ok_or_else(Refusal::unauthorized)?;
        self.requests
            .take(&id, 1.0, self.now_ms())
            .map_err(Refusal::slow_down)?;
        Ok(id)
    }

    /// How many bytes a request may bring.
    pub(crate) fn body_limit(&self, path: &str) -> usize {
        let rest = path.strip_prefix("/v1/db/").unwrap_or_default();
        match rest.split('/').nth(1) {
            Some("saves" | "changes") => self.options.push_bytes,
            Some("files") => self.options.file_bytes,
            _ => 1 << 20,
        }
    }

    /// What `login` may do in `name`. It reads no more than it has to: this
    /// is asked again for every request, so a revoked login is out at once.
    fn access(&self, login: &str, name: &str) -> Result<(LoginRecord, Access), Refusal> {
        let control = self.control();
        let record = control.login(login).ok_or_else(Refusal::unauthorized)?;
        let access = record.access(name).ok_or_else(Refusal::not_found)?;
        Ok((record.clone(), access.clone()))
    }

    /// `login` may make databases under this name, and let others into it.
    fn manages(&self, login: &str, name: &str) -> Result<(), Refusal> {
        let control = self.control();
        let record = control.login(login).ok_or_else(Refusal::unauthorized)?;
        match record.manages(name) {
            true => Ok(()),
            // It does not say whether there is such a database.
            false => Err(match record.access(name) {
                Some(_) => Refusal::forbidden(),
                None => Refusal::not_found(),
            }),
        }
    }

    fn open_to(&self, login: &str) -> Result<Answer, Refusal> {
        let control = self.control();
        let record = control.login(login).ok_or_else(Refusal::unauthorized)?;
        let names = control.databases.iter();
        let names = names.filter(|name| record.access(name).is_some()).cloned();
        let all: Vec<_> = names.map(|name| DatabaseInfo { name }).collect();
        Ok(Answer::json(&all))
    }

    fn make(&self, login: &str, name: &str) -> Result<Answer, Refusal> {
        self.manages(login, name)?;
        self.create(name)?;
        Ok(Answer::json(&serde_json::json!({})))
    }

    fn invite(&self, login: &str, name: &str, body: &[u8]) -> Result<Answer, Refusal> {
        self.manages(login, name)?;
        let invite: Invite = parse(body)?;
        let access = Access {
            write: invite.write,
            ..Access::default()
        };
        let now = self.now_ms();
        let expires_ms = now.saturating_add(invite.valid_for_ms.unwrap_or(DAY_MS).min(30 * DAY_MS));
        let grant = NewCode {
            name: invite.name,
            databases: [(name.to_string(), access)].into(),
            admin: false,
            replaces: None,
            valid_for_ms: None,
        };
        let code = self.change(|control| {
            check_databases(control, grant.databases.keys())?;
            Ok(control.add_code(grant, now, expires_ms))
        })?;
        Ok(Answer::json(&CodeMade { code, expires_ms }))
    }

    fn guests(&self, login: &str, name: &str) -> Result<Answer, Refusal> {
        self.manages(login, name)?;
        let control = self.control();
        let logins = control.logins.iter().filter(|(_, login)| !login.revoked);
        let guests = logins.filter_map(|(id, login)| {
            let access = login.databases.get(name)?;
            Some(Guest {
                id: id.clone(),
                name: login.name.clone(),
                write: access.write,
            })
        });
        Ok(Answer::json(&guests.collect::<Vec<_>>()))
    }

    fn shut_out(&self, login: &str, name: &str, guest: &str) -> Result<Answer, Refusal> {
        self.manages(login, name)?;
        self.change(|control| {
            let guest = control.logins.get_mut(guest);
            let was = guest.and_then(|guest| guest.databases.remove(name));
            was.map(|_| ()).ok_or_else(Refusal::not_found)
        })?;
        Ok(Answer::json(&serde_json::json!({})))
    }

    /// The number of saves in `name`, and when it changes.
    pub(crate) fn watch(&self, login: &str, name: &str) -> Result<watch::Receiver<u64>, Refusal> {
        self.access(login, name)?;
        Ok(self.database(name)?.watch())
    }

    /// Do one request. `login` is from [`Self::identify`], and `None` only
    /// for enrolling.
    pub fn handle(
        &self,
        login: Option<&str>,
        method: Method,
        path: &str,
        query: &str,
        body: &[u8],
    ) -> Answer {
        let Some(login) = login else {
            return self.enrol(method, path, body).unwrap_or_else(Answer::from);
        };
        let now = self.now_ms();
        let paid = match self.bytes.take(&login.to_string(), body.len() as f64, now) {
            Ok(()) => self.route(login, method, path, query, body),
            Err(wait) => Err(Refusal::slow_down(wait)),
        };
        let answer = paid.unwrap_or_else(Answer::from);
        // What goes out counts for the next request.
        let _ = self
            .bytes
            .take(&login.to_string(), answer.body.len() as f64, now);
        answer
    }

    fn enrol(&self, method: Method, path: &str, body: &[u8]) -> Result<Answer, Refusal> {
        if (method, path) != (Method::Post, "/v1/enrol") {
            return Err(Refusal::unauthorized());
        }
        let now = self.now_ms();
        self.enrolling
            .take(&(), 1.0, now)
            .map_err(Refusal::slow_down)?;
        let Enrol { code } = parse(body)?;
        let login = self.change(|control| {
            let login = control.use_code(&code, now);
            login.ok_or_else(|| Refusal::new(Code::Unauthorized, "the code is used or too old"))
        })?;
        Ok(Answer::json(&login))
    }

    fn route(
        &self,
        login: &str,
        method: Method,
        path: &str,
        query: &str,
        body: &[u8],
    ) -> Result<Answer, Refusal> {
        let parts: Vec<&str> = path.split('/').skip(1).collect();
        match (method, &parts[..]) {
            (Method::Get, ["v1", "db"]) => self.open_to(login),
            (Method::Get, ["v1", "db", name]) => self.info(login, name),
            (Method::Put, ["v1", "db", name]) => self.make(login, name),
            (Method::Post, ["v1", "db", name, "codes"]) => self.invite(login, name, body),
            (Method::Get, ["v1", "db", name, "logins"]) => self.guests(login, name),
            (Method::Delete, ["v1", "db", name, "logins", guest]) => {
                self.shut_out(login, name, guest)
            }
            (Method::Post, ["v1", "db", name, "saves"]) => self.push(login, name, body),
            (Method::Get, ["v1", "db", name, "saves"]) => self.pull(login, name, query),
            (Method::Put, ["v1", "db", name, "files", hash]) => {
                self.put_file(login, name, hash, body)
            }
            (Method::Get, ["v1", "db", name, "files", hash]) => self.get_file(login, name, hash),
            (Method::Get, ["v1", "openapi.json"]) => Ok(web::description()),
            (method, ["v1", "db", name, rest @ ..]) => {
                let (record, access) = self.access(login, name)?;
                let hosted = self.database(name)?;
                let who = web::Who {
                    login,
                    name: &record.name,
                    access: &access,
                };
                web::answer(
                    &hosted,
                    &who,
                    self.options.page_bytes,
                    method,
                    rest,
                    query,
                    body,
                )
            }
            (method, ["v1", "admin", rest @ ..]) => {
                let admin = self.control().login(login).is_some_and(|login| login.admin);
                match admin {
                    true => self.administer(method, rest, body),
                    false => Err(Refusal::forbidden()),
                }
            }
            _ => Err(Refusal::not_found()),
        }
    }

    fn info(&self, login: &str, name: &str) -> Result<Answer, Refusal> {
        let (_, access) = self.access(login, name)?;
        let hosted = self.database(name)?;
        let state = hosted.state();
        Ok(Answer::json(&DbInfo {
            name: name.into(),
            edition: state.edition,
            now_ms: self.now_ms(),
            max_ahead_ms: state.max_ahead_ms,
            head: hosted.head(),
            access,
            recovering: state.recovering,
            limits: Limits {
                push_bytes: self.options.push_bytes as u64,
                push_saves: self.options.push_saves,
                file_bytes: self.options.file_bytes as u64,
            },
        }))
    }

    fn push(&self, login: &str, name: &str, body: &[u8]) -> Result<Answer, Refusal> {
        let (_, access) = self.access(login, name)?;
        if !access.write {
            return Err(Refusal::forbidden());
        }
        let push =
            Push::decode(body).map_err(|err| Refusal::new(Code::Malformed, err.to_string()))?;
        if push.saves.len() > self.options.push_saves as usize {
            return Err(Refusal::new(Code::TooLarge, "too many saves in one push"));
        }
        let hosted = self.database(name)?;
        self.bind(login, name, &hosted, Id(push.replica.0))?;
        let sender = Sender {
            login,
            access: &access,
        };
        let receipt = hosted.receive(&sender, push, self.now_ms())?;
        Ok(Answer::json(&receipt))
    }

    /// Only `login` may send as `replica` from now on, and as no older one.
    fn bind(&self, login: &str, name: &str, hosted: &Hosted, replica: Id) -> Result<(), Refusal> {
        let taken = || {
            Refusal::new(
                Code::ReplicaTaken,
                "this database belongs to another login, or to the server",
            )
        };
        let owner = |control: &Control| control.owner(name, replica).map(str::to_string);
        // Its own statement: a guard in the head of a `match` is held to its end.
        let bound = owner(&self.control());
        match bound {
            Some(owner) if owner != login => return Err(taken()),
            Some(_) => {
                let (record, _) = self.access(login, name)?;
                let now = record.replicas.get(name).and_then(|all| all.last());
                return match now == Some(&replica) {
                    true => Ok(()),
                    false => Err(Refusal::new(
                        Code::Copied,
                        "this login has made a newer database since",
                    )),
                };
            }
            None => {}
        }
        // Saves in the name of nobody known: only after a restore.
        if replica.0 == hosted.replica().0 || hosted.knows(replica) {
            return Err(taken());
        }
        self.change(|control| {
            if owner(control).is_some_and(|owner| owner != login) {
                return Err(taken());
            }
            let record = control.logins.get_mut(login);
            let record = record.ok_or_else(Refusal::unauthorized)?;
            let replicas = record.replicas.entry(name.into()).or_default();
            if !replicas.contains(&replica) {
                if replicas.len() == MAX_REPLICAS {
                    return Err(Refusal::new(Code::Forbidden, "too many databases"));
                }
                replicas.push(replica);
            }
            Ok(())
        })
    }

    fn pull(&self, login: &str, name: &str, text: &str) -> Result<Answer, Refusal> {
        let (_, access) = self.access(login, name)?;
        let after = number(query(text, "after"))?;
        let edition = query(text, "edition").and_then(Id::parse);
        let hosted = self.database(name)?;
        if edition != Some(hosted.state().edition) {
            return Err(Refusal::edition());
        }
        let skip = query(text, "skip").and_then(Id::parse);
        let page = hosted.page(after, &access, skip, self.options.page_bytes)?;
        Ok(Answer::bytes(page.encode()))
    }

    fn put_file(
        &self,
        login: &str,
        name: &str,
        hash: &str,
        body: &[u8],
    ) -> Result<Answer, Refusal> {
        let (_, access) = self.access(login, name)?;
        if !access.write {
            return Err(Refusal::forbidden());
        }
        if file_hash(body) != hash {
            return Err(Refusal::new(
                Code::Malformed,
                "the name of a file is the SHA-256 of its bytes",
            ));
        }
        let hosted = self.database(name)?;
        let path = file_path(hosted.dir(), hash);
        if !path.exists() {
            let dir = path.parent().expect("files/ab");
            fs::create_dir_all(dir)?;
            sync_dir(&hosted.dir().join("files"))?;
            sync_dir(hosted.dir())?;
            // Two may send the same file at once.
            let own = dir.join(format!("{}.part", Id(random_id())));
            write_atomic(&own, body)?;
            fs::rename(own, &path)?;
            sync_dir(dir)?;
        }
        Ok(Answer::json(&serde_json::json!({})))
    }

    fn get_file(&self, login: &str, name: &str, hash: &str) -> Result<Answer, Refusal> {
        self.access(login, name)?;
        if !is_file_hash(hash) {
            return Err(Refusal::not_found());
        }
        let hosted = self.database(name)?;
        let bytes = read_if_there(&file_path(hosted.dir(), hash))?;
        Ok(Answer::bytes(bytes.ok_or_else(Refusal::not_found)?))
    }

    fn administer(&self, method: Method, rest: &[&str], body: &[u8]) -> Result<Answer, Refusal> {
        let now = self.now_ms();
        let done = Ok(Answer::json(&serde_json::json!({})));
        match (method, rest) {
            (Method::Get, ["databases"]) => {
                let control = self.control();
                let names = control.databases.iter().cloned();
                let all: Vec<_> = names.map(|name| DatabaseInfo { name }).collect();
                Ok(Answer::json(&all))
            }
            (Method::Post, ["databases"]) => {
                self.create(&parse::<NewDatabase>(body)?.name)?;
                done
            }
            (Method::Post, ["databases", name]) => {
                let change: ChangeDatabase = parse(body)?;
                self.database(name)?.change(&change)?;
                done
            }
            (Method::Post, ["databases", name, "backup"]) => {
                let folder = self.options.backups.join(format!("{name}-{now}"));
                fs::create_dir_all(&self.options.backups)?;
                let report = self.database(name)?.db().backup(&folder)?;
                let damaged = report.damaged.iter();
                Ok(Answer::json(&BackupMade {
                    folder: folder.display().to_string(),
                    bytes: report.bytes,
                    damaged: damaged.map(|file| format!("{file:?}")).collect(),
                }))
            }
            (Method::Post, ["codes"]) => {
                let grant: NewCode = parse(body)?;
                let expires_ms = now.saturating_add(grant.valid_for_ms.unwrap_or(DAY_MS));
                let code = self.change(|control| {
                    check_databases(control, grant.databases.keys())?;
                    if let Some(old) = &grant.replaces {
                        control.logins.get(old).ok_or_else(Refusal::not_found)?;
                    }
                    Ok(control.add_code(grant, now, expires_ms))
                })?;
                Ok(Answer::json(&CodeMade { code, expires_ms }))
            }
            (Method::Get, ["logins"]) => {
                let control = self.control();
                let logins = control.logins.iter().map(|(id, login)| LoginInfo {
                    id: id.clone(),
                    name: login.name.clone(),
                    admin: login.admin,
                    revoked: login.revoked,
                    databases: login.databases.clone(),
                });
                Ok(Answer::json(&logins.collect::<Vec<_>>()))
            }
            (Method::Post, ["logins", id]) => {
                let change: ChangeLogin = parse(body)?;
                self.change(|control| {
                    check_databases(control, change.databases.keys())?;
                    let login = control.logins.get_mut(*id);
                    login.ok_or_else(Refusal::not_found)?.databases = change.databases;
                    Ok(())
                })?;
                done
            }
            (Method::Delete, ["logins", id]) => {
                self.change(|control| {
                    let login = control.logins.get_mut(*id);
                    login.ok_or_else(Refusal::not_found)?.revoked = true;
                    Ok(())
                })?;
                done
            }
            _ => Err(Refusal::not_found()),
        }
    }
}

fn check_databases<'a>(
    control: &Control,
    mut names: impl Iterator<Item = &'a String>,
) -> Result<(), Refusal> {
    match names.find(|name| !control.databases.contains(*name) && group(name).is_none()) {
        Some(name) => Err(Refusal::new(
            Code::NotFound,
            format!("there is no database {name}"),
        )),
        None => Ok(()),
    }
}

fn file_path(dir: &Path, hash: &str) -> PathBuf {
    dir.join("files").join(&hash[..2]).join(hash)
}
