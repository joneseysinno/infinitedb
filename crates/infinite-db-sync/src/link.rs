use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use infinite_db::replica::ReplicaId;
use infinite_db::{Claim, Database, InfiniteDb, SessionId};
use serde::{Deserialize, Serialize};

use crate::connector::Remote;
use crate::error::SyncError;
use crate::files::{file_hash, is_file_hash, random_id, read_if_there, write_atomic};
use crate::journal::{Entry, Journal};
use crate::protocol::{Code, DbInfo, ErrorBody, Id, Receipt, is_db_name};
use crate::transport::Method;
use crate::wire::{Page, Push, Save};

/// The most the client puts in one request, whatever the server allows, so
/// that a slow line does not start again from far back.
const PUSH_BYTES: u64 = 16 << 20;
/// How many entries of the journal one push looks at.
const LOOK: usize = 4096;

/// What of a database goes to one of the server's, and what may come from
/// there. With it one local database is kept in step with several on the
/// server, each holding a part. The program decides what the parts are.
pub trait Choice: Send {
    /// A save that `db` has: the claims of it to send, as they are. With
    /// them may go earlier claims that belong there from this save on. Of
    /// what is answered, only what was written here is sent.
    fn send(&mut self, db: &Database, save: Vec<Claim>) -> Result<Vec<Claim>, SyncError>;

    /// A save that came, and who wrote it: the claims of it to store. What is
    /// left out is not asked for again. The server has made sure that `from`
    /// wrote it, unless it was put back from a backup since.
    fn receive(
        &mut self,
        db: &Database,
        from: ReplicaId,
        save: Vec<Claim>,
    ) -> Result<Vec<Claim>, SyncError>;
}

/// The journal of a local database that several links share.
#[derive(Clone)]
pub struct SharedJournal(Arc<Mutex<Journal>>);

impl SharedJournal {
    /// Open or start the journal at the file `path`. Put it beside the
    /// database's folder, not inside.
    pub fn open(path: impl AsRef<Path>, db: &InfiniteDb) -> Result<Self, SyncError> {
        let path = path.as_ref();
        std::fs::create_dir_all(crate::files::folder_of(path))?;
        Ok(Self(Arc::new(Mutex::new(Journal::open(path, db.inner())?))))
    }

    fn lock(&self) -> MutexGuard<'_, Journal> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// What a link remembers between runs.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct State {
    /// The server's database.
    name: String,
    /// The local one.
    replica: Id,
    edition: Option<Id>,
    /// How many of the server's saves are here.
    pulled: u64,
    /// How many entries of the journal are done with: sent, or not ours.
    pushed: u64,
    /// The number of the last push the server took.
    number: u64,
    /// A push that was sent and whose answer has not been seen.
    sending: Option<Sending>,
    /// Ask for this computer's own saves too: it has lost some.
    own: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Sending {
    id: Id,
    /// The journal up to here.
    to: u64,
}

/// The server did not take a save. It and the later ones stay here, and
/// every sync tries again. Receiving goes on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refused {
    pub reason: ErrorBody,
    /// The claims of the save.
    pub claims: Vec<Claim>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SyncReport {
    /// Saves the server took.
    pub sent: u64,
    /// Saves that came.
    pub received: u64,
    /// Own saves that are still only here.
    pub waiting: u64,
    pub refused: Option<Refused>,
    /// How far this computer's clock is ahead of the server's, in
    /// milliseconds, give or take the time of a request. Warn about a large
    /// one: the newest edit wins, and a fast clock makes its edits look
    /// newest.
    pub clock_ahead_ms: i64,
}

/// One database and its copy on the server.
pub struct Link {
    remote: Remote,
    db: Arc<InfiniteDb>,
    here: ReplicaId,
    journal: SharedJournal,
    /// `None`: all of it.
    choice: Option<Box<dyn Choice>>,
    path: PathBuf,
    state: State,
}

fn now_ms() -> u64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    now.map_or(0, |now| now.as_millis() as u64)
}

impl Link {
    /// See [`crate::Connector::keep`].
    pub fn open(
        remote: Remote,
        name: &str,
        db: Arc<InfiniteDb>,
        state: impl AsRef<Path>,
    ) -> Result<Self, SyncError> {
        let journal = SharedJournal::open(state.as_ref().join("journal"), &db)?;
        Self::start(remote, name, db, state.as_ref(), journal, None)
    }

    /// Keep the part of `db` that `choice` picks in step with the server's
    /// database `name`. Every link of `db` is given the same `journal`, and
    /// a folder `state` of its own.
    pub fn open_part(
        remote: Remote,
        name: &str,
        db: Arc<InfiniteDb>,
        state: impl AsRef<Path>,
        journal: &SharedJournal,
        choice: Box<dyn Choice>,
    ) -> Result<Self, SyncError> {
        let journal = journal.clone();
        Self::start(remote, name, db, state.as_ref(), journal, Some(choice))
    }

    fn start(
        remote: Remote,
        name: &str,
        db: Arc<InfiniteDb>,
        dir: &Path,
        journal: SharedJournal,
        choice: Option<Box<dyn Choice>>,
    ) -> Result<Self, SyncError> {
        let local = |why: String| SyncError::Local(why);
        if !is_db_name(name) {
            return Err(local(format!("{name:?} is not a name for a database")));
        }
        std::fs::create_dir_all(dir)?;
        let here = db.inner().replica_id()?;
        let path = dir.join("link.json");
        let mut state = match read_if_there(&path)? {
            Some(bytes) => serde_json::from_slice(&bytes)
                .map_err(|err| local(format!("{}: {err}", path.display())))?,
            None => State {
                name: name.into(),
                replica: Id(here.0),
                edition: None,
                pulled: 0,
                pushed: 0,
                number: 0,
                sending: None,
                own: false,
            },
        };
        if state.name != name || state.replica != Id(here.0) {
            return Err(local(format!(
                "{} is about another database",
                path.display()
            )));
        }
        {
            let mut journal = journal.lock();
            if journal.lost() > 0 && !state.own {
                // Saves that were sent, and lost here since: the server has
                // them.
                state.own = true;
                state.pulled = 0;
            }
            journal.refresh(db.inner())?;
        }
        let link = Self {
            remote,
            db,
            here,
            journal,
            choice,
            path,
            state,
        };
        link.keep()?;
        Ok(link)
    }

    pub fn name(&self) -> &str {
        &self.state.name
    }

    fn keep(&self) -> Result<(), SyncError> {
        let bytes = serde_json::to_vec_pretty(&self.state).expect("plain data");
        Ok(write_atomic(&self.path, &bytes)?)
    }

    fn at(&self, rest: &str) -> String {
        format!("/v1/db/{}{rest}", self.state.name)
    }

    /// What the server says about the database.
    pub fn info(&self) -> Result<DbInfo, SyncError> {
        self.remote.get(self.at(""))
    }

    /// Send what is new here, then get what is new there.
    pub fn sync(&mut self) -> Result<SyncReport, SyncError> {
        match self.sync_once() {
            // It was put back from a backup in the middle of this.
            Err(err) if err.code() == Some(Code::Edition) => self.sync_once(),
            other => other,
        }
    }

    fn sync_once(&mut self) -> Result<SyncReport, SyncError> {
        let asked = now_ms();
        let info = self.info()?;
        let middle = asked / 2 + now_ms() / 2;
        self.meet(&info)?;
        let mut report = SyncReport {
            clock_ahead_ms: middle as i64 - info.now_ms as i64,
            ..SyncReport::default()
        };
        // Receiving goes on when this copy may not send.
        let sent = match info.access.write {
            true => self.push(&info, &mut report),
            false => Ok(()),
        };
        if let Err(err @ (SyncError::Offline(_) | SyncError::Engine(_) | SyncError::Io(_))) = sent {
            return Err(err);
        }
        self.pull(&mut report)?;
        sent?;
        report.waiting = self.waiting()?;
        Ok(report)
    }

    /// Compare what this link remembers with what the server is now.
    fn meet(&mut self, info: &DbInfo) -> Result<(), SyncError> {
        if self.state.edition != Some(info.edition) {
            // Nothing that was said about another edition holds. Everything
            // is sent and asked for again, and each side keeps what is new.
            self.state.edition = Some(info.edition);
            self.state.pulled = 0;
            self.state.pushed = 0;
            self.state.number = 0;
            self.state.sending = None;
            self.keep()?;
        }
        if self.state.pulled > info.head {
            return Err(SyncError::Server(ErrorBody::new(
                Code::Behind,
                "the server has fewer saves than it had; it needs a new edition",
            )));
        }
        Ok(())
    }

    /// At most `most` entries of the journal that are not done with.
    fn pending(&self, most: usize) -> Result<Vec<Entry>, SyncError> {
        let mut journal = self.journal.lock();
        journal.refresh(self.db.inner())?;
        let entries = journal.after(self.state.pushed);
        Ok(entries[..entries.len().min(most)].to_vec())
    }

    /// What of `entry` is for the server: one save for each of its writers.
    /// Others' saves are only sent to a server that is `recovering`.
    fn chosen(&mut self, entry: &Entry, recovering: bool) -> Result<Vec<Save>, SyncError> {
        let db = self.db.inner();
        let whole = Save::read(db, &entry.spans())?;
        let Some(choice) = &mut self.choice else {
            let sent = (entry.origin == self.here || recovering) && !whole.claims.is_empty();
            return Ok(Vec::from_iter(sent.then_some(whole)));
        };
        if whole.claims.is_empty() {
            return Ok(Vec::new());
        }
        let mut by_writer: BTreeMap<SessionId, Vec<Claim>> = BTreeMap::new();
        for claim in choice.send(db, whole.claims)? {
            by_writer.entry(claim.session()).or_default().push(claim);
        }
        let mut saves = Vec::new();
        for (session, claims) in by_writer {
            if recovering || db.writer_of(session)?.replica == self.here {
                saves.push(Save::of(db, claims)?);
            }
        }
        Ok(saves)
    }

    /// How many saves made here the server does not have yet. Of a part,
    /// those nobody has looked at count too, whether they are in it or not.
    pub fn waiting(&mut self) -> Result<u64, SyncError> {
        let entries = self.pending(usize::MAX)?;
        let own = entries.iter().filter(|entry| entry.origin == self.here);
        Ok(own.count() as u64)
    }

    /// The saves made here that the server does not have, oldest first. For
    /// a database that may not send any more ([`SyncError::Copied`]).
    pub fn unsent(&mut self) -> Result<Vec<Vec<Claim>>, SyncError> {
        let mut unsent = Vec::new();
        for entry in self.pending(usize::MAX)? {
            let saves = self.chosen(&entry, false)?;
            unsent.extend(saves.into_iter().map(|save| save.claims));
        }
        Ok(unsent)
    }

    /// The push that is under way, kept when a choice made it: the same
    /// choice may not come out the same again.
    fn kept_push(&self) -> PathBuf {
        self.path.with_file_name("push")
    }

    fn push(&mut self, info: &DbInfo, report: &mut SyncReport) -> Result<(), SyncError> {
        // Up to here and no further in the next request, after a refusal.
        let mut before = None;
        loop {
            let limit = info.limits.push_bytes.min(PUSH_BYTES);
            let stop = self.state.sending.as_ref().map(|sending| sending.to);
            let stop = stop.or(before);
            let mut saves: Vec<Vec<u8>> = Vec::new();
            let mut places = Vec::new();
            let mut bytes = Push::HEADER as u64;
            let mut to = self.state.pushed;
            let kept = match (&self.state.sending, &self.choice) {
                (Some(_), Some(_)) => read_if_there(&self.kept_push())?,
                _ => None,
            };
            if let Some(kept) = kept {
                let kept = Push::decode(&kept).map_err(|err| SyncError::Local(err.to_string()))?;
                places = vec![to; kept.saves.len()];
                saves = kept.saves;
            } else {
                let look = match self.state.sending {
                    Some(_) => usize::MAX,
                    None => LOOK,
                };
                for entry in self.pending(look)? {
                    // A push that may have arrived goes again just as it was.
                    if stop == Some(to) {
                        break;
                    }
                    let of_entry = self.chosen(&entry, info.recovering)?;
                    let of_entry: Vec<_> = of_entry.iter().map(Save::encode).collect();
                    let size = of_entry.iter().map(|save| save.len() + Push::PER_SAVE);
                    let size = size.sum::<usize>() as u64;
                    let count = saves.len() + of_entry.len();
                    let full = count > info.limits.push_saves as usize || bytes + size > limit;
                    if full && self.state.sending.is_none() && !saves.is_empty() {
                        break;
                    }
                    if saves.is_empty() && bytes + size > info.limits.push_bytes {
                        return Err(SyncError::SaveTooLarge {
                            bytes: bytes + size,
                            limit: info.limits.push_bytes,
                        });
                    }
                    bytes += size;
                    places.extend(of_entry.iter().map(|_| to));
                    saves.extend(of_entry);
                    to += 1;
                }
            }
            if saves.is_empty() {
                if to > self.state.pushed {
                    self.state.pushed = to;
                    self.state.sending = None;
                    self.keep()?;
                    // There may be more than one look takes in.
                    continue;
                }
                return Ok(());
            }
            let again = self.state.sending.clone();
            let sending = again.clone().unwrap_or_else(|| Sending {
                id: Id(random_id()),
                to,
            });
            let count = saves.len() as u64;
            let push = Push {
                edition: info.edition.0,
                replica: self.here,
                number: self.state.number + 1,
                id: sending.id.0,
                saves,
            };
            if again.is_none() {
                // Written down first: when the answer is lost, the same push
                // goes again under the same name.
                if self.choice.is_some() {
                    write_atomic(&self.kept_push(), &push.encode())?;
                }
                self.state.sending = Some(sending.clone());
                self.keep()?;
            }
            let sent = self
                .remote
                .send(Method::Post, self.at("/saves"), push.encode());
            let refusal = match sent {
                Ok(body) => {
                    let receipt: Receipt = serde_json::from_slice(&body)
                        .map_err(|err| SyncError::Protocol(err.to_string()))?;
                    self.state.number = receipt.number;
                    self.state.pushed = sending.to;
                    self.state.sending = None;
                    self.keep()?;
                    report.sent += count;
                    continue;
                }
                Err(SyncError::Server(body)) if body.code == Code::Copied => {
                    return Err(SyncError::Copied);
                }
                Err(SyncError::Server(body)) if body.save.is_some() => body,
                Err(err) if err.code() == Some(Code::TooLarge) => {
                    // The server's limits are lower now: cut it smaller.
                    self.state.sending = None;
                    self.keep()?;
                    return Err(err);
                }
                Err(err) => return Err(err),
            };
            self.state.sending = None;
            self.keep()?;
            let index = refusal.save.unwrap_or_default() as usize;
            let Some(place) = places.get(index).copied() else {
                return Err(SyncError::Protocol("it refused a save nobody sent".into()));
            };
            if report.refused.is_none() || index == 0 {
                let refused = push.saves.get(index).map(|save| Save::decode(save));
                let refused = refused.and_then(Result::ok);
                report.refused = Some(Refused {
                    reason: refusal,
                    claims: refused.map_or_else(Vec::new, |save| save.claims),
                });
            }
            if place == self.state.pushed {
                return Ok(());
            }
            before = Some(place);
        }
    }

    fn pull(&mut self, report: &mut SyncReport) -> Result<(), SyncError> {
        loop {
            let page = self.page(Duration::ZERO)?;
            let (next, head) = (page.next, page.head);
            if next < self.state.pulled || (next == self.state.pulled && next < head) {
                return Err(SyncError::Protocol("a page that goes nowhere".into()));
            }
            let source = ReplicaId(page.edition);
            report.received += page.saves.len() as u64;
            for save in page.saves {
                let mut save = Save::decode(&save)?;
                if let Some(choice) = &mut self.choice {
                    let writer = save.claims.first();
                    let writer = writer.and_then(|claim| save.writers.get(&claim.session()));
                    let from = writer
                        .ok_or_else(|| SyncError::Protocol("a save without its writer".into()))?;
                    save.claims = choice.receive(self.db.inner(), from.replica, save.claims)?;
                }
                if !save.claims.is_empty() {
                    save.import(self.db.inner(), source)?;
                }
            }
            // Twice is harmless: what is here already is left out.
            if next != self.state.pulled || (self.state.own && next == head) {
                self.state.pulled = next;
                self.state.own &= next != head;
                self.keep()?;
            }
            if next >= head {
                return Ok(());
            }
        }
    }

    fn page(&self, wait: Duration) -> Result<Page, SyncError> {
        let edition = self.state.edition.unwrap_or(Id(0));
        let mut path = self.at(&format!(
            "/saves?edition={edition}&after={}&wait={}",
            self.state.pulled,
            wait.as_millis(),
        ));
        if !self.state.own {
            // What was made here is here.
            path += &format!("&skip={}", self.state.replica);
        }
        Ok(Page::decode(&self.remote.send(
            Method::Get,
            path,
            Vec::new(),
        )?)?)
    }

    /// Wait until the server has something new, at most `wait` and at most
    /// as long as the server holds a request, about 25 seconds. `true` means
    /// that a [`Self::sync`] is due.
    pub fn wait(&self, wait: Duration) -> Result<bool, SyncError> {
        if self.state.edition.is_none() {
            return Ok(true);
        }
        match self.page(wait) {
            Ok(page) => Ok(page.next > self.state.pulled),
            Err(err) if err.code() == Some(Code::Edition) => Ok(true),
            Err(err) => Err(err),
        }
    }

    /// Put a file on the server and return its name, the SHA-256 of its
    /// bytes. Keep that name in a claim. A file never changes: other bytes
    /// are another file.
    pub fn put_file(&self, bytes: Vec<u8>) -> Result<String, SyncError> {
        let hash = file_hash(&bytes);
        let path = self.at(&format!("/files/{hash}"));
        self.remote.send(Method::Put, path, bytes)?;
        Ok(hash)
    }

    /// The file named `hash`, or `None` when the server does not have it.
    /// The program decides which files to fetch and where to keep them.
    pub fn get_file(&self, hash: &str) -> Result<Option<Vec<u8>>, SyncError> {
        if !is_file_hash(hash) {
            return Err(SyncError::Local(format!("{hash:?} does not name a file")));
        }
        let path = self.at(&format!("/files/{hash}"));
        let bytes = match self.remote.send(Method::Get, path, Vec::new()) {
            Ok(bytes) => bytes,
            Err(err) if err.code() == Some(Code::NotFound) => return Ok(None),
            Err(err) => return Err(err),
        };
        match file_hash(&bytes) == hash {
            true => Ok(Some(bytes)),
            false => Err(SyncError::Protocol(
                "the file is not the one asked for".into(),
            )),
        }
    }
}
