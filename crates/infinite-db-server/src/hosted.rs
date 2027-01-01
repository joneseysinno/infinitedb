//! One database on the server: its folder, its one gate for writing, and
//! what it does with saves that come in.
//!
//! ```text
//! db/           the infinite-db database
//! journal       its saves, numbered (infinite_db_sync::journal)
//! state.json    edition, and the last push of each sender
//! incoming      a push being stored; gone again once it is
//! files/ab/...  files, by the SHA-256 of their bytes
//! ```

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use infinite_db::catalog::CatalogSnapshot;
use infinite_db::replica::{ReplicaId, Writer};
use infinite_db::validate::{ValidateError, validate_claim};
use infinite_db::{
    Claim, CommitSpan, EngineError, HlcStamp, InfiniteDb, NOTE_SCOPE, OpenOptions, RevisionId,
    SealedCut, SessionId, VersionVector,
};
use infinite_db_sync::SyncError;
use infinite_db_sync::files::{random_id, read_if_there, sync_dir, write_atomic};
use infinite_db_sync::journal::{Entry, Journal};
use infinite_db_sync::protocol::{Access, ChangeDatabase, Code, Id, Receipt};
use infinite_db_sync::wire::{Page, Push, Save};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;

use crate::server::Refusal;

/// The most of the journal one page looks through.
const PAGE_ENTRIES: usize = 10_000;
/// How far ahead of the server's clock a save may be, unless the database
/// says otherwise.
pub(crate) const MAX_AHEAD_MS: u64 = 5 * 60 * 1000;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct State {
    pub edition: Id,
    pub recovering: bool,
    pub max_ahead_ms: u64,
    /// By login and replica, its last push.
    received: BTreeMap<String, Received>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct Received {
    number: u64,
    id: Id,
}

impl State {
    fn new() -> Self {
        Self {
            edition: Id(random_id()),
            recovering: false,
            max_ahead_ms: MAX_AHEAD_MS,
            received: BTreeMap::new(),
        }
    }

    fn path(dir: &Path) -> PathBuf {
        dir.join("state.json")
    }

    fn load(dir: &Path) -> std::io::Result<Option<Self>> {
        let Some(bytes) = read_if_there(&Self::path(dir))? else {
            return Ok(None);
        };
        let state = serde_json::from_slice(&bytes);
        state.map(Some).map_err(std::io::Error::other)
    }

    fn save(&self, dir: &Path) -> std::io::Result<()> {
        write_atomic(
            &Self::path(dir),
            &serde_json::to_vec_pretty(self).expect("plain data"),
        )
    }

    /// The database is another one from now on: what clients remember of it
    /// does not hold.
    fn renew(&mut self) {
        self.edition = Id(random_id());
        self.received.clear();
    }
}

/// Put the backup at `backup` in the place of the database in `dir`. The
/// damaged one is kept beside it.
pub(crate) fn restore(dir: &Path, backup: &Path, now_ms: u64) -> Result<PathBuf, EngineError> {
    infinite_db::backup::verify(backup)?;
    let aside = dir.join(format!("db.before-{now_ms}"));
    let mut state = State::load(dir)?.unwrap_or_else(State::new);
    state.renew();
    // Work since the backup comes back from the computers that have it.
    state.recovering = true;
    state.save(dir)?;
    for old in ["journal", "incoming"] {
        match fs::remove_file(dir.join(old)) {
            Err(err) if err.kind() != std::io::ErrorKind::NotFound => return Err(err.into()),
            _ => {}
        }
    }
    if dir.join("db").exists() {
        fs::rename(dir.join("db"), &aside)?;
    }
    infinite_db::backup::restore(backup, dir.join("db"))?;
    sync_dir(dir)?;
    Ok(aside)
}

/// Who sends a push.
pub(crate) struct Sender<'a> {
    pub login: &'a str,
    pub access: &'a Access,
}

/// A state of the database that stays what it is.
pub(crate) struct Moment {
    /// What [`Hosted::moment`] takes: the edition, and how many saves.
    pub name: String,
    pub cut: SealedCut,
}

/// Called before each step of storing a push, so that a test can stop there.
pub type Step = Arc<dyn Fn(&'static str) -> std::io::Result<()> + Send + Sync>;

pub struct Hosted {
    step: Step,
    dir: PathBuf,
    db: InfiniteDb,
    here: ReplicaId,
    /// Held by whoever writes: one push, or one change of the server's own.
    /// Reading does not wait for it.
    gate: Mutex<()>,
    /// Changed only behind the gate.
    state: RwLock<State>,
    journal: RwLock<Journal>,
    head: watch::Sender<u64>,
    /// A write failed half way. The next one to ask opens it again, and that
    /// finishes it.
    broken: AtomicBool,
}

fn sync_failed(err: SyncError) -> EngineError {
    match err {
        SyncError::Engine(err) => err,
        SyncError::Io(err) => err.into(),
        other => EngineError::Io(std::io::Error::other(other.to_string())),
    }
}

/// Whether an import failed because of what was in it, and as what.
fn fault_of(err: &EngineError) -> Option<Code> {
    match err {
        EngineError::TwinRevision { .. } => Some(Code::Twin),
        EngineError::Validation(_) | EngineError::UnknownWriter { .. } => Some(Code::Malformed),
        _ => None,
    }
}

impl Hosted {
    pub(crate) fn open(dir: &Path, options: OpenOptions, step: Step) -> Result<Self, EngineError> {
        fs::create_dir_all(dir)?;
        let db = InfiniteDb::open_with(dir.join("db"), options)?;
        let here = db.inner().replica_id()?;
        let mut state = match State::load(dir)? {
            Some(state) => state,
            None => State::new(),
        };
        let mut journal = Journal::open(&dir.join("journal"), db.inner()).map_err(sync_failed)?;
        if journal.lost() > 0 {
            // Somebody put an older database in this folder.
            state.renew();
            journal.restart(db.inner()).map_err(sync_failed)?;
        }
        state.save(dir)?;
        let hosted = Self {
            step,
            dir: dir.to_path_buf(),
            db,
            here,
            gate: Mutex::new(()),
            state: RwLock::new(state),
            journal: RwLock::new(journal),
            head: watch::Sender::new(0),
            broken: AtomicBool::new(false),
        };
        hosted.finish_incoming()?;
        hosted.publish()?;
        Ok(hosted)
    }

    /// The database, to read. To write, use [`Self::edit`].
    pub fn db(&self) -> &InfiniteDb {
        &self.db
    }

    pub(crate) fn replica(&self) -> ReplicaId {
        self.here
    }

    pub(crate) fn is_broken(&self) -> bool {
        self.broken.load(Ordering::SeqCst)
    }

    pub(crate) fn watch(&self) -> watch::Receiver<u64> {
        self.head.subscribe()
    }

    pub(crate) fn head(&self) -> u64 {
        *self.head.borrow()
    }

    pub(crate) fn dir(&self) -> &Path {
        &self.dir
    }

    fn gate(&self) -> std::sync::MutexGuard<'_, ()> {
        self.gate.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn state(&self) -> State {
        self.state.read().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// On the disk first. Behind the gate.
    fn set_state(&self, next: State) -> std::io::Result<()> {
        next.save(&self.dir)?;
        *self.state.write().unwrap_or_else(|e| e.into_inner()) = next;
        Ok(())
    }

    pub(crate) fn change(&self, change: &ChangeDatabase) -> std::io::Result<()> {
        let _gate = self.gate();
        let mut next = self.state();
        next.recovering = change.recovering.unwrap_or(next.recovering);
        next.max_ahead_ms = change.max_ahead_ms.unwrap_or(next.max_ahead_ms);
        self.set_state(next)
    }

    /// Whether a save of `replica` is here.
    pub(crate) fn knows(&self, replica: Id) -> bool {
        let journal = self.journal.read().unwrap_or_else(|e| e.into_inner());
        let mut entries = journal.after(0).iter();
        entries.any(|entry| entry.origin.0 == replica.0)
    }

    /// Number the new commits, and tell who waits for them.
    fn publish(&self) -> Result<u64, EngineError> {
        let mut journal = self.journal.write().unwrap_or_else(|e| e.into_inner());
        journal.refresh(self.db.inner()).map_err(sync_failed)?;
        let head = journal.len();
        drop(journal);
        self.head.send_if_modified(|known| {
            let moved = *known != head;
            *known = head;
            moved
        });
        Ok(head)
    }

    /// Change the database here on the server. Nobody else writes meanwhile,
    /// so what `change` reads is still so when it commits. Other computers
    /// get it with their next sync.
    pub fn edit<T>(
        &self,
        change: impl FnOnce(&InfiniteDb) -> Result<T, EngineError>,
    ) -> Result<T, EngineError> {
        let _gate = self.gate();
        let changed = change(&self.db);
        let published = self.publish();
        self.broken.fetch_or(published.is_err(), Ordering::SeqCst);
        published?;
        changed
    }

    /// The state after the save that `at` names, as [`Moment::name`] has it, or
    /// as it was at a time in Unix milliseconds. Now, when `at` is `None`.
    ///
    /// The place in the journal is the name, so the server remembers nothing
    /// for who reads, and the same name reads the same after a restart.
    pub(crate) fn moment(&self, at: Option<&str>) -> Result<Moment, Refusal> {
        let unclear = || {
            Refusal::new(
                Code::Malformed,
                "`at` is the `moment` of an answer, or Unix milliseconds",
            )
        };
        let edition = self.state().edition;
        let (number, span, newest) = {
            let journal = self.journal.read().unwrap_or_else(|e| e.into_inner());
            let head = journal.len();
            let number = match at.map(|at| at.split_once('.').ok_or(at)) {
                None => head,
                Some(Ok((place, number))) => {
                    let place = Id::parse(place).ok_or_else(unclear)?;
                    if place != edition {
                        return Err(Refusal::edition());
                    }
                    number.parse().map_err(|_| unclear())?
                }
                Some(Err(ms)) => {
                    let ms: u64 = ms.parse().map_err(|_| unclear())?;
                    let later = |entry: &Entry| {
                        let spans = entry.spans();
                        spans.iter().any(|s| s.last.stamp().physical_ms > ms)
                    };
                    let first = journal.after(0).iter().position(later);
                    first.map_or(head, |before| before as u64)
                }
            };
            if number > head {
                return Err(Refusal::new(Code::NotFound, "no such moment"));
            }
            let entry = number.checked_sub(1).map(|n| &journal.after(n)[0]);
            let span = entry.and_then(|entry| entry.spans().last().copied());
            (number, span, number == head)
        };
        let cut = match span {
            None => SealedCut::from_vector(VersionVector::default()),
            Some(span) => match self.db.cut_for_revision(span.session, span.last) {
                // A crash took the record of this commit.
                Err(EngineError::CommitNotRecorded { .. }) if newest => {
                    self.db.seal(Duration::from_secs(5))?
                }
                Err(EngineError::CommitNotRecorded { .. }) => {
                    return Err(Refusal::new(
                        Code::NotFound,
                        "a crash took what there was to know of this moment; ask for a later one",
                    ));
                }
                cut => cut?,
            },
        };
        Ok(Moment {
            name: format!("{edition}.{number}"),
            cut,
        })
    }

    /// The save that `revision` is in: its name as a moment, and its claims.
    pub(crate) fn save_of(
        &self,
        session: SessionId,
        revision: RevisionId,
    ) -> Result<(String, Vec<Claim>), Refusal> {
        let within = |span: &CommitSpan| {
            span.session == session && span.first <= revision && revision <= span.last
        };
        let (number, spans) = {
            let journal = self.journal.read().unwrap_or_else(|e| e.into_inner());
            let entries = journal.after(0);
            let found = entries.iter().rposition(|e| e.spans().iter().any(within));
            let found = found.ok_or_else(Refusal::unavailable)?;
            (found + 1, entries[found].spans())
        };
        let mut claims = Vec::new();
        for span in &spans {
            let found = self.db.inner().commit_claims(span);
            claims.extend(found.map_err(|err| std::io::Error::other(err.to_string()))?);
        }
        Ok((format!("{}.{number}", self.state().edition), claims))
    }

    /// What a revision is called outside of this database: who wrote it, and
    /// its stamp there. It is called the same on every computer that has it.
    pub(crate) fn revision_name(&self, revision: RevisionId) -> Result<String, EngineError> {
        let stamp = revision.stamp();
        let writer = self.db.inner().writer_of(SessionId(stamp.session))?;
        Ok(format!(
            "{}.{}.{}.{}.{}",
            Id(writer.replica.0),
            writer.session.0,
            stamp.physical_ms,
            stamp.logical,
            stamp.sequence
        ))
    }

    /// Store a push: all of it, or a part before the save it refuses.
    pub(crate) fn receive(
        &self,
        sender: &Sender,
        push: Push,
        now_ms: u64,
    ) -> Result<Receipt, Refusal> {
        let _gate = self.gate();
        if self.is_broken() {
            return Err(Refusal::unavailable());
        }
        let state = self.state();
        if push.edition != state.edition.0 {
            return Err(Refusal::edition());
        }
        let key = sender_key(sender.login, Id(push.replica.0));
        if let Some(last) = state.received.get(&key) {
            if (last.number, last.id.0) == (push.number, push.id) {
                return Ok(Receipt {
                    number: last.number,
                    head: self.head(),
                });
            }
            if push.number != last.number.saturating_add(1) {
                return Err(Refusal::new(
                    Code::Copied,
                    "this database is behind what was sent from it before",
                ));
            }
        }
        let mut saves = Vec::with_capacity(push.saves.len());
        for (index, bytes) in push.saves.iter().enumerate() {
            let save = Save::decode(bytes)
                .map_err(|err| Refusal::new(Code::Malformed, err.to_string()))
                .and_then(|save| {
                    self.check(&save, sender.access, push.replica, &state, now_ms)?;
                    Ok(save)
                });
            saves.push(save.map_err(|refusal| refusal.about(index))?);
        }
        let incoming = [
            format!("{key}\n").as_bytes(),
            // As it came: recovery reads it with the same checks.
            &push.encode(),
        ]
        .concat();
        write_atomic(&self.dir.join("incoming"), &incoming)?;
        let stored = self.store(&key, &push, saves);
        // What is half done is finished from `incoming` at the next open.
        self.broken.fetch_or(stored.is_err(), Ordering::SeqCst);
        stored?
    }

    fn store(
        &self,
        key: &str,
        push: &Push,
        saves: Vec<Save>,
    ) -> Result<Result<Receipt, Refusal>, EngineError> {
        let mut refusal = None;
        for (index, save) in saves.into_iter().enumerate() {
            (self.step)("import")?;
            if let Err(err) = save.import(self.db.inner(), push.replica) {
                let code = fault_of(&err).ok_or(err)?;
                refusal = Some(Refusal::new(code, "it does not fit what is here").about(index));
                break;
            }
        }
        (self.step)("number")?;
        let head = self.publish()?;
        (self.step)("receipt")?;
        let answer = match refusal {
            Some(refusal) => Err(refusal),
            None => {
                let mut next = self.state();
                let received = Received {
                    number: push.number,
                    id: Id(push.id),
                };
                next.received.insert(key.to_string(), received);
                self.set_state(next)?;
                Ok(Receipt {
                    number: push.number,
                    head,
                })
            }
        };
        (self.step)("done")?;
        fs::remove_file(self.dir.join("incoming"))?;
        Ok(answer)
    }

    /// Finish the push that a crash interrupted.
    fn finish_incoming(&self) -> Result<(), EngineError> {
        let Some(bytes) = read_if_there(&self.dir.join("incoming"))? else {
            return Ok(());
        };
        let _gate = self.gate();
        let state = self.state();
        let bad = || EngineError::Io(std::io::Error::other("incoming does not read"));
        let at = bytes.iter().position(|b| *b == b'\n').ok_or_else(bad)?;
        let key = std::str::from_utf8(&bytes[..at]).map_err(|_| bad())?;
        let push = Push::decode(&bytes[at + 1..]).map_err(|_| bad())?;
        // Left from a push whose end is on the disk, when only the removal
        // of the file was lost.
        let done = state.received.get(key);
        if push.edition != state.edition.0 || done.is_some_and(|done| done.number >= push.number) {
            fs::remove_file(self.dir.join("incoming"))?;
            return Ok(());
        }
        let mut saves = Vec::with_capacity(push.saves.len());
        for bytes in &push.saves {
            let save = Save::decode(bytes).map_err(|_| bad())?;
            match save.clone().import(self.db.inner(), push.replica) {
                Ok(()) => {}
                // `store` comes to it again, and refuses it there.
                Err(err) if fault_of(&err).is_some() => {
                    saves.push(save);
                    break;
                }
                Err(err) => return Err(err),
            }
            // An import that the crash cut in two is one save all the same.
            let mut journal = self.journal.write().unwrap_or_else(|e| e.into_inner());
            let known = journal.sessions();
            let mut spans = self.spans_of(&save)?;
            spans.retain(|span| !known.contains(&span.session));
            let recorded = journal.record(self.db.inner(), vec![spans]);
            recorded.map_err(sync_failed)?;
            saves.push(save);
        }
        self.store(key, &push, saves)?.ok();
        Ok(())
    }

    /// Where the claims of `save` are stored here.
    fn spans_of(&self, save: &Save) -> Result<Vec<CommitSpan>, EngineError> {
        let truth = |revision: RevisionId, writer: Writer| {
            let stamp = HlcStamp {
                session: writer.session.0,
                ..revision.stamp()
            };
            (writer, stamp)
        };
        let mut spans: BTreeMap<SessionId, CommitSpan> = BTreeMap::new();
        for claim in &save.claims {
            let Some(writer) = save.writers.get(&claim.session()) else {
                continue;
            };
            let wanted = truth(claim.revision(), *writer);
            for stored in self.db.inner().claims_for(claim.id()) {
                let session = stored.session();
                let revision = stored.revision();
                if truth(revision, self.db.inner().writer_of(session)?) != wanted {
                    continue;
                }
                let span = spans.entry(session).or_insert(CommitSpan {
                    session,
                    first: revision,
                    last: revision,
                });
                span.first = span.first.min(revision);
                span.last = span.last.max(revision);
            }
        }
        Ok(spans.into_values().collect())
    }

    /// Whether `sender` may store `save`.
    fn check(
        &self,
        save: &Save,
        access: &Access,
        sender: ReplicaId,
        state: &State,
        now_ms: u64,
    ) -> Result<(), Refusal> {
        let latest = now_ms.saturating_add(state.max_ahead_ms);
        let mut writer: Option<Writer> = None;
        for claim in &save.claims {
            let malformed = |why: String| Refusal::new(Code::Malformed, why);
            if claim.revision().is_global_legacy() {
                return Err(malformed("a claim without a writer".into()));
            }
            let found = *save
                .writers
                .get(&claim.session())
                .ok_or_else(|| malformed("a claim names a writer that is not listed".into()))?;
            if *writer.get_or_insert(found) != found {
                return Err(malformed("one save of two writers".into()));
            }
            if found.replica != sender && !state.recovering {
                return Err(Refusal::new(
                    Code::ForeignWriter,
                    "the save is in somebody else's name",
                ));
            }
            match validate_claim(claim, &CatalogSnapshot::default()) {
                // Whether the chart fits is known where the place was made.
                Ok(())
                | Err(
                    ValidateError::PlaceKeyWithoutChart { .. }
                    | ValidateError::PlaceLaneMismatch { .. },
                ) => {}
                Err(err) => return Err(malformed(err.to_string())),
            }
            let at = claim.revision().stamp().physical_ms;
            if at > latest {
                return Err(Refusal::new(
                    Code::ClockAhead,
                    format!(
                        "the save is dated {} seconds ahead of the server",
                        (at - now_ms) / 1000
                    ),
                ));
            }
            if !access.is_whole() {
                self.check_grant(claim, access, sender)?;
            }
        }
        Ok(())
    }

    /// For a login that may write a part: the claim is in that part, and so
    /// is what it takes the place of.
    fn check_grant(
        &self,
        claim: &Claim,
        access: &Access,
        sender: ReplicaId,
    ) -> Result<(), Refusal> {
        let outside = || {
            Refusal::new(
                Code::OutsideGrant,
                "the save has something outside what this login may change",
            )
        };
        if !(is_note(claim) || covers(access, claim)) {
            return Err(outside());
        }
        for stored in self.db.inner().claims_for(claim.id()) {
            let within = match is_note(&stored) {
                // Notes of all parts are in one space. One belongs to who
                // wrote it.
                true => self.db.inner().writer_of(stored.session())?.replica == sender,
                false => covers(access, &stored),
            };
            if !within {
                return Err(outside());
            }
        }
        Ok(())
    }

    /// The saves after the first `after`, as many as fit in `bytes`, and at
    /// least one. Without those that `skip` wrote.
    pub(crate) fn page(
        &self,
        after: u64,
        access: &Access,
        skip: Option<Id>,
        bytes: usize,
    ) -> Result<Page, Refusal> {
        let edition = self.state().edition.0;
        let (entries, head) = {
            let journal = self.journal.read().unwrap_or_else(|e| e.into_inner());
            let entries = journal.after(after);
            let entries = &entries[..entries.len().min(PAGE_ENTRIES)];
            (entries.to_vec(), journal.len())
        };
        if after > head {
            return Err(Refusal::new(
                Code::Behind,
                "the client knows of more saves than there are",
            ));
        }
        let mut saves = Vec::new();
        let mut size = 0;
        let mut next = after;
        for entry in entries {
            if skip != Some(Id(entry.origin.0)) {
                let mut save = Save::read(self.db.inner(), &entry.spans())?;
                if !access.is_whole() {
                    save.claims
                        .retain(|claim| is_note(claim) || covers(access, claim));
                    if save.claims.iter().all(is_note) {
                        save.claims.clear();
                    }
                    save = Save::of(self.db.inner(), save.claims)?;
                }
                if !save.claims.is_empty() {
                    let save = save.encode();
                    if !saves.is_empty() && size + save.len() > bytes {
                        break;
                    }
                    size += save.len();
                    saves.push(save);
                }
            }
            next += 1;
        }
        Ok(Page {
            edition,
            next,
            head,
            saves,
        })
    }
}

fn sender_key(login: &str, replica: Id) -> String {
    format!("{login}/{replica}")
}

pub(crate) fn is_note(claim: &Claim) -> bool {
    claim.scope() == NOTE_SCOPE && claim.kind().as_str() == "idb:commit_note"
}

/// Whether `claim` is in the part that `access` opens. The engine's own
/// kinds decide for the whole database, so they have to be named.
pub(crate) fn covers(access: &Access, claim: &Claim) -> bool {
    let kind = claim.kind().as_str();
    let space = access.spaces.as_ref();
    let named = access.kinds.as_ref().map(|kinds| kinds.contains(kind));
    space.is_none_or(|spaces| spaces.contains(&claim.scope().0))
        && named.unwrap_or(!kind.starts_with("idb:"))
}
