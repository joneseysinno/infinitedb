//! What the server and its clients say to each other, beside the saves
//! themselves ([`crate::wire`]).
//!
//! | Request | Does |
//! | --- | --- |
//! | `GET /v1/db` | `[`[`DatabaseInfo`]`]`: those the login may open |
//! | `GET /v1/db/{name}` | [`DbInfo`] |
//! | `PUT /v1/db/{name}` | makes it, by a login for the group it is in |
//! | `POST /v1/db/{name}/codes` | takes [`Invite`], answers [`CodeMade`]; by such a login |
//! | `GET /v1/db/{name}/logins` | `[`[`Guest`]`]`; by such a login |
//! | `DELETE /v1/db/{name}/logins/{id}` | shuts a guest out; by such a login |
//! | `POST /v1/db/{name}/saves` | takes a [`crate::wire::Push`], answers [`Receipt`] |
//! | `GET /v1/db/{name}/saves?edition=&after=&wait=&skip=` | a [`crate::wire::Page`] |
//! | `PUT`, `GET /v1/db/{name}/files/{sha256}` | a file's bytes |
//! | `GET`, `POST`, `PUT` of `/v1/db/{name}/records`, `changes`, `kinds` | for programs without a copy: see `web.json` of infinite-db-server |
//! | `GET /v1/openapi.json` | those, described for programs |
//! | `POST /v1/enrol` | takes [`Enrol`], answers [`Login`] |
//! | `GET`, `POST /v1/admin/databases` | lists, or takes [`NewDatabase`] |
//! | `POST /v1/admin/databases/{name}` | takes [`ChangeDatabase`] |
//! | `POST /v1/admin/databases/{name}/backup` | answers [`BackupMade`] |
//! | `POST /v1/admin/codes` | takes [`NewCode`], answers [`CodeMade`] |
//! | `GET /v1/admin/logins` | `[`[`LoginInfo`]`]` |
//! | `POST`, `DELETE /v1/admin/logins/{id}` | takes [`ChangeLogin`]; revokes |
//!
//! Every request but `/v1/enrol` has `Authorization: Bearer {id}.{secret}`.
//! Everything that is not a save or a file is JSON, and an error is an
//! [`ErrorBody`]. Numbers of 128 bits are hex text, because JSON readers in
//! other languages round them.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// A 128-bit number, as 32 hex digits in JSON.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Id(pub u128);

impl fmt::Display for Id {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:032x}", self.0)
    }
}

impl Id {
    pub fn parse(text: &str) -> Option<Self> {
        let hex = text.len() == 32 && text.bytes().all(|b| b.is_ascii_hexdigit());
        hex.then(|| u128::from_str_radix(text, 16).ok().map(Self))?
    }
}

impl Serialize for Id {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for Id {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        Self::parse(&text).ok_or_else(|| serde::de::Error::custom("not 32 hex digits"))
    }
}

/// What a login may do in one database.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Access {
    /// Whether it may send, and not only receive.
    #[serde(default)]
    pub write: bool,
    /// Whether it may save over the web, without a database of its own. Such
    /// saves name only what they change: nobody but the server checks them
    /// against the program's rules. So it is given by itself, and a login
    /// that may send does not have it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub web: bool,
    /// Only claims in these spaces. `None` is all of them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spaces: Option<BTreeSet<u64>>,
    /// Only claims of these kinds. `None` is all of them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kinds: Option<BTreeSet<String>>,
}

impl Access {
    pub fn read() -> Self {
        Self::default()
    }

    pub fn write() -> Self {
        Self {
            write: true,
            ..Self::default()
        }
    }

    /// Reads, and saves over the web.
    pub fn web() -> Self {
        Self {
            web: true,
            ..Self::default()
        }
    }

    /// Whether it sees and may change the whole database.
    pub fn is_whole(&self) -> bool {
        self.spaces.is_none() && self.kinds.is_none()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Limits {
    /// The largest request with saves in it.
    pub push_bytes: u64,
    /// The most saves in one request.
    pub push_saves: u32,
    pub file_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DbInfo {
    pub name: String,
    /// Changes when the server's database is put back from a backup. What a
    /// client remembers about another edition says nothing about this one.
    pub edition: Id,
    /// The server's clock, in Unix milliseconds.
    pub now_ms: u64,
    /// How far ahead of that clock a save may be.
    pub max_ahead_ms: u64,
    /// How many saves the database has.
    pub head: u64,
    pub access: Access,
    /// After a restore: the server takes everybody's saves from anybody who
    /// may write, to get back what the backup did not have.
    pub recovering: bool,
    pub limits: Limits,
}

/// The server has what was sent, on its disk.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Receipt {
    pub number: u64,
    /// How many saves the database has now.
    pub head: u64,
}

/// What went wrong, for a program to act on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Code {
    /// No such login, or it was revoked.
    Unauthorized,
    /// No such database, or none this login may open. It does not say which.
    NotFound,
    /// The login may not do this.
    Forbidden,
    /// The database has another edition than the client knows.
    Edition,
    /// The client is behind what it sent before: it is a copy.
    Copied,
    /// This database already belongs to another login.
    ReplicaTaken,
    /// The client knows more than the server has. Its database was put back
    /// without a new edition.
    Behind,
    /// A save is from the future. It will be taken once the time comes.
    ClockAhead,
    /// A save names a writer that is not the login's own.
    ForeignWriter,
    /// A save has something outside the spaces or kinds of the login.
    OutsideGrant,
    /// A different claim is stored under the same id and revision.
    Twin,
    /// Somebody changed the record since the revision the change is based on,
    /// or a retry key was used for something else. See `change` and `current`.
    Conflict,
    Malformed,
    TooLarge,
    /// Too many requests, or too much data. See `retry_after_ms`.
    SlowDown,
    /// The server cannot answer now. Try again.
    Unavailable,
    /// From a newer server.
    #[serde(other)]
    Other,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErrorBody {
    pub code: Code,
    pub message: String,
    /// Which save of the push it is about. The server kept none of the push,
    /// or only saves before this one; send those again without it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub save: Option<u32>,
    /// Which change of a save over the web it is about. None of them is made.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub change: Option<u32>,
    /// The revision the record has now.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_after_ms: Option<u64>,
}

impl ErrorBody {
    pub fn new(code: Code, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            save: None,
            change: None,
            current: None,
            retry_after_ms: None,
        }
    }
}

/// A name a database may have on a server.
pub fn is_db_name(name: &str) -> bool {
    let plain = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit();
    (1..=64).contains(&name.len())
        && name.bytes().all(|b| plain(b) || b == b'-' || b == b'_')
        && plain(name.as_bytes()[0])
}

/// The start of every name in the group `name` stands for: `acme-*` is all
/// databases whose names start with `acme-`. A login given a group to write
/// makes databases in it and lets others into one of them. So each company
/// looks after its own, and sees nothing of another's.
pub fn group(name: &str) -> Option<&str> {
    let start = name.strip_suffix('*')?;
    (start.ends_with('-') && is_db_name(start)).then_some(start)
}

/// Let somebody into one database, and nothing else.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Invite {
    /// Who it is for, for people to read.
    pub name: String,
    pub write: bool,
    /// A day when left out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub valid_for_ms: Option<u64>,
}

/// Somebody who was let into a database.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Guest {
    pub id: String,
    pub name: String,
    pub write: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Enrol {
    pub code: String,
}

/// A login: who, and the secret that proves it. The server keeps only a
/// digest of the secret, so this is the one copy.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Login {
    pub id: String,
    pub secret: String,
}

impl fmt::Debug for Login {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Login({}, <secret>)", self.id)
    }
}

impl Login {
    /// What goes behind `Bearer `.
    pub fn token(&self) -> String {
        format!("{}.{}", self.id, self.secret)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NewDatabase {
    pub name: String,
}

/// What is left out stays as it is.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChangeDatabase {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recovering: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_ahead_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NewCode {
    /// Whose login it will be, for people to read.
    pub name: String,
    pub databases: BTreeMap<String, Access>,
    /// May manage databases and logins.
    #[serde(default)]
    pub admin: bool,
    /// The id of a login this one takes over from. That one is revoked when
    /// the code is used, and its databases go on under the new login.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replaces: Option<String>,
    /// A day when left out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub valid_for_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CodeMade {
    /// Good once. Shown once.
    pub code: String,
    pub expires_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LoginInfo {
    pub id: String,
    pub name: String,
    pub admin: bool,
    pub revoked: bool,
    pub databases: BTreeMap<String, Access>,
}

/// The databases a login may open from now on: all of them, not only the new
/// ones.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChangeLogin {
    pub databases: BTreeMap<String, Access>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DatabaseInfo {
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BackupMade {
    /// On the server.
    pub folder: String,
    pub bytes: u64,
    /// Files that are damaged in the database itself. Keep older backups.
    pub damaged: Vec<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_cannot_leave_its_folder() {
        for good in ["a", "project-1042", "9_b"] {
            assert!(is_db_name(good), "{good}");
        }
        let long = "a".repeat(65);
        for bad in [
            "", "..", "a/b", "a\\b", ".a", "-a", "A", "a.b", "ä", "a\0", &long,
        ] {
            assert!(!is_db_name(bad), "{bad}");
        }
    }

    #[test]
    fn a_group_is_a_whole_word_and_a_star() {
        assert_eq!(group("acme-*"), Some("acme-"));
        for bad in ["*", "-*", "acme*", "acme-", "Acme-*", "a/b-*", "**"] {
            assert_eq!(group(bad), None, "{bad}");
        }
    }

    #[test]
    fn a_code_from_a_newer_server_is_still_read() {
        let body: ErrorBody =
            serde_json::from_str(r#"{"code":"new_thing","message":"m","more":1}"#).unwrap();
        assert_eq!(body.code, Code::Other);
    }

    #[test]
    fn ids_are_hex_text() {
        let id = Id(7);
        let text = serde_json::to_string(&id).unwrap();
        assert_eq!(text, format!("\"{:032x}\"", 7));
        assert_eq!(serde_json::from_str::<Id>(&text).unwrap(), id);
        assert!(Id::parse("+0000000000000000000000000000007").is_none());
    }
}
