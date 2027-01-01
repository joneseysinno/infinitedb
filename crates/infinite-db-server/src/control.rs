//! Who may do what: `control.json` in the data folder.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::path::{Path, PathBuf};

use infinite_db_sync::files::{hex, random, read_if_there, write_atomic};
use infinite_db_sync::protocol::{Access, Id, Login, NewCode, group};
use serde::{Deserialize, Serialize};

/// A secret as it is kept. Secrets are 32 random bytes, so there is nothing
/// to guess and one fast hash is enough.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
struct Digest(String);

impl Digest {
    fn of(secret: &str) -> Self {
        Self(blake3::hash(secret.as_bytes()).to_hex().to_string())
    }

    /// In a time that does not say how much of it is right.
    fn is_of(&self, secret: &str) -> bool {
        // `blake3::Hash` compares in constant time.
        blake3::Hash::from_hex(&self.0).is_ok_and(|kept| kept == blake3::hash(secret.as_bytes()))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct LoginRecord {
    pub name: String,
    secret: Digest,
    pub admin: bool,
    pub revoked: bool,
    pub databases: BTreeMap<String, Access>,
    /// By database, the local databases this login has sent from. The last
    /// one is the one it has now. Nobody else may send as any of them.
    pub replicas: BTreeMap<String, Vec<Id>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CodeRecord {
    code: Digest,
    expires_ms: u64,
    grant: NewCode,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(crate) struct Control {
    pub databases: BTreeSet<String>,
    pub logins: BTreeMap<String, LoginRecord>,
    codes: Vec<CodeRecord>,
}

impl LoginRecord {
    /// What it may do in `name`: what it was given for that one, or for the
    /// smallest group it is in.
    pub fn access(&self, name: &str) -> Option<&Access> {
        if let Some(own) = self.databases.get(name) {
            return Some(own);
        }
        let groups = self.databases.iter();
        let groups = groups.filter_map(|(key, access)| Some((group(key)?, access)));
        let within = groups.filter(|(start, _)| name.starts_with(start));
        let smallest = within.max_by_key(|(start, _)| start.len());
        smallest.map(|(_, access)| access)
    }

    /// Whether it looks after a group that `name` is in.
    pub fn manages(&self, name: &str) -> bool {
        self.databases.iter().any(|(key, access)| {
            let within = group(key).is_some_and(|start| name.starts_with(start));
            within && access.write && access.is_whole()
        })
    }
}

impl Control {
    fn path(dir: &Path) -> PathBuf {
        dir.join("control.json")
    }

    pub fn load(dir: &Path) -> io::Result<Option<Self>> {
        let Some(bytes) = read_if_there(&Self::path(dir))? else {
            return Ok(None);
        };
        serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|err| io::Error::other(format!("control.json: {err}")))
    }

    pub fn save(&self, dir: &Path) -> io::Result<()> {
        let bytes = serde_json::to_vec_pretty(self).expect("plain data");
        write_atomic(&Self::path(dir), &bytes)
    }

    pub fn add_login(
        &mut self,
        name: String,
        admin: bool,
        databases: BTreeMap<String, Access>,
    ) -> Login {
        let login = Login {
            id: hex(&random::<8>()),
            secret: hex(&random::<32>()),
        };
        let record = LoginRecord {
            name,
            secret: Digest::of(&login.secret),
            admin,
            revoked: false,
            databases,
            replicas: BTreeMap::new(),
        };
        self.logins.insert(login.id.clone(), record);
        login
    }

    pub fn add_code(&mut self, grant: NewCode, now_ms: u64, expires_ms: u64) -> String {
        self.codes.retain(|code| code.expires_ms > now_ms);
        let code = hex(&random::<16>());
        self.codes.push(CodeRecord {
            code: Digest::of(&code),
            expires_ms,
            grant,
        });
        code
    }

    /// Use up `code`. `None` when it is unknown, used or too old.
    pub fn use_code(&mut self, code: &str, now_ms: u64) -> Option<Login> {
        self.codes.retain(|code| code.expires_ms > now_ms);
        let at = self.codes.iter().position(|known| known.code.is_of(code))?;
        let NewCode {
            name,
            databases,
            admin,
            replaces,
            ..
        } = self.codes.swap_remove(at).grant;
        let login = self.add_login(name, admin, databases);
        if let Some(old) = replaces.and_then(|id| self.logins.get_mut(&id)) {
            old.revoked = true;
            let replicas = std::mem::take(&mut old.replicas);
            self.logins.get_mut(&login.id)?.replicas = replicas;
        }
        Some(login)
    }

    /// The id in `token`, when its secret is right and it was not revoked.
    pub fn identify(&self, token: &str) -> Option<String> {
        let (id, secret) = token.split_once('.')?;
        let login = self.login(id)?;
        login.secret.is_of(secret).then(|| id.to_string())
    }

    pub fn login(&self, id: &str) -> Option<&LoginRecord> {
        self.logins.get(id).filter(|login| !login.revoked)
    }

    /// The login that sends to `database` as `replica`.
    pub fn owner(&self, database: &str, replica: Id) -> Option<&str> {
        let owns = |login: &LoginRecord| {
            let replicas = login.replicas.get(database);
            replicas.is_some_and(|replicas| replicas.contains(&replica))
        };
        let mut logins = self.logins.iter();
        logins
            .find(|(_, login)| owns(login))
            .map(|(id, _)| id.as_str())
    }
}
