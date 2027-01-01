use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use infinite_db::InfiniteDb;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::error::SyncError;
use crate::link::{Link, SyncReport};
use crate::protocol::{Code, Enrol, ErrorBody, Login};
use crate::transport::{Client, Http, Method, Request, Response, Transport};

/// A server, seen by one login.
#[derive(Clone)]
pub struct Remote(pub(crate) Arc<Client>);

/// The answer's body, or what the server said instead.
fn checked(response: Response) -> Result<Vec<u8>, SyncError> {
    if (200..300).contains(&response.status) {
        return Ok(response.body);
    }
    // A proxy in front of the server answers in its own way.
    Err(match serde_json::from_slice(&response.body) {
        Ok(body) => SyncError::Server(body),
        Err(_) if response.status >= 500 => SyncError::Server(ErrorBody::new(
            Code::Unavailable,
            format!("status {}", response.status),
        )),
        Err(_) => SyncError::Protocol(format!("status {}", response.status)),
    })
}

fn read<T: DeserializeOwned>(body: &[u8]) -> Result<T, SyncError> {
    serde_json::from_slice(body).map_err(|err| SyncError::Protocol(err.to_string()))
}

impl Remote {
    /// Trade a one-time code for a login. Once per computer, or program.
    pub fn enrol(url: &str, code: &str) -> Result<Login, SyncError> {
        Self::enrol_over(&Http::new(url)?, code)
    }

    pub fn enrol_over(transport: &dyn Transport, code: &str) -> Result<Login, SyncError> {
        let code = Enrol { code: code.into() };
        let request = Request {
            method: Method::Post,
            path: "/v1/enrol".into(),
            token: None,
            body: serde_json::to_vec(&code).expect("plain data"),
        };
        read(&checked(
            transport.send(&request).map_err(SyncError::Offline)?,
        )?)
    }

    pub fn connect(url: &str, login: &Login) -> Result<Self, SyncError> {
        Ok(Self::over(Arc::new(Http::new(url)?), login))
    }

    pub fn over(transport: Arc<dyn Transport>, login: &Login) -> Self {
        Self(Arc::new(Client {
            transport,
            login: login.clone(),
        }))
    }

    /// Send a request, and wait and send it again when the server says that
    /// it is too many.
    pub(crate) fn send(
        &self,
        method: Method,
        path: String,
        body: Vec<u8>,
    ) -> Result<Vec<u8>, SyncError> {
        let request = Request {
            method,
            path,
            token: Some(self.0.login.token()),
            body,
        };
        let mut patience = Duration::from_secs(60);
        loop {
            let response = self.0.transport.send(&request);
            let err = match checked(response.map_err(SyncError::Offline)?) {
                Ok(body) => return Ok(body),
                Err(err) => err,
            };
            let wait = match &err {
                SyncError::Server(body) if body.code == Code::SlowDown => body.retry_after_ms,
                _ => None,
            };
            let Some(wait) = wait.map(Duration::from_millis) else {
                return Err(err);
            };
            match patience.checked_sub(wait) {
                Some(left) => patience = left,
                None => return Err(err),
            }
            std::thread::sleep(wait);
        }
    }

    pub(crate) fn get<T: DeserializeOwned>(&self, path: String) -> Result<T, SyncError> {
        read(&self.send(Method::Get, path, Vec::new())?)
    }

    /// A request of [`crate::protocol`] whose answer is JSON, for programs
    /// that manage databases and logins.
    pub fn call<T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        body: &impl Serialize,
    ) -> Result<T, SyncError> {
        let body = serde_json::to_vec(body).expect("plain data");
        read(&self.send(method, path.into(), body)?)
    }
}

/// The databases this computer keeps. The program says which: nothing is kept
/// or synced that was not named with [`Self::keep`].
pub struct Connector {
    remote: Remote,
    links: BTreeMap<String, Link>,
}

impl Connector {
    pub fn new(remote: Remote) -> Self {
        Self {
            remote,
            links: BTreeMap::new(),
        }
    }

    /// Keep `db` in step with the server's database `name`. `state` is a
    /// folder for what the sync has to remember. It belongs to this one
    /// database: put it beside the database's folder, not inside.
    pub fn keep(
        &mut self,
        name: &str,
        db: Arc<InfiniteDb>,
        state: impl AsRef<Path>,
    ) -> Result<&mut Link, SyncError> {
        let link = Link::open(self.remote.clone(), name, db, state)?;
        self.links.insert(name.into(), link);
        Ok(self.links.get_mut(name).expect("just put there"))
    }

    /// Stop syncing a database. Nothing is deleted, here or there.
    pub fn let_go(&mut self, name: &str) -> Option<Link> {
        self.links.remove(name)
    }

    pub fn link(&mut self, name: &str) -> Option<&mut Link> {
        self.links.get_mut(name)
    }

    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.links.keys().map(String::as_str)
    }

    /// Sync every database once. One that fails does not stop the others.
    pub fn sync_all(&mut self) -> Vec<(String, Result<SyncReport, SyncError>)> {
        let links = self.links.iter_mut();
        links
            .map(|(name, link)| (name.clone(), link.sync()))
            .collect()
    }
}
