//! Tokio accepts sockets and frames them. Blocking database work runs on
//! [`super::executor::RequestExecutor`] (D-EXEC, D-BLOCKING-CONTRACT).

use std::io;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use tokio::net::{TcpListener, TcpStream};

use crate::InfiniteDb;
use crate::branch::BranchId;

use super::api::{ApiError, Request, Response};
use super::auth::TokenAuth;
use super::codec::{MAX_FRAME, encode_response};
use super::executor::{RequestExecutor, SubmitError};
use super::session::{AccessLevel, Session, SpaceGrant};
use super::slots::{Holder, Slot, Slots, client_address};
use super::tcp::{read_request_within, read_response_async, write_async, write_request_async};

const BUSY_RETRY_MS: u64 = 100;
/// Pause after a failed `accept` (for example EMFILE) before trying again.
const ACCEPT_RETRY: Duration = Duration::from_millis(50);
/// Default for [`ServerConfig::idle_timeout`].
pub const DEFAULT_IDLE_TIMEOUT: Duration = Duration::from_secs(300);
/// The largest request before `Hello`, and more than a `Hello` needs. A
/// stranger could make the server hold 64 MiB a connection otherwise
/// (D-050-99).
const STRANGER_BYTES: usize = 4096;
/// Default for [`ServerConfig::max_uncommitted_bytes`].
pub const DEFAULT_UNCOMMITTED_BYTES: usize = 256 << 20;

fn default_executor_threads() -> usize {
    std::thread::available_parallelism()
        .map(NonZeroUsize::get)
        .unwrap_or(4)
}

#[derive(Debug, Clone)]
pub struct ServerConfig {
    /// Connections served at once. One client can use them all while nobody
    /// else wants one. When they are taken and another arrives, the client
    /// with the most gives up its longest-idle one, so a client that keeps
    /// spare connections open must be ready to connect again (D-050-82).
    /// Clients are told apart by token, or by address without tokens.
    pub max_connections: usize,
    pub default_branch: BranchId,
    pub executor_threads: usize,
    pub request_queue_capacity: usize,
    /// A connection is closed when a whole request does not arrive, or a
    /// response cannot be written, within this time. `None` never times out,
    /// which lets idle sockets hold every connection slot.
    pub idle_timeout: Option<Duration>,
    /// The most a connection may queue between commits, in bytes of claims.
    /// They are in memory until then. More is refused, and what is queued
    /// can still be committed (D-050-99).
    pub max_uncommitted_bytes: usize,
    /// Token authentication. `None` gives every connection the `grants`
    /// passed to [`Server::bind`], so such a server binds only to this
    /// computer (a loopback address). `Some` requires `Hello` with a known token first.
    pub auth: Option<Arc<TokenAuth>>,
}

impl Default for ServerConfig {
    fn default() -> Self {
        let max_connections = 128;
        Self {
            max_connections,
            default_branch: BranchId::MAIN,
            executor_threads: default_executor_threads(),
            request_queue_capacity: max_connections,
            idle_timeout: Some(DEFAULT_IDLE_TIMEOUT),
            max_uncommitted_bytes: DEFAULT_UNCOMMITTED_BYTES,
            auth: None,
        }
    }
}

pub struct Server {
    listener: TcpListener,
    db: Arc<InfiniteDb>,
    config: ServerConfig,
    grants: Vec<SpaceGrant>,
    slots: Arc<Slots>,
    executor: Arc<RequestExecutor>,
}

impl Server {
    /// Listen on `addr`. Without [`ServerConfig::auth`], `grants` that would
    /// be open to other computers are refused with `InvalidInput`
    /// (D-050-97).
    pub async fn bind(
        addr: SocketAddr,
        db: Arc<InfiniteDb>,
        config: ServerConfig,
        grants: Vec<SpaceGrant>,
    ) -> io::Result<Self> {
        if config.auth.is_none() && !grants.is_empty() && !addr.ip().to_canonical().is_loopback() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "{addr} can be reached from other computers, and without tokens \
                     everyone who reaches it would get these grants; set ServerConfig::auth"
                ),
            ));
        }
        let listener = TcpListener::bind(addr).await?;
        let slots = Slots::new(config.max_connections);
        let executor = Arc::new(RequestExecutor::start(
            Arc::clone(&db),
            config.executor_threads,
            config.request_queue_capacity,
        ));
        Ok(Self {
            listener,
            db,
            config,
            grants,
            slots,
            executor,
        })
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// Accept connections until the task is dropped.
    ///
    /// A connection past `max_connections` takes the slot of an idle one
    /// (see [`ServerConfig::max_connections`]). A failed `accept` is retried
    /// after a short pause instead of ending the server.
    pub async fn run(self) -> io::Result<()> {
        loop {
            let (stream, peer) = match self.listener.accept().await {
                Ok(accepted) => accepted,
                Err(_) => {
                    tokio::time::sleep(ACCEPT_RETRY).await;
                    continue;
                }
            };
            let address = client_address(peer.ip());
            let slot = self
                .slots
                .take(match self.config.auth {
                    Some(_) => Holder::Nameless(address),
                    None => Holder::Address(address),
                })
                .await;
            let connection = Connection {
                db: Arc::clone(&self.db),
                executor: Arc::clone(&self.executor),
                branch: self.config.default_branch,
                grants: self.grants.clone(),
                auth: self.config.auth.clone(),
                idle: self.config.idle_timeout,
                max_uncommitted_bytes: self.config.max_uncommitted_bytes,
            };
            tokio::spawn(async move {
                tokio::select! {
                    // First, so a slot given away starts no new request.
                    biased;
                    () = slot.closed() => {}
                    _ = connection.serve(stream, &slot) => {}
                }
            });
        }
    }
}

struct Connection {
    db: Arc<InfiniteDb>,
    executor: Arc<RequestExecutor>,
    branch: BranchId,
    grants: Vec<SpaceGrant>,
    auth: Option<Arc<TokenAuth>>,
    idle: Option<Duration>,
    max_uncommitted_bytes: usize,
}

impl Connection {
    async fn serve(self, mut stream: TcpStream, slot: &Slot) -> io::Result<()> {
        stream.set_nodelay(true)?;
        let grants = match &self.auth {
            None => self.grants.clone(),
            Some(auth) => match self.authenticate(&mut stream, auth, slot).await? {
                Some(grants) => grants,
                None => return Ok(()),
            },
        };
        let opened_at = self.db.inner().capture_version_vector().fetch_ceiling();
        let mut session = Session::open_at_revision(self.branch, 0, opened_at, grants)
            .with_max_uncommitted_bytes(self.max_uncommitted_bytes);
        if self.auth.is_some() {
            session = session.shared_by_grants();
        }
        let session = Arc::new(session);
        loop {
            let request = self.read(&mut stream, MAX_FRAME).await?;
            if !slot.begin() {
                return Ok(());
            }
            let response = match request {
                Request::Hello { .. } if self.auth.is_some() => Response::Error(
                    ApiError::Rejected("connection is already authenticated".into()),
                ),
                request => match self.executor.submit(request, Arc::clone(&session)).await {
                    Ok(response) => response,
                    Err(SubmitError::Busy) => Response::Error(ApiError::Busy {
                        retry_hint_ms: BUSY_RETRY_MS,
                    }),
                    Err(SubmitError::Stopped) => {
                        Response::Error(ApiError::Internal("request executor stopped".into()))
                    }
                },
            };
            slot.wait();
            self.write(&mut stream, &response).await?;
        }
    }

    /// Answer `Ping` and refuse everything else until `Hello` arrives. A
    /// wrong token closes the connection: `Ok(None)`.
    async fn authenticate(
        &self,
        stream: &mut TcpStream,
        auth: &TokenAuth,
        slot: &Slot,
    ) -> io::Result<Option<Vec<SpaceGrant>>> {
        loop {
            match self.read(stream, STRANGER_BYTES).await? {
                Request::Ping => self.write(stream, &Response::Pong).await?,
                Request::Hello { token } => {
                    return match auth.grants_for(&token) {
                        Some(grants) => {
                            slot.name(Holder::Token(blake3::hash(token.as_bytes())));
                            self.write(stream, &Response::Welcome).await?;
                            Ok(Some(grants))
                        }
                        None => {
                            self.write(stream, &Response::Error(ApiError::Unauthorized))
                                .await?;
                            Ok(None)
                        }
                    };
                }
                _ => {
                    self.write(stream, &Response::Error(ApiError::Unauthorized))
                        .await?
                }
            }
        }
    }

    async fn read(&self, stream: &mut TcpStream, most: usize) -> io::Result<Request> {
        match self.idle {
            None => read_request_within(stream, most).await,
            Some(limit) => tokio::time::timeout(limit, read_request_within(stream, most))
                .await
                .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "idle connection"))?,
        }
    }

    async fn write(&self, stream: &mut TcpStream, response: &Response) -> io::Result<()> {
        let mut payload = encode_response(response)?;
        if payload.len() > MAX_FRAME {
            payload = encode_response(&Response::Error(ApiError::Rejected(
                "the answer is over 64 MiB; ask for less at a time".into(),
            )))?;
        }
        match self.idle {
            None => write_async(stream, &payload).await,
            Some(limit) => tokio::time::timeout(limit, write_async(stream, &payload))
                .await
                .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "slow reader"))?,
        }
    }
}

pub async fn client_roundtrip(addr: SocketAddr, request: Request) -> io::Result<Response> {
    let mut stream = TcpStream::connect(addr).await?;
    stream.set_nodelay(true)?;
    write_request_async(&mut stream, &request).await?;
    read_response_async(&mut stream).await
}

pub fn admin_grants(space_ids: &[u64]) -> Vec<SpaceGrant> {
    space_ids
        .iter()
        .map(|id| SpaceGrant {
            space: crate::ids::SpaceId(*id),
            level: AccessLevel::Admin,
        })
        .collect()
}
