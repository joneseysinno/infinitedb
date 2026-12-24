//! Tokio accepts sockets and frames them. Blocking database work runs on
//! [`super::executor::RequestExecutor`] (D-EXEC, D-BLOCKING-CONTRACT).

use std::io;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;

use crate::InfiniteDb;
use crate::branch::BranchId;

use super::api::{ApiError, Request, Response};
use super::auth::TokenAuth;
use super::executor::{RequestExecutor, SubmitError};
use super::session::{AccessLevel, Session, SpaceGrant};
use super::tcp::{
    read_request_async, read_response_async, write_request_async, write_response_async,
};

const BUSY_RETRY_MS: u64 = 100;
/// Pause after a failed `accept` (for example EMFILE) before trying again.
const ACCEPT_RETRY: Duration = Duration::from_millis(50);
/// Default for [`ServerConfig::idle_timeout`].
pub const DEFAULT_IDLE_TIMEOUT: Duration = Duration::from_secs(300);

fn default_executor_threads() -> usize {
    std::thread::available_parallelism()
        .map(NonZeroUsize::get)
        .unwrap_or(4)
}

#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub max_connections: usize,
    pub default_branch: BranchId,
    pub executor_threads: usize,
    pub request_queue_capacity: usize,
    /// A connection is closed when a whole request does not arrive, or a
    /// response cannot be written, within this time. `None` never times out,
    /// which lets idle sockets hold every connection slot.
    pub idle_timeout: Option<Duration>,
    /// Token authentication. `None` gives every connection the `grants`
    /// passed to [`Server::bind`], so bind such a server only to a trusted
    /// address. `Some` requires `Hello` with a known token first.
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
            auth: None,
        }
    }
}

pub struct Server {
    listener: TcpListener,
    db: Arc<InfiniteDb>,
    config: ServerConfig,
    grants: Vec<SpaceGrant>,
    limiter: Arc<Semaphore>,
    executor: Arc<RequestExecutor>,
}

impl Server {
    pub async fn bind(
        addr: SocketAddr,
        db: Arc<InfiniteDb>,
        config: ServerConfig,
        grants: Vec<SpaceGrant>,
    ) -> io::Result<Self> {
        let listener = TcpListener::bind(addr).await?;
        let limiter = Arc::new(Semaphore::new(config.max_connections));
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
            limiter,
            executor,
        })
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// Accept connections until the task is dropped.
    ///
    /// A connection slot is taken before `accept`, so connections past
    /// `max_connections` wait in the listen backlog. A failed `accept` is
    /// retried after a short pause instead of ending the server.
    pub async fn run(self) -> io::Result<()> {
        loop {
            let permit = Arc::clone(&self.limiter)
                .acquire_owned()
                .await
                .map_err(|err| io::Error::other(err.to_string()))?;
            let stream = match self.listener.accept().await {
                Ok((stream, _)) => stream,
                Err(_) => {
                    drop(permit);
                    tokio::time::sleep(ACCEPT_RETRY).await;
                    continue;
                }
            };
            let connection = Connection {
                db: Arc::clone(&self.db),
                executor: Arc::clone(&self.executor),
                branch: self.config.default_branch,
                grants: self.grants.clone(),
                auth: self.config.auth.clone(),
                idle: self.config.idle_timeout,
            };
            tokio::spawn(async move {
                let _permit = permit;
                let _ = connection.serve(stream).await;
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
}

impl Connection {
    async fn serve(self, mut stream: TcpStream) -> io::Result<()> {
        stream.set_nodelay(true)?;
        let grants = match &self.auth {
            None => self.grants.clone(),
            Some(auth) => match self.authenticate(&mut stream, auth).await? {
                Some(grants) => grants,
                None => return Ok(()),
            },
        };
        let opened_at = self.db.inner().capture_version_vector().fetch_ceiling();
        let mut session = Session::open_at_revision(self.branch, 0, opened_at, grants);
        if self.auth.is_some() {
            session = session.shared_by_grants();
        }
        let session = Arc::new(session);
        loop {
            let request = self.read(&mut stream).await?;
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
            self.write(&mut stream, &response).await?;
        }
    }

    /// Answer `Ping` and refuse everything else until `Hello` arrives. A
    /// wrong token closes the connection: `Ok(None)`.
    async fn authenticate(
        &self,
        stream: &mut TcpStream,
        auth: &TokenAuth,
    ) -> io::Result<Option<Vec<SpaceGrant>>> {
        loop {
            match self.read(stream).await? {
                Request::Ping => self.write(stream, &Response::Pong).await?,
                Request::Hello { token } => {
                    return match auth.grants_for(&token) {
                        Some(grants) => {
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

    async fn read(&self, stream: &mut TcpStream) -> io::Result<Request> {
        match self.idle {
            None => read_request_async(stream).await,
            Some(limit) => tokio::time::timeout(limit, read_request_async(stream))
                .await
                .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "idle connection"))?,
        }
    }

    async fn write(&self, stream: &mut TcpStream, response: &Response) -> io::Result<()> {
        match self.idle {
            None => write_response_async(stream, response).await,
            Some(limit) => tokio::time::timeout(limit, write_response_async(stream, response))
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
