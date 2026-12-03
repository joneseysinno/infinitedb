//! Tokio accepts sockets and frames them. Blocking database work runs on
//! [`super::executor::RequestExecutor`] (D-EXEC, D-BLOCKING-CONTRACT).

use std::io;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::sync::Arc;

use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;

use crate::InfiniteDb;
use crate::branch::BranchId;

use super::api::{ApiError, Request, Response};
use super::executor::{RequestExecutor, SubmitError};
use super::session::{AccessLevel, Session, SpaceGrant};
use super::tcp::{
    read_request_async, read_response_async, write_request_async, write_response_async,
};

const BUSY_RETRY_MS: u64 = 100;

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
}

impl Default for ServerConfig {
    fn default() -> Self {
        let max_connections = 128;
        Self {
            max_connections,
            default_branch: BranchId::MAIN,
            executor_threads: default_executor_threads(),
            request_queue_capacity: max_connections,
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

    pub async fn run(self) -> io::Result<()> {
        loop {
            let (stream, _) = self.listener.accept().await?;
            let permit = Arc::clone(&self.limiter)
                .acquire_owned()
                .await
                .map_err(|err| io::Error::other(err.to_string()))?;
            let db = Arc::clone(&self.db);
            let executor = Arc::clone(&self.executor);
            let grants = self.grants.clone();
            let branch = self.config.default_branch;
            tokio::spawn(async move {
                let _permit = permit;
                let _ = serve_connection(stream, db, executor, branch, grants).await;
            });
        }
    }
}

async fn serve_connection(
    mut stream: TcpStream,
    db: Arc<InfiniteDb>,
    executor: Arc<RequestExecutor>,
    branch: BranchId,
    grants: Vec<SpaceGrant>,
) -> io::Result<()> {
    let opened_at = db.inner().capture_version_vector().fetch_ceiling();
    let session = Arc::new(Session::open_at_revision(branch, 0, opened_at, grants));
    loop {
        let request = read_request_async(&mut stream).await?;
        let response = match executor.submit(request, Arc::clone(&session)).await {
            Ok(response) => response,
            Err(SubmitError::Busy) => Response::Error(ApiError::Busy {
                retry_hint_ms: BUSY_RETRY_MS,
            }),
            Err(SubmitError::Stopped) => {
                Response::Error(ApiError::Internal("request executor stopped".into()))
            }
        };
        write_response_async(&mut stream, &response).await?;
    }
}

pub async fn client_roundtrip(addr: SocketAddr, request: Request) -> io::Result<Response> {
    let mut stream = TcpStream::connect(addr).await?;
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
