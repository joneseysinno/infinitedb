//! The server on a network, over plain HTTP. Put something that speaks HTTPS
//! in front of it, such as Caddy, and let only that reach it.

use std::future::Future;
use std::io;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::{Request, State};
use axum::http::{Method as HttpMethod, StatusCode, header};
use axum::response::Response;
use infinite_db_sync::Method;
use infinite_db_sync::protocol::Code;
use tokio::net::TcpListener;
use tokio::sync::Semaphore;

use crate::server::{Answer, Refusal, Server, query};

/// The longest a request waits for something new. Proxies and mobile
/// networks close a connection that is silent for longer.
const MAX_WAIT: Duration = Duration::from_secs(25);
/// The longest a request may take to arrive.
const MAX_ARRIVAL: Duration = Duration::from_secs(300);
/// Request bodies of everyone together, in KiB.
const BODIES_KIB: usize = 256 << 10;

struct Shared {
    server: Arc<Server>,
    bodies: Semaphore,
}

/// Answer requests on `listener` until `stop`.
pub async fn serve(
    server: Arc<Server>,
    listener: TcpListener,
    stop: impl Future<Output = ()> + Send + 'static,
) -> io::Result<()> {
    let shared = Arc::new(Shared {
        server,
        bodies: Semaphore::new(BODIES_KIB),
    });
    let app = Router::new().fallback(answer).with_state(shared);
    axum::serve(listener, app)
        .with_graceful_shutdown(stop)
        .await
}

async fn answer(State(shared): State<Arc<Shared>>, request: Request) -> Response {
    let answer = act(&shared, request).await.unwrap_or_else(Answer::from);
    let kind = match answer.json {
        true => "application/json",
        false => "application/octet-stream",
    };
    let status = StatusCode::from_u16(answer.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, kind)
        .header(header::CACHE_CONTROL, "no-store")
        .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff")
        .body(Body::from(answer.body))
        .expect("a plain answer")
}

/// Run `work` where it may wait for the disk. A panic in it is an answer.
async fn off<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> Result<T, Refusal> {
    let done = tokio::task::spawn_blocking(work).await;
    done.map_err(|_| Refusal::unavailable())
}

async fn act(shared: &Shared, request: Request) -> Result<Answer, Refusal> {
    let (head, body) = request.into_parts();
    let path = head.uri.path().to_string();
    let text = head.uri.query().unwrap_or_default().to_string();
    let method = match head.method {
        HttpMethod::GET => Method::Get,
        HttpMethod::PUT => Method::Put,
        HttpMethod::POST => Method::Post,
        HttpMethod::DELETE => Method::Delete,
        _ => return Err(Refusal::new(Code::NotFound, "no such method")),
    };
    // Who it is comes before the body: a stranger's is never read.
    let login = match path == "/v1/enrol" {
        true => None,
        false => {
            let token = head.headers.get(header::AUTHORIZATION);
            let token = token.and_then(|value| value.to_str().ok());
            let token = token.and_then(|value| value.strip_prefix("Bearer "));
            Some(
                shared
                    .server
                    .identify(token.ok_or_else(Refusal::unauthorized)?)?,
            )
        }
    };
    let limit = match login {
        Some(_) => shared.server.body_limit(&path),
        None => 1024,
    };
    let length = head.headers.get(header::CONTENT_LENGTH);
    let length = length.and_then(|value| value.to_str().ok()?.parse::<usize>().ok());
    let bodiless = matches!(method, Method::Get | Method::Delete);
    let length = match length {
        Some(length) => length,
        None if bodiless => 0,
        None => {
            return Err(Refusal::new(
                Code::Malformed,
                "it does not say how long it is",
            ));
        }
    };
    if length > limit {
        return Err(Refusal::new(
            Code::TooLarge,
            format!("{length} bytes, and {limit} is the most"),
        ));
    }
    // Held until the answer is there, so that many large requests at once
    // wait for each other instead of for memory.
    let room = (length.div_ceil(1024) as u32).min(BODIES_KIB as u32);
    let _room = shared.bodies.acquire_many(room).await;
    let body = tokio::time::timeout(MAX_ARRIVAL, to_bytes(body, length)).await;
    let body = match body {
        Ok(Ok(body)) => body,
        _ => {
            return Err(Refusal::new(
                Code::Malformed,
                "the request did not arrive whole",
            ));
        }
    };
    if let (Some(login), Method::Get) = (&login, method) {
        wait_for_news(shared, login, &path, &text).await?;
    }
    let server = Arc::clone(&shared.server);
    off(move || server.handle(login.as_deref(), method, &path, &text, &body)).await
}

/// `GET .../saves?after=7&wait=20000` is answered when there is an eighth
/// save, or after 20 seconds.
async fn wait_for_news(
    shared: &Shared,
    login: &str,
    path: &str,
    text: &str,
) -> Result<(), Refusal> {
    let number = |name| query(text, name).and_then(|value| value.parse::<u64>().ok());
    let (Some(after), Some(wait)) = (number("after"), number("wait")) else {
        return Ok(());
    };
    let name = path.strip_prefix("/v1/db/");
    let name = name.and_then(|rest| rest.strip_suffix("/saves"));
    let (Some(name), true) = (name, wait > 0) else {
        return Ok(());
    };
    let (server, login, name) = (
        Arc::clone(&shared.server),
        login.to_string(),
        name.to_string(),
    );
    let mut head = off(move || server.watch(&login, &name)).await??;
    let wait = Duration::from_millis(wait).min(MAX_WAIT);
    // An error is a database that closed. The answer says what is so.
    let _ = tokio::time::timeout(wait, head.wait_for(|head| *head > after)).await;
    Ok(())
}
