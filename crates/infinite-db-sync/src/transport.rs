use std::fmt;
use std::io;
use std::sync::Arc;
use std::time::Duration;

use crate::error::SyncError;
use crate::protocol::Login;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Method {
    Get,
    Put,
    Post,
    Delete,
}

/// One request to the server.
#[derive(Clone)]
pub struct Request {
    pub method: Method,
    /// From `/v1` on, with the query.
    pub path: String,
    /// `None` only when enrolling.
    pub token: Option<String>,
    pub body: Vec<u8>,
}

impl fmt::Debug for Request {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let bytes = self.body.len();
        write!(f, "{:?} {} ({bytes} bytes)", self.method, self.path)
    }
}

#[derive(Debug, Clone)]
pub struct Response {
    pub status: u16,
    pub body: Vec<u8>,
}

/// Carries requests to a server. [`Http`] does it over the network. A program
/// with its own HTTP client, or a test that loses answers on purpose, brings
/// another.
pub trait Transport: Send + Sync {
    /// An error means that no answer came. The server may still have done
    /// what was asked.
    fn send(&self, request: &Request) -> io::Result<Response>;
}

/// The largest answer read into memory.
const MAX_ANSWER: u64 = 1 << 30;

/// HTTPS, one connection kept open between requests.
pub struct Http {
    base: String,
    agent: ureq::Agent,
}

impl Http {
    /// `url` is the server without a path, such as `https://sync.example.com`.
    ///
    /// Plain `http` is taken for this computer only: the login would cross
    /// the network for anyone to read.
    pub fn new(url: &str) -> Result<Self, SyncError> {
        let base = url.trim_end_matches('/').to_string();
        let bad = |why: &str| SyncError::Local(format!("{url}: {why}"));
        let uri: ureq::http::Uri = base.parse().map_err(|_| bad("not a web address"))?;
        let host = uri.host().ok_or_else(|| bad("no host in it"))?;
        let local = matches!(host, "localhost" | "127.0.0.1" | "[::1]");
        match uri.scheme_str() {
            Some("https") => {}
            Some("http") if local => {}
            _ => return Err(bad("it has to start with https://")),
        }
        // Marked deprecated for having no post-quantum key exchange. The other
        // provider needs a C toolchain on every computer that builds this.
        #[allow(deprecated)]
        let provider = rustls::crypto::ring::default_provider();
        let tls = ureq::tls::TlsConfig::builder()
            .unversioned_rustls_crypto_provider(Arc::new(provider))
            .build();
        let agent = ureq::Agent::config_builder()
            .tls_config(tls)
            .http_status_as_error(false)
            // A redirect would carry the login to another address.
            .max_redirects(0)
            .timeout_connect(Some(Duration::from_secs(15)))
            .timeout_global(Some(Duration::from_secs(300)))
            .build()
            .new_agent();
        Ok(Self { base, agent })
    }
}

impl Transport for Http {
    fn send(&self, request: &Request) -> io::Result<Response> {
        let url = format!("{}{}", self.base, request.path);
        let token = request
            .token
            .as_ref()
            .map(|token| format!("Bearer {token}"));
        macro_rules! with_login {
            ($builder:expr) => {
                match &token {
                    Some(token) => $builder.header("authorization", token),
                    None => $builder,
                }
            };
        }
        let answer = match request.method {
            Method::Get => with_login!(self.agent.get(&url)).call(),
            Method::Delete => with_login!(self.agent.delete(&url)).call(),
            Method::Put => with_login!(self.agent.put(&url)).send(&request.body[..]),
            Method::Post => with_login!(self.agent.post(&url)).send(&request.body[..]),
        };
        let mut answer = answer.map_err(io::Error::other)?;
        let status = answer.status().as_u16();
        let body = answer.body_mut().with_config().limit(MAX_ANSWER);
        Ok(Response {
            status,
            body: body.read_to_vec().map_err(io::Error::other)?,
        })
    }
}

/// A server, and who this computer is there.
pub(crate) struct Client {
    pub transport: Arc<dyn Transport>,
    pub login: Login,
}
