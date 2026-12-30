//! TCP server. Socket threads frame requests. A dedicated pool runs them.
//!
//! See D-EXEC in the 0.4.1 semantics file: `handle_request` does not run on a
//! tokio thread. Cut tokens and the claim feed are the 0.5 additions.

pub mod api;
pub mod auth;
pub mod codec;
pub mod executor;
mod queued;
pub mod runtime;
pub mod session;
mod slots;
pub mod tcp;

pub use api::{ApiError, Request, Response};
pub use auth::{AuthToken, MIN_TOKEN_LEN, TokenAuth, TokenError};
pub use executor::{RequestExecutor, SubmitError};
pub(crate) use queued::QueuedIds;
pub use runtime::{Server, ServerConfig, admin_grants, client_roundtrip};
pub use session::{AccessLevel, Session, SpaceGrant};
