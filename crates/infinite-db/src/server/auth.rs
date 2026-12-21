//! Token authentication for TCP connections.
//!
//! When [`super::ServerConfig::auth`] is set, a connection must send
//! [`super::Request::Hello`] with a known token before any request other than
//! `Ping`. The token picks that connection's space grants. A wrong token is
//! answered `Unauthorized` and the connection is closed.
//!
//! Only a blake3 digest of each token is kept, and a lookup compares every
//! entry in constant time per entry, so neither memory nor timing gives the
//! token away. Tokens are not a substitute for TLS: on an untrusted network,
//! terminate TLS in front of the server or bind it to a private address.

use std::fmt;

use super::session::SpaceGrant;

/// Shortest token [`TokenAuth::insert`] accepts.
pub const MIN_TOKEN_LEN: usize = 16;

/// Secret bytes a client presents in `Hello`. `Debug` does not print them.
#[derive(Clone, PartialEq, Eq)]
pub struct AuthToken(Vec<u8>);

impl AuthToken {
    pub fn new(bytes: impl Into<Vec<u8>>) -> Self {
        Self(bytes.into())
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

impl fmt::Debug for AuthToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AuthToken(<redacted>)")
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum TokenError {
    /// The token is shorter than [`MIN_TOKEN_LEN`] bytes.
    TooShort,
    /// Another entry already has this token.
    Duplicate,
}

impl fmt::Display for TokenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TooShort => write!(f, "token is shorter than {MIN_TOKEN_LEN} bytes"),
            Self::Duplicate => f.write_str("token is already registered"),
        }
    }
}

impl std::error::Error for TokenError {}

/// Tokens and the grants each one opens.
#[derive(Clone, Default)]
pub struct TokenAuth {
    entries: Vec<(blake3::Hash, Vec<SpaceGrant>)>,
}

impl fmt::Debug for TokenAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TokenAuth")
            .field("tokens", &self.entries.len())
            .finish()
    }
}

impl TokenAuth {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register `token` with the grants a connection that presents it gets.
    pub fn insert(
        &mut self,
        token: impl AsRef<[u8]>,
        grants: Vec<SpaceGrant>,
    ) -> Result<(), TokenError> {
        let token = token.as_ref();
        if token.len() < MIN_TOKEN_LEN {
            return Err(TokenError::TooShort);
        }
        let digest = blake3::hash(token);
        if self.entries.iter().any(|(known, _)| *known == digest) {
            return Err(TokenError::Duplicate);
        }
        self.entries.push((digest, grants));
        Ok(())
    }

    /// Builder form of [`Self::insert`].
    pub fn with_token(
        mut self,
        token: impl AsRef<[u8]>,
        grants: Vec<SpaceGrant>,
    ) -> Result<Self, TokenError> {
        self.insert(token, grants)?;
        Ok(self)
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// The grants for `token`, or `None` when it is unknown.
    ///
    /// Every entry is compared, and `blake3::Hash` equality is constant time,
    /// so the time taken does not depend on which entry matched.
    pub fn grants_for(&self, token: &AuthToken) -> Option<Vec<SpaceGrant>> {
        let digest = blake3::hash(token.as_bytes());
        let mut found = None;
        for (known, grants) in &self.entries {
            if *known == digest && found.is_none() {
                found = Some(grants.clone());
            }
        }
        found
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::SpaceId;
    use crate::server::session::AccessLevel;

    fn grant(space: u64) -> Vec<SpaceGrant> {
        vec![SpaceGrant {
            space: SpaceId(space),
            level: AccessLevel::ReadWrite,
        }]
    }

    #[test]
    fn a_known_token_returns_its_grants_and_an_unknown_one_none() {
        let auth = TokenAuth::new()
            .with_token(b"first-token-0123456", grant(1))
            .unwrap()
            .with_token(b"second-token-012345", grant(2))
            .unwrap();
        let first = auth
            .grants_for(&AuthToken::new(b"first-token-0123456".to_vec()))
            .unwrap();
        assert_eq!(first[0].space, SpaceId(1));
        let second = auth
            .grants_for(&AuthToken::new(b"second-token-012345".to_vec()))
            .unwrap();
        assert_eq!(second[0].space, SpaceId(2));
        assert!(
            auth.grants_for(&AuthToken::new(b"wrong-token-0123456".to_vec()))
                .is_none()
        );
    }

    #[test]
    fn short_and_duplicate_tokens_are_refused() {
        let mut auth = TokenAuth::new();
        assert_eq!(auth.insert(b"short", grant(1)), Err(TokenError::TooShort));
        auth.insert(b"long-enough-token!", grant(1)).unwrap();
        assert_eq!(
            auth.insert(b"long-enough-token!", grant(2)),
            Err(TokenError::Duplicate)
        );
    }

    #[test]
    fn debug_does_not_print_secrets() {
        let token = AuthToken::new(b"super-secret-token".to_vec());
        assert!(!format!("{token:?}").contains("secret"));
        let auth = TokenAuth::new()
            .with_token(b"super-secret-token", grant(1))
            .unwrap();
        assert!(!format!("{auth:?}").contains("secret"));
    }
}
