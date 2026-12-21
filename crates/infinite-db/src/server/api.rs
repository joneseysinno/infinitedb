//! The wire request set. Every call is the embedded surface, plus a cut token
//! where the embedded method takes a [`SealedCut`](crate::SealedCut).
//!
//! `Commit` means the batch is durable and visible to the next read on that
//! connection. Seal, then pass the cut token, for a repeatable cut.
//! See D-050-18.

use std::time::Duration;

use infinite_db_vkey::VectorKey;
use infinite_db_vkey::scalar::{BoxQuery, LaneSpan};

use crate::InfiniteDb;
use crate::branch::BranchId;
use crate::claim::Claim;
use crate::ids::{NodeId, RevisionId, SpaceId};
use crate::kind::{Kind, Polarity};
use crate::merge::MergeStrategy;
use crate::presence::Presence;
use crate::provenance::FrameId;
use crate::sealed_cut::ReadView;
use crate::session::VersionVector;

use super::session::Session;

/// One inclusive lane of a chart box, in the same bit layout as [`LaneSpan`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WireSpan {
    pub lo_bits: u64,
    pub hi_bits: u64,
    pub len_bits: u16,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Request {
    Ping,
    Assert(Box<Claim>),
    Tombstone {
        id: NodeId,
        scope: SpaceId,
        kind: Kind,
    },
    Commit,
    Fetch {
        id: NodeId,
    },
    Incident {
        node: NodeId,
        polarity: Option<Polarity>,
        kind: Option<Kind>,
    },
    ChartCell {
        container: NodeId,
        cell: VectorKey,
    },
    ChartBox {
        container: NodeId,
        lanes: Vec<WireSpan>,
    },
    /// Non-monotone. `token` is the value [`Request::SealCut`] returned on this
    /// connection. `None` is rejected.
    Presence {
        id: NodeId,
        token: Option<u128>,
    },
    /// Non-monotone. Frame resolution requires a cut token.
    IterateKind {
        frame: FrameId,
        scope: SpaceId,
        kind: Kind,
        token: Option<u128>,
    },
    SealCut,
    Subscribe {
        cursor: VersionVector,
        limit: u32,
    },
    Fork {
        name: String,
        scopes: Vec<SpaceId>,
    },
    Merge {
        branch: BranchId,
        strategy: MergeStrategy,
    },
    /// Authenticate the connection. The connection loop answers this before
    /// any other request when the server has [`super::TokenAuth`]; see
    /// [`super::ServerConfig::auth`].
    Hello {
        token: super::auth::AuthToken,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Response {
    Pong,
    Ack {
        revision: RevisionId,
    },
    Claims(Vec<Claim>),
    Ids(Vec<NodeId>),
    Presence(Presence),
    Cut {
        token: u128,
    },
    Feed(Vec<Claim>),
    Committed {
        last: RevisionId,
    },
    Forked(BranchId),
    Merged {
        applied: usize,
    },
    /// The `Hello` token was accepted.
    Welcome,
    Error(ApiError),
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ApiError {
    Unauthorized,
    CutRequired,
    InvalidCut,
    BehindRetention,
    Busy { retry_hint_ms: u64 },
    Rejected(String),
    Internal(String),
}

pub fn handle_request(db: &InfiniteDb, session: &Session, request: Request) -> Response {
    match request {
        Request::Ping => Response::Pong,
        // The connection loop owns authentication. Reaching the executor
        // means the server has no token auth or the connection already
        // authenticated.
        Request::Hello { .. } => Response::Error(ApiError::Rejected(
            "hello is not accepted on this connection".into(),
        )),
        Request::Assert(claim) => assert_claim(db, session, *claim),
        Request::Tombstone { id, scope, kind } => {
            if !session.can_write(scope) {
                return Response::Error(ApiError::Unauthorized);
            }
            let mut writer = session.writer();
            let session = match ensure_writer(db, &mut writer) {
                Ok(session) => session,
                Err(response) => return response,
            };
            match db.tombstone(session, id, scope, kind) {
                Ok(revision) => Response::Ack { revision },
                Err(err) => Response::Error(ApiError::Rejected(err.to_string())),
            }
        }
        Request::Commit => {
            let writer = session.writer().take();
            let Some(writer) = writer else {
                return Response::Error(ApiError::Rejected(
                    "no pending session intent to commit".into(),
                ));
            };
            match db.commit(&writer) {
                Ok(outcome) => Response::Committed {
                    last: outcome.checkpoint.last_revision,
                },
                Err(err) => {
                    *session.writer() = Some(writer);
                    Response::Error(ApiError::Rejected(err.to_string()))
                }
            }
        }
        Request::Fetch { id } => Response::Claims(db.fetch(id, ReadView::Live)),
        Request::Incident {
            node,
            polarity,
            kind,
        } => match db.incident(node, polarity, kind.as_ref(), ReadView::Live) {
            Ok(rows) => Response::Ids(rows.into_iter().map(|(id, _)| id).collect()),
            Err(err) => Response::Error(ApiError::Rejected(err.to_string())),
        },
        Request::ChartCell { container, cell } => {
            match db.chart_cell(container, &cell, ReadView::Live) {
                Ok(ids) => Response::Ids(ids),
                Err(crate::engine_error::EngineError::BehindRetention { .. }) => {
                    Response::Error(ApiError::BehindRetention)
                }
                Err(err) => Response::Error(ApiError::Rejected(err.to_string())),
            }
        }
        Request::ChartBox { container, lanes } => {
            let region = BoxQuery {
                lanes: lanes
                    .into_iter()
                    .map(|lane| LaneSpan {
                        lo_bits: lane.lo_bits,
                        hi_bits: lane.hi_bits,
                        len_bits: lane.len_bits,
                    })
                    .collect(),
            };
            match db.chart_box(container, &region, ReadView::Live) {
                Ok(ids) => Response::Ids(ids),
                Err(crate::engine_error::EngineError::BehindRetention { .. }) => {
                    Response::Error(ApiError::BehindRetention)
                }
                Err(err) => Response::Error(ApiError::Rejected(err.to_string())),
            }
        }
        Request::Presence { id, token } => match require_cut(session, token) {
            Ok(cut) => match db.presence(id, &cut) {
                Ok(presence) => Response::Presence(presence),
                Err(err) => Response::Error(ApiError::Rejected(err.to_string())),
            },
            Err(response) => response,
        },
        Request::IterateKind {
            frame,
            scope,
            kind,
            token,
        } => match require_cut(session, token) {
            Ok(cut) => match db.iterate_kind(frame, scope, &kind, &cut) {
                Ok(claims) => Response::Claims(claims),
                Err(err) => Response::Error(ApiError::Rejected(err.to_string())),
            },
            Err(response) => response,
        },
        Request::SealCut => match db.seal(Duration::from_secs(2)) {
            Ok(cut) => Response::Cut {
                token: session.issue_cut(cut),
            },
            Err(err) => Response::Error(ApiError::Rejected(err.to_string())),
        },
        Request::Subscribe { cursor, limit } => match db.subscribe(&cursor) {
            Ok(mut stream) => {
                let count = if limit == 0 {
                    usize::MAX
                } else {
                    limit as usize
                };
                Response::Feed(stream.next_chunk(count))
            }
            Err(crate::feed::FeedError::BehindRetention { .. }) => {
                Response::Error(ApiError::BehindRetention)
            }
            Err(crate::feed::FeedError::NotCaughtUp) => Response::Error(ApiError::Rejected(
                "feed index did not catch up before the deadline".into(),
            )),
        },
        Request::Fork { name, scopes } => {
            if !session.can_manage_branches() {
                return Response::Error(ApiError::Unauthorized);
            }
            match db.fork_branch(&name, scopes.into_iter().collect()) {
                Ok(id) => Response::Forked(id),
                Err(err) => Response::Error(ApiError::Rejected(err.to_string())),
            }
        }
        Request::Merge { branch, strategy } => {
            if !session.can_manage_branches() {
                return Response::Error(ApiError::Unauthorized);
            }
            match db.merge_branch(branch, strategy) {
                Ok(result) => Response::Merged {
                    applied: result.applied.len(),
                },
                Err(err) => Response::Error(ApiError::Rejected(err.to_string())),
            }
        }
    }
}

fn assert_claim(db: &InfiniteDb, session: &Session, claim: Claim) -> Response {
    if !session.can_write(claim.scope()) {
        return Response::Error(ApiError::Unauthorized);
    }
    let mut writer = session.writer();
    let write_session = match ensure_writer(db, &mut writer) {
        Ok(session) => session,
        Err(response) => return response,
    };
    match db.assert_claim(write_session, claim) {
        Ok(revision) => Response::Ack { revision },
        Err(err) => Response::Error(ApiError::Rejected(err.to_string())),
    }
}

fn ensure_writer<'a>(
    db: &InfiniteDb,
    slot: &'a mut Option<crate::session::WriteSession>,
) -> Result<&'a crate::session::WriteSession, Response> {
    if slot.is_none() {
        match db.open_session() {
            Ok(session) => *slot = Some(session),
            Err(err) => return Err(Response::Error(ApiError::Internal(err.to_string()))),
        }
    }
    Ok(slot.as_ref().expect("writer was just installed"))
}

fn require_cut(
    session: &Session,
    token: Option<u128>,
) -> Result<crate::sealed_cut::SealedCut, Response> {
    let Some(token) = token else {
        return Err(Response::Error(ApiError::CutRequired));
    };
    session
        .cut(token)
        .ok_or(Response::Error(ApiError::InvalidCut))
}
