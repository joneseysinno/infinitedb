//! The wire request set. Every call is the embedded surface, plus a cut token
//! where the embedded method takes a [`SealedCut`](crate::SealedCut).
//!
//! `Commit` means the batch is durable and visible to the next read on that
//! connection. Seal, then pass the cut token, for a repeatable cut.
//! See D-050-18.
//!
//! A connection reads the scopes it has a grant for and no others
//! (D-050-78). A claim in another scope is left out of an answer as if it
//! were not there, so an answer does not say that it is.

use std::time::Duration;

use infinite_db_vkey::VectorKey;
use infinite_db_vkey::scalar::{BoxQuery, LaneSpan};

use crate::InfiniteDb;
use crate::block::approx_claim_bytes;
use crate::branch::BranchId;
use crate::claim::Claim;
use crate::feed::FeedFilter;
use crate::ids::{NodeId, RevisionId, SpaceId};
use crate::kind::{Kind, Polarity, SystemKind};
use crate::merge::MergeStrategy;
use crate::presence::Presence;
use crate::provenance::FrameId;
use crate::sealed_cut::{ReadView, SealedCut};
use crate::session::VersionVector;

use super::queued::Queued;
use super::session::Session;

/// The most a feed answer holds, well inside a frame.
const FEED_BYTES: usize = 48 << 20;
/// Counted for each queued claim beside its bytes: its id and its place.
const QUEUED_CLAIM: usize = 128;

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
    /// Claims past `cursor`, `limit` at most (0 for no limit) and no more
    /// than fit an answer. Raise the cursor by what came and ask again
    /// until nothing does.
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
            let named = kind.clone();
            queue(db, session, id, scope, &named, 0, |writer| {
                db.tombstone(writer, id, scope, kind)
            })
        }
        Request::Commit => {
            let writer = session.writer().take();
            let Some(writer) = writer else {
                return Response::Error(ApiError::Rejected(
                    "no pending session intent to commit".into(),
                ));
            };
            match db.commit(&writer) {
                Ok(outcome) => {
                    *session.queued() = Queued::default();
                    Response::Committed {
                        last: outcome.checkpoint.last_revision,
                    }
                }
                Err(err) => {
                    *session.writer() = Some(writer);
                    Response::Error(ApiError::Rejected(err.to_string()))
                }
            }
        }
        Request::Fetch { id } => {
            let mut claims = db.fetch(id, ReadView::Live);
            claims.retain(|claim| session.can_read(claim.scope()));
            Response::Claims(claims)
        }
        Request::Incident {
            node,
            polarity,
            kind,
        } => match db.incident(node, polarity, kind.as_ref(), ReadView::Live) {
            Ok(rows) => readable_ids(db, session, rows.into_iter().map(|(id, _)| id).collect()),
            Err(err) => Response::Error(ApiError::Rejected(err.to_string())),
        },
        Request::ChartCell { container, cell } => {
            match db.chart_cell(container, &cell, ReadView::Live) {
                Ok(ids) => readable_ids(db, session, ids),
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
                Ok(ids) => readable_ids(db, session, ids),
                Err(crate::engine_error::EngineError::BehindRetention { .. }) => {
                    Response::Error(ApiError::BehindRetention)
                }
                Err(err) => Response::Error(ApiError::Rejected(err.to_string())),
            }
        }
        Request::Presence { id, token } => match require_cut(session, token) {
            Ok(cut) => match db.presence(id, &cut) {
                Ok(_) if hidden(db, session, id, &cut) => Response::Presence(Presence::Silent),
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
            Ok(_) if !session.can_read(scope) => Response::Error(ApiError::Unauthorized),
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
        Request::Subscribe { cursor, limit } => {
            match db.subscribe_where(&cursor, FeedFilter::scopes(session.readable_scopes())) {
                Ok(mut stream) => {
                    let count = if limit == 0 {
                        usize::MAX
                    } else {
                        limit as usize
                    };
                    Response::Feed(feed_part(&mut stream, count))
                }
                Err(crate::feed::FeedError::BehindRetention { .. }) => {
                    Response::Error(ApiError::BehindRetention)
                }
                Err(crate::feed::FeedError::NotCaughtUp) => Response::Error(ApiError::Rejected(
                    "feed index did not catch up before the deadline".into(),
                )),
            }
        }
        Request::Fork { name, scopes } => {
            if !session.can_manage_branches()
                || !scopes.iter().all(|scope| session.can_read(*scope))
            {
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
            // A merge writes what the branch wrote.
            let view = match db.branch_view(branch) {
                Ok(view) => view,
                Err(err) => return Response::Error(ApiError::Rejected(err.to_string())),
            };
            let mut ids = Queued::default();
            let allowed = view.changed().all(|id| {
                view.revisions(id).iter().all(|claim| {
                    may_write(db, session, claim.scope(), claim.kind())
                        && take_id(db, session, &mut ids, id, claim.scope())
                })
            });
            if !allowed {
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

/// The next claims of a feed: up to `count`, and no more than fit an answer.
fn feed_part(stream: &mut crate::feed::FeedStream, count: usize) -> Vec<Claim> {
    let mut part = Vec::new();
    let mut bytes = 0;
    while part.len() < count {
        let Some(claim) = stream.next_chunk(1).pop() else {
            break;
        };
        bytes += approx_claim_bytes(&claim) as usize;
        if bytes > FEED_BYTES && !part.is_empty() {
            break;
        }
        part.push(claim);
    }
    part
}

/// Whether `session` may write claims of `kind` in `scope`. An index recipe
/// is about the whole database, so it takes an admin.
fn may_write(db: &InfiniteDb, session: &Session, scope: SpaceId, kind: &Kind) -> bool {
    let names = db.inner().system_kind_names();
    if names.is(kind.as_str(), SystemKind::IndexRecipe) {
        session.is_admin(scope)
    } else {
        session.can_write(scope)
    }
}

/// Take `id` for a claim in `scope`. The claim that is there now, if any,
/// and those others have queued must be in scopes `session` can write.
/// Without this a claim in one's own scope could replace anyone's by using
/// its id.
fn take_id(
    db: &InfiniteDb,
    session: &Session,
    ids: &mut Queued,
    id: NodeId,
    scope: SpaceId,
) -> bool {
    let stored = || db.inner().latest_scope(id);
    ids.take(&db.inner().queued_ids, id, scope, stored, |scope| {
        session.can_write(scope)
    })
}

/// Queue one claim of `size` bytes until the next commit.
fn queue(
    db: &InfiniteDb,
    session: &Session,
    id: NodeId,
    scope: SpaceId,
    kind: &Kind,
    size: usize,
    write: impl FnOnce(&crate::session::WriteSession) -> Result<RevisionId, crate::EngineError>,
) -> Response {
    if !may_write(db, session, scope, kind) {
        return Response::Error(ApiError::Unauthorized);
    }
    let mut queued = session.queued();
    let bytes = queued.bytes.saturating_add(size + QUEUED_CLAIM);
    let most = session.max_uncommitted_bytes();
    if bytes > most {
        return Response::Error(ApiError::Rejected(format!(
            "over {most} bytes would wait for a commit; commit what is queued first"
        )));
    }
    if !take_id(db, session, &mut queued, id, scope) {
        return Response::Error(ApiError::Unauthorized);
    }
    let mut writer = session.writer();
    let written = match ensure_writer(db, &mut writer) {
        Ok(writer) => {
            write(writer).map_err(|err| Response::Error(ApiError::Rejected(err.to_string())))
        }
        Err(response) => Err(response),
    };
    match written {
        Ok(revision) => {
            queued.bytes = bytes;
            Response::Ack { revision }
        }
        Err(response) => {
            queued.undo();
            response
        }
    }
}

fn readable_ids(db: &InfiniteDb, session: &Session, mut ids: Vec<NodeId>) -> Response {
    ids.retain(|id| {
        db.inner()
            .latest_scope(*id)
            .is_some_and(|scope| session.can_read(scope))
    });
    Response::Ids(ids)
}

/// Whether what `cut` holds for `id` is in a scope `session` cannot read.
fn hidden(db: &InfiniteDb, session: &Session, id: NodeId, cut: &SealedCut) -> bool {
    db.fetch(id, ReadView::Sealed(cut))
        .last()
        .is_some_and(|claim| !session.can_read(claim.scope()))
}

fn assert_claim(db: &InfiniteDb, session: &Session, claim: Claim) -> Response {
    let (id, scope, kind) = (claim.id(), claim.scope(), claim.kind().clone());
    let size = approx_claim_bytes(&claim) as usize;
    queue(db, session, id, scope, &kind, size, |writer| {
        db.assert_claim(writer, claim)
    })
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

fn require_cut(session: &Session, token: Option<u128>) -> Result<SealedCut, Response> {
    let Some(token) = token else {
        return Err(Response::Error(ApiError::CutRequired));
    };
    session
        .cut(token)
        .ok_or(Response::Error(ApiError::InvalidCut))
}
