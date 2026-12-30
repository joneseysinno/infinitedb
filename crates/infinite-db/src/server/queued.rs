//! The ids that connections have queued claims for and not committed yet
//! (D-050-99). Whether one may write an id is asked when it queues the
//! claim, and until a commit the ledger does not know the id. Without this,
//! two companies that queued the same new id would both commit it, and the
//! second would have replaced the first's claim.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use crate::ids::{NodeId, SpaceId};
use crate::lock_audit::unwrap_lock;

#[derive(Default)]
pub(crate) struct QueuedIds(Mutex<HashMap<NodeId, Vec<SpaceId>>>);

impl QueuedIds {
    /// Queue `id` for a claim in `scope`, if every scope that has a claim to
    /// it passes `may_write`: those queued, and the one it is stored in.
    fn take(
        &self,
        id: NodeId,
        scope: SpaceId,
        stored: impl FnOnce() -> Option<SpaceId>,
        may_write: impl Fn(SpaceId) -> bool,
    ) -> bool {
        let mut ids = unwrap_lock(&self.0);
        let queued = ids.get(&id).into_iter().flatten().copied();
        // Asked under the lock: an id is let go only after its commit is
        // visible, so it is always found in one of the two.
        if !queued.chain(stored()).all(may_write) {
            return false;
        }
        ids.entry(id).or_default().push(scope);
        true
    }

    fn give_back(&self, id: NodeId, scope: SpaceId) {
        let mut ids = unwrap_lock(&self.0);
        let Some(scopes) = ids.get_mut(&id) else {
            return;
        };
        if let Some(at) = scopes.iter().position(|queued| *queued == scope) {
            scopes.swap_remove(at);
        }
        if scopes.is_empty() {
            ids.remove(&id);
        }
    }
}

/// What one connection has queued. Dropping it lets the ids go.
#[derive(Default)]
pub(crate) struct Queued {
    all: Option<Arc<QueuedIds>>,
    ids: Vec<(NodeId, SpaceId)>,
    /// Bytes of the queued claims, about.
    pub bytes: usize,
}

impl Queued {
    pub fn take(
        &mut self,
        all: &Arc<QueuedIds>,
        id: NodeId,
        scope: SpaceId,
        stored: impl FnOnce() -> Option<SpaceId>,
        may_write: impl Fn(SpaceId) -> bool,
    ) -> bool {
        let taken = all.take(id, scope, stored, may_write);
        if taken {
            self.all = Some(Arc::clone(all));
            self.ids.push((id, scope));
        }
        taken
    }

    /// Let the id taken last go: its claim was refused.
    pub fn undo(&mut self) {
        if let (Some(all), Some((id, scope))) = (&self.all, self.ids.pop()) {
            all.give_back(id, scope);
        }
    }
}

impl Drop for Queued {
    fn drop(&mut self) {
        while !self.ids.is_empty() {
            self.undo();
        }
    }
}
