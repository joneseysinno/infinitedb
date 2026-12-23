//! Named branches. A branch head is a snapshot id from the residence layer.

use std::collections::BTreeMap;

use crate::ids::RevisionId;

/// Stable branch identifier. `MAIN` is created when a database opens.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BranchId(pub u64);

impl BranchId {
    pub const MAIN: BranchId = BranchId(1);
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Branch {
    pub id: BranchId,
    pub name: String,
    /// Snapshot this branch currently points at. `0` means no cut yet.
    pub head: u64,
    pub parent: Option<BranchId>,
    pub forked_at: RevisionId,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BranchRegistry {
    branches: BTreeMap<BranchId, Branch>,
    names: BTreeMap<String, BranchId>,
    /// Ids below this were given out, some to branches since dropped.
    next: u64,
}

impl Default for BranchRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl BranchRegistry {
    pub fn new() -> Self {
        Self {
            branches: BTreeMap::new(),
            names: BTreeMap::new(),
            next: 2,
        }
    }

    pub fn insert(&mut self, branch: Branch) -> Result<(), BranchError> {
        if self.names.contains_key(&branch.name) {
            return Err(BranchError::DuplicateName(branch.name));
        }
        self.raise_next_id(branch.id.0.saturating_add(1));
        self.names.insert(branch.name.clone(), branch.id);
        self.branches.insert(branch.id, branch);
        Ok(())
    }

    pub fn get(&self, id: BranchId) -> Option<&Branch> {
        self.branches.get(&id)
    }

    pub fn get_by_name(&self, name: &str) -> Option<&Branch> {
        self.names.get(name).and_then(|id| self.branches.get(id))
    }

    pub fn advance(&mut self, id: BranchId, new_head: u64) -> Result<(), BranchError> {
        self.branches
            .get_mut(&id)
            .map(|branch| branch.head = new_head)
            .ok_or(BranchError::NotFound(id))
    }

    pub fn iter(&self) -> impl Iterator<Item = &Branch> {
        self.branches.values()
    }

    /// Drop a branch. `MAIN` cannot be dropped.
    pub fn remove(&mut self, id: BranchId) -> Result<Branch, BranchError> {
        if id == BranchId::MAIN {
            return Err(BranchError::NotFound(id));
        }
        let branch = self.branches.remove(&id).ok_or(BranchError::NotFound(id))?;
        self.names.remove(&branch.name);
        Ok(branch)
    }

    /// The id the next branch gets. A dropped branch's id does not return.
    pub fn next_id(&self) -> BranchId {
        BranchId(self.next)
    }

    pub(crate) fn raise_next_id(&mut self, next: u64) {
        self.next = self.next.max(next);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum BranchError {
    DuplicateName(String),
    NotFound(BranchId),
}

impl std::fmt::Display for BranchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            BranchError::DuplicateName(name) => write!(f, "branch name already taken: {name}"),
            BranchError::NotFound(id) => write!(f, "branch {} not found", id.0),
        }
    }
}

impl std::error::Error for BranchError {}
