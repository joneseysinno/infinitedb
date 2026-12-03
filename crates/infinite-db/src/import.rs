//! Batch admission into one session intent.
//!
//! The 0.4.1 hyperedge importer stamped a run and committed it as one group.
//! Here the same session buffer holds every claim until the caller syncs and
//! commits. No second lock is taken.

use crate::claim::Claim;
use crate::engine_error::EngineError;
use crate::intent::IntentOperationKind;
use crate::session::WriteSession;
use crate::write::Database;

impl Database {
    pub fn import_claims(
        &self,
        session: &WriteSession,
        claims: Vec<Claim>,
    ) -> Result<(), EngineError> {
        for claim in claims {
            self.append_claim(session, claim, IntentOperationKind::General)?;
        }
        Ok(())
    }
}
