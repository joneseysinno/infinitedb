//! Forward-compatible registry of operation error kinds.
//!
//! Transplanted from 0.4.1 `error_kind_catalog.rs`.

use crate::error_record::ErrorKind;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum UnknownErrorKindPolicy {
    #[default]
    AllowUnknown,
    RejectUnknown,
}

#[derive(Debug, Clone, Default)]
pub struct ErrorKindCatalog {
    policy: UnknownErrorKindPolicy,
}

impl ErrorKindCatalog {
    pub fn new(policy: UnknownErrorKindPolicy) -> Self {
        Self { policy }
    }

    pub fn validate_kind(&self, kind: &ErrorKind) -> Result<(), ErrorKindCatalogError> {
        match kind {
            ErrorKind::ImportValidation
            | ErrorKind::ImportBudgetExceeded
            | ErrorKind::MergeUnresolved
            | ErrorKind::InterruptedSessionIntent
            | ErrorKind::CheckpointCollision => Ok(()),
            ErrorKind::Custom(id) => {
                if *id > 10_000 {
                    match self.policy {
                        UnknownErrorKindPolicy::AllowUnknown => Ok(()),
                        UnknownErrorKindPolicy::RejectUnknown => {
                            Err(ErrorKindCatalogError::UnknownCustomKind(*id))
                        }
                    }
                } else {
                    Ok(())
                }
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ErrorKindCatalogError {
    UnknownCustomKind(u32),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_kinds_pass_and_high_custom_ids_follow_policy() {
        let allow = ErrorKindCatalog::new(UnknownErrorKindPolicy::AllowUnknown);
        let reject = ErrorKindCatalog::new(UnknownErrorKindPolicy::RejectUnknown);
        assert!(
            allow
                .validate_kind(&ErrorKind::InterruptedSessionIntent)
                .is_ok()
        );
        assert!(allow.validate_kind(&ErrorKind::Custom(10_001)).is_ok());
        assert_eq!(
            reject.validate_kind(&ErrorKind::Custom(10_001)),
            Err(ErrorKindCatalogError::UnknownCustomKind(10_001))
        );
        assert!(reject.validate_kind(&ErrorKind::Custom(10)).is_ok());
    }
}
