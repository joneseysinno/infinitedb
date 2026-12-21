//! Kind and role vocabulary. Transplanted from 0.4.1 `kind_catalog.rs`.
//! Directionality comes from this crate's `kind` module.

use std::collections::HashMap;

use crate::kind::Directionality;

/// Action to take when an unknown label is encountered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnknownKindPolicy {
    AllowUnknown,
    WarnUnknown,
    RejectUnknown,
}

/// Directionality policy registered for an edge kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DirectionalityPolicy {
    ObligateDirected,
    ObligateUndirected,
    #[default]
    Free,
}

/// Metadata for a registered kind or role label.
#[derive(Debug, Clone)]
pub struct KindDefinition {
    pub label: String,
    pub description: Option<String>,
    pub owner: Option<String>,
    pub version: Option<String>,
    pub directionality: DirectionalityPolicy,
}

impl KindDefinition {
    pub fn new(label: impl Into<String>) -> Self {
        Self {
            label: label.into(),
            description: None,
            owner: None,
            version: None,
            directionality: DirectionalityPolicy::Free,
        }
    }

    pub fn with_directionality(mut self, directionality: DirectionalityPolicy) -> Self {
        self.directionality = directionality;
        self
    }
}

/// Runtime registry for edge, signal, and role vocabularies.
#[derive(Debug, Clone)]
pub struct KindCatalog {
    policy: UnknownKindPolicy,
    edge_kinds: HashMap<String, KindDefinition>,
    signal_kinds: HashMap<String, KindDefinition>,
    endpoint_roles: HashMap<String, KindDefinition>,
}

impl KindCatalog {
    pub fn new(policy: UnknownKindPolicy) -> Self {
        Self {
            policy,
            edge_kinds: HashMap::new(),
            signal_kinds: HashMap::new(),
            endpoint_roles: HashMap::new(),
        }
    }

    pub fn register_edge_kind(&mut self, def: KindDefinition) {
        self.edge_kinds.insert(def.label.clone(), def);
    }

    pub fn register_signal_kind(&mut self, def: KindDefinition) {
        self.signal_kinds.insert(def.label.clone(), def);
    }

    pub fn register_endpoint_role(&mut self, def: KindDefinition) {
        self.endpoint_roles.insert(def.label.clone(), def);
    }

    pub fn validate_edge_kind(&self, label: &str) -> Result<(), CatalogError> {
        self.validate_known(label, &self.edge_kinds, LabelType::EdgeKind)
    }

    pub fn validate_signal_kind(&self, label: &str) -> Result<(), CatalogError> {
        self.validate_known(label, &self.signal_kinds, LabelType::SignalKind)
    }

    pub fn validate_endpoint_role(&self, label: &str) -> Result<(), CatalogError> {
        self.validate_known(label, &self.endpoint_roles, LabelType::EndpointRole)
    }

    /// Unknown kinds: under `AllowUnknown` / `WarnUnknown`, directionality
    /// validation is skipped. Under `RejectUnknown`, the unknown-label error
    /// fires first.
    pub fn validate_edge_directionality(
        &self,
        kind_label: &str,
        edge_directionality: Directionality,
    ) -> Result<(), CatalogError> {
        let Some(def) = self.edge_kinds.get(kind_label) else {
            return self.validate_edge_kind(kind_label);
        };
        match def.directionality {
            DirectionalityPolicy::Free => Ok(()),
            DirectionalityPolicy::ObligateDirected => {
                if edge_directionality != Directionality::Directed {
                    Err(CatalogError::DirectionalityMismatch {
                        label: kind_label.to_string(),
                        required: DirectionalityPolicy::ObligateDirected,
                        actual: edge_directionality,
                    })
                } else {
                    Ok(())
                }
            }
            DirectionalityPolicy::ObligateUndirected => {
                if edge_directionality != Directionality::Undirected {
                    Err(CatalogError::DirectionalityMismatch {
                        label: kind_label.to_string(),
                        required: DirectionalityPolicy::ObligateUndirected,
                        actual: edge_directionality,
                    })
                } else {
                    Ok(())
                }
            }
        }
    }

    fn validate_known(
        &self,
        label: &str,
        table: &HashMap<String, KindDefinition>,
        ty: LabelType,
    ) -> Result<(), CatalogError> {
        if table.contains_key(label) {
            return Ok(());
        }
        match self.policy {
            UnknownKindPolicy::AllowUnknown => Ok(()),
            UnknownKindPolicy::WarnUnknown => {
                eprintln!("KindCatalog warning: unknown {} '{label}'", ty.as_str());
                Ok(())
            }
            UnknownKindPolicy::RejectUnknown => Err(CatalogError::UnknownLabel {
                label_type: ty,
                label: label.to_string(),
            }),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LabelType {
    EdgeKind,
    SignalKind,
    EndpointRole,
}

impl LabelType {
    fn as_str(self) -> &'static str {
        match self {
            LabelType::EdgeKind => "edge kind",
            LabelType::SignalKind => "signal kind",
            LabelType::EndpointRole => "endpoint role",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum CatalogError {
    UnknownLabel {
        label_type: LabelType,
        label: String,
    },
    DirectionalityMismatch {
        label: String,
        required: DirectionalityPolicy,
        actual: Directionality,
    },
}

impl std::fmt::Display for CatalogError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CatalogError::UnknownLabel { label_type, label } => {
                write!(f, "unknown {} '{label}'", label_type.as_str())
            }
            CatalogError::DirectionalityMismatch {
                label,
                required,
                actual,
            } => write!(
                f,
                "directionality mismatch for kind '{label}': required {required:?}, got {actual:?}"
            ),
        }
    }
}

impl std::error::Error for CatalogError {}

#[cfg(test)]
mod tests {
    use super::*;

    fn catalog_with_directed_kind() -> KindCatalog {
        let mut catalog = KindCatalog::new(UnknownKindPolicy::RejectUnknown);
        catalog.register_edge_kind(
            KindDefinition::new("beam.bears_on")
                .with_directionality(DirectionalityPolicy::ObligateDirected),
        );
        catalog
    }

    #[test]
    fn reject_policy_errors_for_unknown_kind() {
        let catalog = KindCatalog::new(UnknownKindPolicy::RejectUnknown);
        let err = catalog.validate_edge_kind("beam.bears_on").unwrap_err();
        assert!(err.to_string().contains("unknown edge kind"));
    }

    #[test]
    fn oblig_directed_rejects_undirected() {
        let catalog = catalog_with_directed_kind();
        let err = catalog
            .validate_edge_directionality("beam.bears_on", Directionality::Undirected)
            .unwrap_err();
        assert!(matches!(err, CatalogError::DirectionalityMismatch { .. }));
    }

    #[test]
    fn oblig_directed_accepts_directed() {
        let catalog = catalog_with_directed_kind();
        catalog
            .validate_edge_directionality("beam.bears_on", Directionality::Directed)
            .unwrap();
    }

    #[test]
    fn unknown_kind_skips_directionality_under_allow() {
        let catalog = KindCatalog::new(UnknownKindPolicy::AllowUnknown);
        catalog
            .validate_edge_directionality("unknown", Directionality::Directed)
            .unwrap();
    }

    #[test]
    fn unknown_kind_reject_fires_before_directionality() {
        let catalog = KindCatalog::new(UnknownKindPolicy::RejectUnknown);
        let err = catalog
            .validate_edge_directionality("unknown", Directionality::Directed)
            .unwrap_err();
        assert!(matches!(err, CatalogError::UnknownLabel { .. }));
    }
}
