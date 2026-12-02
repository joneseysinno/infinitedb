//! Typed labels. Transplanted from 0.4.1 `adapter.rs` without positional
//! coordinates: an adapter endpoint names a `NodeId`.

use crate::claim::Endpoint;
use crate::ids::{NodeId, SpaceId};
use crate::kind::{Kind, Polarity, Role};

/// Upstream domain types that map to kind labels.
pub trait KindLabel {
    fn label(&self) -> &str;
}

/// Upstream domain types that map to endpoint role labels.
pub trait RoleLabel {
    fn role_label(&self) -> &str;
}

/// Binding a typed domain model to one scope.
pub trait SpaceBinding {
    const SPACE_ID: SpaceId;
    const SPACE_NAME: &'static str = "";
}

impl KindLabel for String {
    fn label(&self) -> &str {
        self.as_str()
    }
}

impl KindLabel for str {
    fn label(&self) -> &str {
        self
    }
}

impl<T: KindLabel + ?Sized> KindLabel for &T {
    fn label(&self) -> &str {
        (*self).label()
    }
}

impl RoleLabel for String {
    fn role_label(&self) -> &str {
        self.as_str()
    }
}

impl RoleLabel for str {
    fn role_label(&self) -> &str {
        self
    }
}

impl<T: RoleLabel + ?Sized> RoleLabel for &T {
    fn role_label(&self) -> &str {
        (*self).role_label()
    }
}

impl<T: KindLabel> From<T> for Kind {
    fn from(value: T) -> Self {
        Kind::new(value.label())
    }
}

impl<T: RoleLabel> From<T> for Role {
    fn from(value: T) -> Self {
        Role::new(value.role_label())
    }
}

/// Adapter endpoint. Maps a `RoleLabel` onto a core [`Endpoint`].
#[derive(Debug, Clone)]
pub struct AdapterEndpoint {
    pub role: String,
    pub node: NodeId,
    pub polarity: Polarity,
}

impl AdapterEndpoint {
    pub fn new<R: RoleLabel>(role: R, node: NodeId) -> Self {
        Self {
            role: role.role_label().to_string(),
            node,
            polarity: Polarity::Neutral,
        }
    }

    pub fn with_polarity(mut self, polarity: Polarity) -> Self {
        self.polarity = polarity;
        self
    }
}

impl From<AdapterEndpoint> for Endpoint {
    fn from(value: AdapterEndpoint) -> Self {
        Endpoint::new(Role::new(value.role), value.node).with_polarity(value.polarity)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    enum EdgeKind {
        Supports,
    }

    impl KindLabel for EdgeKind {
        fn label(&self) -> &str {
            match self {
                EdgeKind::Supports => "beam.supports",
            }
        }
    }

    #[test]
    fn kind_label_converts_to_core_kind() {
        let kind: Kind = EdgeKind::Supports.into();
        assert_eq!(kind.as_str(), "beam.supports");
    }

    #[test]
    fn adapter_endpoint_becomes_an_endpoint() {
        let endpoint = Endpoint::from(
            AdapterEndpoint::new("tail", NodeId::from_raw(3)).with_polarity(Polarity::Tail),
        );
        assert_eq!(endpoint.role().as_str(), "tail");
        assert_eq!(endpoint.node(), NodeId::from_raw(3));
        assert_eq!(endpoint.polarity(), Polarity::Tail);
    }
}
