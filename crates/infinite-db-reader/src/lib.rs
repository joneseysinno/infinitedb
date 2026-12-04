//! Mix-and-match readers over an InfiniteDB claim ledger.
//!
//! A profile says which claims are edges, which kind is containment, and which
//! tags mark ports and regions. The same claims can be read as a graph, a
//! hypergraph, a bigraph, or a higraph. Algorithms are generic over the
//! capabilities a view implements.
//!
//! Decisions D-R1, D-R2, D-R3, D-R4, D-R5, D-R6, D-R7, D-R8, D-R9, D-R10,
//! D-R11, D-R12, D-R13, D-R14, and D-R15, and invariants INV-R-CORE-UNTOUCHED,
//! INV-R-PURE, INV-R-REBUILD, INV-R-MONO, INV-R-SEALED-REPEAT,
//! INV-R-PROFILE-EQUIV, INV-R-FORGET, INV-R-EXPAND-ROUNDTRIP,
//! INV-R-ZOOM-PROJECTION, INV-R-ENCLOSURE-STORAGE, INV-R-COMPOSE-ASSOC,
//! INV-R-FORKJOIN-EQUIV, INV-R-ORDER, and INV-R-TAG-NAMESPACE, are recorded in
//! `docs/READERS_SEMANTICS.md`.
//!
//! ```
//! use infinite_db::ids::{NodeId, RevisionId, SpaceId};
//! use infinite_db::kind::{Kind, Directionality};
//! use infinite_db::claim::{Claim, Endpoint};
//! use infinite_db::kind::Role;
//! use infinite_db_reader::family::graph::simple_graph;
//! use infinite_db_reader::profile::Profile;
//! use infinite_db_reader::source::admit;
//! use infinite_db::sealed_cut::SealedCut;
//!
//! let claims = vec![Claim::new(
//!     NodeId::from_raw(10),
//!     RevisionId::legacy(1),
//!     SpaceId(1),
//!     Kind::new("link"),
//! )
//! .with_endpoints(vec![
//!     Endpoint::new(Role::new("n"), NodeId::from_raw(1)),
//!     Endpoint::new(Role::new("n"), NodeId::from_raw(2)),
//! ])];
//! let cut = SealedCut::at_ceiling(RevisionId::legacy(1));
//! let view = simple_graph(&admit(&claims, &cut), &Profile::graph());
//! assert_eq!(view.value().graph().edges().len(), 1);
//! let _ = Directionality::Undirected;
//! ```

#![warn(missing_docs)]

pub mod algo;
pub mod cache;
pub mod cap;
pub mod claim_graph;
pub mod combinator;
pub mod family;
pub mod fixture;
pub mod mono;
pub mod pool;
pub mod profile;
pub mod registry;
pub mod select;
pub mod source;

#[cfg(feature = "bigraph")]
pub mod compose;
#[cfg(feature = "incremental")]
pub mod incremental;

pub use cache::SealCache;
pub use claim_graph::{ClaimGraph, Edge, End};
pub use mono::{Live, MonoClass, Sealed, sealed_probe};
pub use profile::Profile;
pub use registry::{ATTACH_BOUNDARY, ATTACH_DISTRIBUTIVE, TagRegistry};
pub use select::Selector;
pub use source::{Admitted, CutSource, FeedSource, FrameSource, admit};

use infinite_db::engine_error::EngineError;
use infinite_db::feed::FeedError;

/// Failure of a read, a registry update, or a profile decode.
#[derive(Debug)]
pub enum ReaderError {
    /// The claim feed rejected the cursor.
    Feed(FeedError),
    /// A cursor or lattice file could not be read or written.
    Io(std::io::Error),
    /// The core refused the read or the write the application asked the test to perform.
    Engine(EngineError),
    /// Tag ids collided or a namespace range was refused.
    Registry(registry::RegistryError),
    /// The selector claims absence and no cut was supplied.
    NeedsSeal,
    /// A sealed view was asked to answer at a different cut.
    CutMismatch,
    /// A profile or registry payload was not this crate's encoding.
    BadEncoding(String),
}

impl std::fmt::Display for ReaderError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ReaderError::Feed(err) => write!(f, "{err}"),
            ReaderError::Io(err) => write!(f, "{err}"),
            ReaderError::Engine(err) => write!(f, "{err}"),
            ReaderError::Registry(err) => write!(f, "{err}"),
            ReaderError::NeedsSeal => write!(f, "this selector needs a sealed cut"),
            ReaderError::CutMismatch => write!(f, "sealed view was built at a different cut"),
            ReaderError::BadEncoding(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for ReaderError {}

impl From<FeedError> for ReaderError {
    fn from(value: FeedError) -> Self {
        Self::Feed(value)
    }
}

impl From<EngineError> for ReaderError {
    fn from(value: EngineError) -> Self {
        Self::Engine(value)
    }
}

/// Identity of a cut for caches. The core keeps the ceiling private, so the
/// debug form is the stable key available without a core change (G-R-CORE).
pub fn cut_key(cut: &infinite_db::SealedCut) -> String {
    format!("{cut:?}")
}

#[cfg(test)]
mod tests {
    #[test]
    fn cited_decisions_exist_in_the_semantics_doc() {
        let doc = std::fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../docs/READERS_SEMANTICS.md"
        ))
        .expect("READERS_SEMANTICS.md");
        let src = walk_sources();
        for id in 1..=15 {
            let token = format!("D-R{id}");
            assert!(src.contains(&token), "{token} is not cited");
            assert!(
                doc.contains(&token),
                "{token} missing from the semantics doc"
            );
        }
        for token in [
            "INV-R-CORE-UNTOUCHED",
            "INV-R-PURE",
            "INV-R-REBUILD",
            "INV-R-MONO",
            "INV-R-SEALED-REPEAT",
            "INV-R-PROFILE-EQUIV",
            "INV-R-FORGET",
            "INV-R-EXPAND-ROUNDTRIP",
            "INV-R-ZOOM-PROJECTION",
            "INV-R-ENCLOSURE-STORAGE",
            "INV-R-COMPOSE-ASSOC",
            "INV-R-FORKJOIN-EQUIV",
            "INV-R-ORDER",
            "INV-R-TAG-NAMESPACE",
        ] {
            assert!(src.contains(token), "{token} is not cited");
            assert!(
                doc.contains(token),
                "{token} missing from the semantics doc"
            );
        }
    }

    #[test]
    fn vocabulary_keeps_contains_and_encloses_apart() {
        let place =
            std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/src/family/place.rs"))
                .unwrap();
        let higraph = std::fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/src/family/higraph.rs"
        ))
        .unwrap();
        assert!(
            !place.contains("fn encloses"),
            "place forest must not offer enclosure"
        );
        assert!(
            !higraph.contains("fn contains"),
            "enclosure must not be named contains"
        );
        assert!(place.contains("fn parent_of"));
        assert!(higraph.contains("fn encloses"));
    }

    fn walk_sources() -> String {
        let mut out = String::new();
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        visit(&root, &mut out);
        out
    }

    fn visit(path: &std::path::Path, out: &mut String) {
        for entry in std::fs::read_dir(path).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if path.is_dir() {
                visit(&path, out);
            } else if path.extension().is_some_and(|ext| ext == "rs") {
                out.push_str(&std::fs::read_to_string(path).unwrap());
            }
        }
    }
}
