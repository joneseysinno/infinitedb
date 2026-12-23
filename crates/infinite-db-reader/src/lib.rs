//! Decisions D-R1, D-R2, D-R3, D-R4, D-R5, D-R6, D-R7, D-R8, D-R9, D-R10,
//! D-R11, D-R12, D-R13, D-R14, D-R15, D-R16, D-R17, and D-R18, and invariants INV-R-CORE-UNTOUCHED,
//! INV-R-PURE, INV-R-REBUILD, INV-R-MONO, INV-R-SEALED-REPEAT,
//! INV-R-PROFILE-EQUIV, INV-R-FORGET, INV-R-EXPAND-ROUNDTRIP,
//! INV-R-ZOOM-PROJECTION, INV-R-ENCLOSURE-STORAGE, INV-R-COMPOSE-ASSOC,
//! INV-R-FORKJOIN-EQUIV, INV-R-ORDER, and INV-R-TAG-NAMESPACE, are recorded in
//! `docs/READERS_SEMANTICS.md`.

#![doc = include_str!("../README.md")]
#![warn(missing_docs)]
#![deny(rustdoc::broken_intra_doc_links)]

pub mod absence;
pub mod algo;
pub mod cache;
pub mod cap;
pub mod claim_graph;
pub mod combinator;
pub mod family;
#[cfg(feature = "fixtures")]
pub mod fixture;
pub mod mono;
pub mod package;
pub mod pool;
pub mod profile;
pub mod registry;
pub mod rules;
pub mod select;
pub mod source;
pub mod standing;

#[cfg(feature = "bigraph")]
#[cfg_attr(docsrs, doc(cfg(feature = "bigraph")))]
pub mod compose;
#[cfg(feature = "incremental")]
#[cfg_attr(docsrs, doc(cfg(feature = "incremental")))]
pub mod incremental;
#[cfg(feature = "incremental")]
#[cfg_attr(docsrs, doc(cfg(feature = "incremental")))]
pub mod projection;

pub use cache::SealCache;
pub use claim_graph::{ClaimGraph, Edge, End};
#[cfg(feature = "fixtures")]
pub use mono::sealed_probe;
pub use mono::{Live, MonoClass, Sealed};
pub use package::{Package, PackageProfile, package};
pub use profile::Profile;
#[cfg(feature = "incremental")]
pub use projection::Projection;
pub use registry::{APP_TAG_END, ATTACH_BOUNDARY, ATTACH_DISTRIBUTIVE, TagRegistry};
pub use rules::{staleness_closure, staleness_closure_at, typed_endpoint};
pub use select::Selector;
pub use source::{Admitted, CutSource, EndScopeSource, FeedSource, FrameSource, admit};
pub use standing::{Condition, Members, Rule, StandingRules, Step, Turned, Verdict};

use infinite_db::engine_error::EngineError;
use infinite_db::feed::FeedError;

/// Failure of a read, a registry update, or a profile decode.
#[derive(Debug)]
#[non_exhaustive]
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
    /// A node the read starts from has no live claim at the cut.
    Missing(infinite_db::NodeId),
    /// Required open ends of a package were not bound (D-R18).
    Unbound(Vec<package::OpenEnd>),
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
            ReaderError::Missing(id) => write!(f, "node {id:?} has no live claim at the cut"),
            ReaderError::Unbound(ends) => {
                write!(
                    f,
                    "{} required ends of the package are not bound",
                    ends.len()
                )
            }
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
pub(crate) fn cut_key(cut: &infinite_db::SealedCut) -> String {
    format!("{cut:?}")
}

#[cfg(test)]
mod tests {
    #[test]
    fn cited_decisions_exist_in_the_semantics_doc() {
        let doc = std::fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/docs/READERS_SEMANTICS.md"
        ))
        .expect("READERS_SEMANTICS.md");
        let src = walk_sources();
        for id in 1..=18 {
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
