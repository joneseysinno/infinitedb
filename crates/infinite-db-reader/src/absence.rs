//! Absence lenses (infinite-db D-050-41 and D-050-42).
//!
//! Storage records what was said. These lenses compute two states that are
//! not stored: a template slot nobody has filled yet (empty by expectation),
//! a subject that sources disagree about (contested), and the void share of
//! a declared logical space (infinite-db D-050-44).

use std::collections::BTreeMap;

use infinite_db::claim::Claim;
use infinite_db::frame_engine::judgments_by_subject_named;
use infinite_db::judgment::{JudgmentRecord, JudgmentVerdict, SubjectPin};
use infinite_db::{NodeId, Presence, RevisionId, SilentOr};

/// The slots a template expects, pinned to one revision of the template.
///
/// Pinning decides whether a slot added to the template later shows up as a
/// new empty slot on older worksheets: build the template from the revision
/// the worksheet was created from to keep it stable, or from the latest to
/// follow the template.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Template {
    /// The template's id.
    pub id: NodeId,
    /// The template revision these slots come from.
    pub revision: RevisionId,
    /// One id per expected variable on the worksheet.
    pub slots: Vec<NodeId>,
}

/// What one expected slot holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Slot {
    /// Expected and not filled: nothing said yet, or declared with its value
    /// pending.
    Empty,
    /// Filled with a value.
    Filled(Claim),
    /// Answered with nothing, on purpose.
    Blank(Claim),
    /// Filled once and then buried. Cleared is not empty again.
    Buried {
        /// The tombstone's revision.
        last: RevisionId,
    },
    /// Answered that there is none.
    Denied(Claim),
    /// A presence state this lens does not know yet.
    Other(Presence),
}

impl Slot {
    /// True for a slot still waiting on a value.
    pub fn is_empty(&self) -> bool {
        matches!(self, Slot::Empty)
    }
}

/// Each slot of `template` with what it holds, in slot order.
///
/// `presence` answers for one id: pass `|id| db.presence_in(id, view)`, or a
/// [`crate::FeedSource::presence`] closure.
pub fn expect(template: &Template, presence: impl Fn(NodeId) -> Presence) -> Vec<(NodeId, Slot)> {
    template
        .slots
        .iter()
        .map(|id| (*id, slot(presence(*id))))
        .collect()
}

/// The slots of `template` still waiting on a value.
pub fn empty_slots(template: &Template, presence: impl Fn(NodeId) -> Presence) -> Vec<NodeId> {
    expect(template, presence)
        .into_iter()
        .filter(|(_, slot)| slot.is_empty())
        .map(|(id, _)| id)
        .collect()
}

fn slot(presence: Presence) -> Slot {
    match presence {
        Presence::Silent | Presence::Empty(_) => Slot::Empty,
        Presence::Present(claim) if claim.is_blank() => Slot::Blank(*claim),
        Presence::Present(claim) => Slot::Filled(*claim),
        Presence::Buried { last } => Slot::Buried { last },
        Presence::Denied(claim) => Slot::Denied(*claim),
        other => Slot::Other(other),
    }
}

/// Logical void in a declared, bounded space: the share of its slots that
/// nothing has claimed (silent). A buried slot is not void: it keeps its
/// history. An empty space has no ratio, so the answer is silent.
pub fn void_ratio(space: &[NodeId], presence: impl Fn(NodeId) -> Presence) -> SilentOr<f64> {
    if space.is_empty() {
        return SilentOr::Silent;
    }
    let void = space.iter().filter(|id| presence(**id).is_silent()).count();
    SilentOr::Known(void as f64 / space.len() as f64)
}

/// Subjects that at least one judgment in `claims` marks as a conflict,
/// with those judgments. A subject is a pinned `(node, revision)`.
pub fn contested(claims: &[Claim]) -> BTreeMap<SubjectPin, Vec<JudgmentRecord>> {
    contested_named(claims, infinite_db::kind::SystemKindNames::default())
}

/// [`contested`] for a database whose system kinds are spelled `names`
/// (`Database::system_kind_names`).
pub fn contested_named(
    claims: &[Claim],
    names: infinite_db::kind::SystemKindNames,
) -> BTreeMap<SubjectPin, Vec<JudgmentRecord>> {
    judgments_by_subject_named(claims, names)
        .into_iter()
        .filter_map(|(subject, records)| {
            let conflicts: Vec<JudgmentRecord> = records
                .into_iter()
                .filter(|record| record.verdict == JudgmentVerdict::Conflict)
                .collect();
            (!conflicts.is_empty()).then_some((subject, conflicts))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use infinite_db::SpaceId;
    use infinite_db::claim::{Endpoint, PayloadState};
    use infinite_db::judgment::{ArbiterId, JudgmentId};
    use infinite_db::judgment_codec::encode_record;
    use infinite_db::kind::{KIND_JUDGMENT, Kind, Role};

    fn claim(id: u128) -> Claim {
        Claim::new(
            NodeId::from_raw(id),
            RevisionId::legacy(1),
            SpaceId(1),
            Kind::new("variable"),
        )
    }

    #[test]
    fn a_template_slot_is_empty_until_filled_and_buried_after_clearing() {
        let template = Template {
            id: NodeId::from_raw(100),
            revision: RevisionId::legacy(1),
            slots: (1..=6).map(NodeId::from_raw).collect(),
        };
        let presence = |id: NodeId| match id.raw() {
            1 => Presence::Silent,
            2 => Presence::Empty(Box::new(claim(2).with_payload_state(PayloadState::Pending))),
            3 => Presence::Present(Box::new(claim(3).with_payload(vec![9]))),
            4 => Presence::Present(Box::new(claim(4).with_payload_state(PayloadState::Blank))),
            5 => Presence::Buried {
                last: RevisionId::legacy(2),
            },
            _ => Presence::Denied(Box::new(claim(6).with_denied(true))),
        };
        let slots = expect(&template, presence);
        assert!(slots[0].1.is_empty());
        assert!(slots[1].1.is_empty());
        assert!(matches!(slots[2].1, Slot::Filled(_)));
        assert!(matches!(slots[3].1, Slot::Blank(_)));
        assert!(matches!(slots[4].1, Slot::Buried { .. }));
        assert!(matches!(slots[5].1, Slot::Denied(_)));
        assert_eq!(
            empty_slots(&template, presence),
            vec![NodeId::from_raw(1), NodeId::from_raw(2)]
        );
    }

    #[test]
    fn void_ratio_counts_only_silent_slots() {
        let space: Vec<NodeId> = (1..=4).map(NodeId::from_raw).collect();
        let presence = |id: NodeId| match id.raw() {
            1 | 2 => Presence::Silent,
            3 => Presence::Buried {
                last: RevisionId::legacy(2),
            },
            _ => Presence::Present(Box::new(claim(4))),
        };
        assert_eq!(void_ratio(&space, presence), SilentOr::Known(0.5));
        assert!(void_ratio(&[], presence).is_silent());
    }

    fn judgment(id: u128, subject: u128, verdict: JudgmentVerdict) -> Claim {
        let record = JudgmentRecord {
            id: JudgmentId(id as u64),
            arbiter: ArbiterId(20),
            subject: SubjectPin {
                node: NodeId::from_raw(subject),
                revision: RevisionId::legacy(1),
            },
            verdict,
            rationale: None,
            authoring_frame: None,
        };
        Claim::new(
            NodeId::from_raw(id),
            RevisionId::legacy(2),
            SpaceId(1),
            Kind::new(KIND_JUDGMENT),
        )
        .with_endpoints(vec![Endpoint::new(
            Role::new("subject"),
            NodeId::from_raw(subject),
        )])
        .with_payload(encode_record(&record))
    }

    #[test]
    fn only_conflict_judgments_make_a_subject_contested() {
        let claims = vec![
            judgment(50, 1, JudgmentVerdict::Conflict),
            judgment(51, 2, JudgmentVerdict::Pass),
            judgment(52, 1, JudgmentVerdict::Annotate),
        ];
        let contested = contested(&claims);
        assert_eq!(contested.len(), 1);
        let (subject, records) = contested.iter().next().unwrap();
        assert_eq!(subject.node, NodeId::from_raw(1));
        assert_eq!(records.len(), 1);
    }
}
