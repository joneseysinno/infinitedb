//! IFC → infinite-db claims, and the "cuts" (subsets) the benchmark times.
//!
//! The mapping, in the database's own terms:
//!
//! - Every STEP instance is one **claim**. The claim id is the instance's
//!   identity: the decoded 128-bit IFC GlobalId for rooted objects (walls,
//!   spaces, relationships, property sets), and a stable hash of
//!   (file content, `#n`) for everything else (points, faces, placements).
//! - The **kind** is the IFC type name as written (`IFCWALLSTANDARDCASE`).
//! - The **scope** splits the ledger in two: [`SCOPE_ROOTED`] for IfcRoot
//!   objects and [`SCOPE_RESOURCE`] for geometry and other resources.
//! - Each `#n` reference becomes a **Head endpoint** whose role is the
//!   attribute it came from (named for the common relationships, `aN`
//!   otherwise). The instance itself is the **Tail** endpoint `self`, so the
//!   claim is a directed hyperedge, and `incident(x, Head)` answers "who
//!   references x".
//! - **Tags**: [`TAG_STEP`] is the original `#n`, [`TAG_STOREY`] is the
//!   1-based building storey the element sits on (when there is one).
//! - The **payload** is the argument text byte for byte, so the file can be
//!   rebuilt from the ledger (see `ifcbench export`).

use std::collections::{HashMap, HashSet, VecDeque};

use infinite_db::claim::Endpoint;
use infinite_db::kind::{Directionality, Polarity, Role};
use infinite_db::tags::{TagId, TagSet};
use infinite_db::{Claim, Kind, NodeId, RevisionId, SpaceId};

use crate::step::{Entity, StepFile};

pub const SCOPE_ROOTED: SpaceId = SpaceId(1);
pub const SCOPE_RESOURCE: SpaceId = SpaceId(2);
pub const TAG_STEP: TagId = TagId(1);
pub const TAG_STOREY: TagId = TagId(2);

#[derive(Debug, Clone)]
pub struct Storey {
    pub ordinal: u32,
    pub step: u64,
    pub name: String,
    /// Elements placed on it through containment or aggregation.
    pub elements: usize,
}

/// How instances without a GlobalId get their claim id.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdMode {
    /// A stable hash of (file content, `#n`): ids scatter over the id space.
    Hashed,
    /// The high 64 bits from the file hash, the low 64 bits the `#n`:
    /// neighbours in the file are neighbours in every id-ordered index.
    Sequential,
}

impl IdMode {
    pub fn parse(text: &str) -> Result<Self, String> {
        match text {
            "hashed" => Ok(IdMode::Hashed),
            "sequential" => Ok(IdMode::Sequential),
            _ => Err(format!("unknown id mode {text:?} (hashed | sequential)")),
        }
    }
}

pub struct Model {
    pub file: StepFile,
    pub id_mode: IdMode,
    pub by_step: HashMap<u64, usize>,
    pub ids: Vec<NodeId>,
    pub storeys: Vec<Storey>,
    /// Per entity: the storey ordinal, 0 when none.
    pub storey_of: Vec<u32>,
    /// GlobalIds that appear on more than one instance. The later instances
    /// get a hashed id instead, so they are not read as revisions of one id.
    pub duplicate_guids: usize,
    namespace: [u8; 32],
}

impl Model {
    #[cfg(test)]
    pub fn new(file: StepFile, content_hash: [u8; 32]) -> Self {
        Self::with_ids(file, content_hash, IdMode::Hashed)
    }

    pub fn with_ids(file: StepFile, content_hash: [u8; 32], id_mode: IdMode) -> Self {
        let mut by_step = HashMap::with_capacity(file.entities.len());
        for (index, entity) in file.entities.iter().enumerate() {
            by_step.insert(entity.step, index);
        }
        let mut seen = HashSet::new();
        let mut duplicate_guids = 0;
        let ids = file
            .entities
            .iter()
            .map(|entity| match entity.guid {
                Some(guid) if seen.insert(guid) => NodeId::from_raw(guid),
                Some(_) => {
                    duplicate_guids += 1;
                    resource_id(id_mode, &content_hash, entity.step)
                }
                None => resource_id(id_mode, &content_hash, entity.step),
            })
            .collect();
        let mut model = Self {
            file,
            id_mode,
            by_step,
            ids,
            storeys: Vec::new(),
            storey_of: Vec::new(),
            duplicate_guids,
            namespace: content_hash,
        };
        model.place_on_storeys();
        model
    }

    pub fn entities(&self) -> &[Entity] {
        &self.file.entities
    }

    pub fn id_of_step(&self, step: u64) -> NodeId {
        match self.by_step.get(&step) {
            Some(&index) => self.ids[index],
            None => resource_id(self.id_mode, &self.namespace, step),
        }
    }

    fn place_on_storeys(&mut self) {
        let entities = &self.file.entities;
        let mut storey_ordinal: HashMap<u64, u32> = HashMap::new();
        for entity in entities {
            if entity.kind == "IFCBUILDINGSTOREY" {
                let ordinal = self.storeys.len() as u32 + 1;
                storey_ordinal.insert(entity.step, ordinal);
                self.storeys.push(Storey {
                    ordinal,
                    step: entity.step,
                    name: string_attr(&entity.args, 2).unwrap_or_default(),
                    elements: 0,
                });
            }
        }
        // child -> spatial parent, from containment and decomposition.
        let mut parent: HashMap<u64, u64> = HashMap::new();
        for entity in entities {
            match entity.kind.as_str() {
                "IFCRELCONTAINEDINSPATIALSTRUCTURE" => {
                    if let Some(relating) = entity.refs_in(5).next() {
                        for child in entity.refs_in(4) {
                            parent.insert(child, relating);
                        }
                    }
                }
                "IFCRELAGGREGATES" | "IFCRELNESTS" | "IFCRELDECOMPOSES" => {
                    if let Some(relating) = entity.refs_in(4).next() {
                        for child in entity.refs_in(5) {
                            parent.entry(child).or_insert(relating);
                        }
                    }
                }
                _ => {}
            }
        }
        let mut storey_of = vec![0u32; entities.len()];
        for (index, entity) in entities.iter().enumerate() {
            let mut at = entity.step;
            for _ in 0..32 {
                if let Some(&ordinal) = storey_ordinal.get(&at) {
                    storey_of[index] = ordinal;
                    break;
                }
                match parent.get(&at) {
                    Some(&up) => at = up,
                    None => break,
                }
            }
            if storey_of[index] != 0 && entity.kind != "IFCBUILDINGSTOREY" {
                self.storeys[storey_of[index] as usize - 1].elements += 1;
            }
        }
        self.storey_of = storey_of;
    }

    /// Indices (file order) of the entities in `cut`.
    pub fn select(&self, cut: &Cut) -> Result<Vec<usize>, String> {
        let entities = self.entities();
        let all = 0..entities.len();
        Ok(match cut {
            Cut::All => all.collect(),
            Cut::Percent(p) => {
                let n = (entities.len() as f64 * (*p / 100.0)).round() as usize;
                (0..n.min(entities.len())).collect()
            }
            Cut::Rooted => all.filter(|&i| entities[i].guid.is_some()).collect(),
            Cut::Resources => all.filter(|&i| entities[i].guid.is_none()).collect(),
            Cut::Properties => all.filter(|&i| is_property(&entities[i].kind)).collect(),
            Cut::Kind(kind) => {
                let kind = kind.to_ascii_uppercase();
                all.filter(|&i| entities[i].kind == kind).collect()
            }
            Cut::Storey(which) => {
                let storey = self.find_storey(which)?;
                self.storey_closure(storey.ordinal)
            }
        })
    }

    pub fn find_storey(&self, which: &str) -> Result<&Storey, String> {
        if self.storeys.is_empty() {
            return Err("the file has no IFCBUILDINGSTOREY".into());
        }
        if which == "largest" {
            return Ok(self.storeys.iter().max_by_key(|s| s.elements).unwrap());
        }
        if let Ok(n) = which.parse::<u32>() {
            return self
                .storeys
                .iter()
                .find(|s| s.ordinal == n)
                .ok_or_else(|| format!("no storey {n}"));
        }
        self.storeys
            .iter()
            .find(|s| s.name.eq_ignore_ascii_case(which))
            .ok_or_else(|| format!("no storey named {which:?}"))
    }

    /// Everything about one floor: the elements on it, the relationships
    /// that name them, and every instance those reach by reference
    /// (geometry, placements, property sets, owner history).
    fn storey_closure(&self, ordinal: u32) -> Vec<usize> {
        let entities = self.entities();
        let mut on_floor: HashSet<u64> = HashSet::new();
        for (index, entity) in entities.iter().enumerate() {
            if self.storey_of[index] == ordinal {
                on_floor.insert(entity.step);
            }
        }
        let mut keep = vec![false; entities.len()];
        let mut queue = VecDeque::new();
        for (index, entity) in entities.iter().enumerate() {
            let seed = on_floor.contains(&entity.step)
                || (entity.kind.starts_with("IFCREL")
                    && entity.refs.iter().any(|r| on_floor.contains(&r.target)));
            if seed {
                keep[index] = true;
                queue.push_back(index);
            }
        }
        while let Some(index) = queue.pop_front() {
            for r in &entities[index].refs {
                if let Some(&next) = self.by_step.get(&r.target) {
                    if !keep[next] {
                        keep[next] = true;
                        queue.push_back(next);
                    }
                }
            }
        }
        (0..entities.len()).filter(|&i| keep[i]).collect()
    }
}

fn is_property(kind: &str) -> bool {
    kind.starts_with("IFCPROPERTY")
        || kind.starts_with("IFCQUANTITY")
        || kind == "IFCELEMENTQUANTITY"
        || kind == "IFCCOMPLEXPROPERTY"
        || kind == "IFCRELDEFINESBYPROPERTIES"
}

fn resource_id(mode: IdMode, namespace: &[u8; 32], step: u64) -> NodeId {
    if mode == IdMode::Sequential {
        let mut high = [0u8; 8];
        high.copy_from_slice(&namespace[..8]);
        let high = u128::from(u64::from_le_bytes(high));
        return NodeId::from_raw((high << 64) | u128::from(step));
    }
    let mut hasher = blake3::Hasher::new();
    hasher.update(namespace);
    hasher.update(&step.to_le_bytes());
    let bytes = hasher.finalize();
    let mut raw = [0u8; 16];
    raw.copy_from_slice(&bytes.as_bytes()[..16]);
    NodeId::from_raw(u128::from_le_bytes(raw))
}

/// The `n`th top-level attribute, when it is a quoted string.
fn string_attr(args: &str, n: usize) -> Option<String> {
    let inner = args.strip_prefix('(')?.strip_suffix(')')?;
    let mut attr = 0;
    let mut depth = 0;
    let mut quote = false;
    let mut start = None;
    for (i, c) in inner.char_indices() {
        if quote {
            if c == '\'' {
                quote = false;
                if attr == n {
                    return start.map(|s: usize| inner[s..i].to_string());
                }
            }
            continue;
        }
        match c {
            '\'' => {
                quote = true;
                if attr == n {
                    start = Some(i + 1);
                }
            }
            '(' => depth += 1,
            ')' => depth -= 1,
            ',' if depth == 0 => attr += 1,
            _ => {}
        }
    }
    None
}

/// A named subset of the file.
#[derive(Debug, Clone)]
pub enum Cut {
    All,
    /// The first p% of instances in file order.
    Percent(f64),
    /// IfcRoot objects only (things with a GlobalId).
    Rooted,
    /// Everything without a GlobalId: geometry, placements, styles.
    Resources,
    /// Property sets, properties, quantities and their relationships.
    Properties,
    /// One IFC type, e.g. `IFCCARTESIANPOINT`.
    Kind(String),
    /// One floor and everything it reaches: `largest`, an ordinal or a name.
    Storey(String),
}

impl Cut {
    pub fn parse(text: &str) -> Result<Self, String> {
        let (head, tail) = text.split_once(':').unwrap_or((text, ""));
        Ok(match head {
            "all" => Cut::All,
            "pct" => Cut::Percent(
                tail.parse()
                    .map_err(|_| format!("bad percent in {text:?}"))?,
            ),
            "rooted" => Cut::Rooted,
            "resources" => Cut::Resources,
            "props" => Cut::Properties,
            "kind" if !tail.is_empty() => Cut::Kind(tail.to_string()),
            "storey" => Cut::Storey(if tail.is_empty() { "largest" } else { tail }.to_string()),
            _ => return Err(format!("unknown cut {text:?}")),
        })
    }

    pub fn label(&self) -> String {
        match self {
            Cut::All => "all".into(),
            Cut::Percent(p) => format!("pct:{p}"),
            Cut::Rooted => "rooted".into(),
            Cut::Resources => "resources".into(),
            Cut::Properties => "props".into(),
            Cut::Kind(k) => format!("kind:{k}"),
            Cut::Storey(s) => format!("storey:{s}"),
        }
    }
}

/// Builds claims, reusing one `Kind` and `Role` allocation per name.
pub struct Converter<'m> {
    model: &'m Model,
    kinds: HashMap<String, Kind>,
    roles: HashMap<&'static str, Role>,
    generic_roles: Vec<Role>,
    self_role: Role,
}

impl<'m> Converter<'m> {
    pub fn new(model: &'m Model) -> Self {
        Self {
            model,
            kinds: HashMap::new(),
            roles: HashMap::new(),
            generic_roles: (0..64).map(|n| Role::new(format!("a{n}"))).collect(),
            self_role: Role::new("self"),
        }
    }

    pub fn claims(&mut self, indices: &[usize]) -> Vec<Claim> {
        indices.iter().map(|&i| self.claim(i)).collect()
    }

    pub fn claim(&mut self, index: usize) -> Claim {
        let model = self.model;
        let entity = &model.entities()[index];
        let id = model.ids[index];
        let kind = match self.kinds.get(&entity.kind) {
            Some(kind) => kind.clone(),
            None => {
                let kind = Kind::new(entity.kind.clone());
                self.kinds.insert(entity.kind.clone(), kind.clone());
                kind
            }
        };
        let scope = if entity.guid.is_some() {
            SCOPE_ROOTED
        } else {
            SCOPE_RESOURCE
        };
        let mut tags = TagSet::new();
        tags.insert(TAG_STEP, entity.step);
        let storey = model.storey_of[index];
        if storey != 0 {
            tags.insert(TAG_STOREY, u64::from(storey));
        }
        let mut claim = Claim::new(id, RevisionId::ZERO, scope, kind)
            .with_tags(tags)
            .with_payload(entity.args.as_bytes().to_vec());
        if !entity.refs.is_empty() {
            let mut endpoints = Vec::with_capacity(entity.refs.len() + 1);
            endpoints.push(Endpoint::new(self.self_role.clone(), id).with_polarity(Polarity::Tail));
            for r in &entity.refs {
                let role = self.role(&entity.kind, r.attr, entity.guid.is_some());
                endpoints.push(
                    Endpoint::new(role, model.id_of_step(r.target)).with_polarity(Polarity::Head),
                );
            }
            claim = claim
                .with_directionality(Directionality::Directed)
                .with_endpoints(endpoints);
        }
        claim
    }

    fn role(&mut self, kind: &str, attr: u16, rooted: bool) -> Role {
        let named = match (kind, attr) {
            (_, 1) if rooted => Some("owner_history"),
            ("IFCRELAGGREGATES" | "IFCRELNESTS" | "IFCRELDECOMPOSES", 4) => Some("relating_object"),
            ("IFCRELAGGREGATES" | "IFCRELNESTS" | "IFCRELDECOMPOSES", 5) => Some("related_objects"),
            ("IFCRELCONTAINEDINSPATIALSTRUCTURE", 4) => Some("related_elements"),
            ("IFCRELCONTAINEDINSPATIALSTRUCTURE", 5) => Some("relating_structure"),
            ("IFCRELDEFINESBYPROPERTIES", 4) => Some("related_objects"),
            ("IFCRELDEFINESBYPROPERTIES", 5) => Some("relating_property_definition"),
            ("IFCRELDEFINESBYTYPE", 4) => Some("related_objects"),
            ("IFCRELDEFINESBYTYPE", 5) => Some("relating_type"),
            ("IFCRELASSOCIATESMATERIAL", 4) => Some("related_objects"),
            ("IFCRELASSOCIATESMATERIAL", 5) => Some("relating_material"),
            ("IFCRELVOIDSELEMENT", 4) => Some("relating_building_element"),
            ("IFCRELVOIDSELEMENT", 5) => Some("related_opening_element"),
            ("IFCRELFILLSELEMENT", 4) => Some("relating_opening_element"),
            ("IFCRELFILLSELEMENT", 5) => Some("related_building_element"),
            ("IFCRELSPACEBOUNDARY", 4) => Some("relating_space"),
            ("IFCRELSPACEBOUNDARY", 5) => Some("related_building_element"),
            ("IFCRELSPACEBOUNDARY", 6) => Some("connection_geometry"),
            _ => None,
        };
        match named {
            Some(name) => self
                .roles
                .entry(name)
                .or_insert_with(|| Role::new(name))
                .clone(),
            None => match self.generic_roles.get(attr as usize) {
                Some(role) => role.clone(),
                None => Role::new(format!("a{attr}")),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::step;

    const SAMPLE: &str = "DATA;
#1= IFCBUILDINGSTOREY('2DXeJpxuvA1h9Z4MG05w7A',#9,'ground',$,$,#2,$,$,.ELEMENT.,0.);
#2= IFCLOCALPLACEMENT($,#3);
#3= IFCAXIS2PLACEMENT3D(#4,$,$);
#4= IFCCARTESIANPOINT((0.,0.,0.));
#5= IFCWALL('1L9XX4wdrCnhITQaq2$4FO',#9,'w',$,$,#2,$,$);
#6= IFCRELCONTAINEDINSPATIALSTRUCTURE('1pH9PvcGjCNf$OKtYKZHNP',#9,$,$,(#5),#1);
#7= IFCCARTESIANPOINT((1.,0.,0.));
#9= IFCOWNERHISTORY($,$,$,.NOCHANGE.,$,$,$,0);
ENDSEC;";

    fn model() -> Model {
        Model::new(step::parse(SAMPLE.as_bytes()), [7; 32])
    }

    #[test]
    fn places_wall_on_storey_and_cuts_its_closure() {
        let m = model();
        assert_eq!(m.storeys.len(), 1);
        assert_eq!(m.storeys[0].name, "ground");
        assert_eq!(m.storeys[0].elements, 1);
        let cut = m.select(&Cut::Storey("largest".into())).unwrap();
        let steps: Vec<u64> = cut.iter().map(|&i| m.entities()[i].step).collect();
        // Not #7: nothing on the floor reaches it.
        assert_eq!(steps, vec![1, 2, 3, 4, 5, 6, 9]);
    }

    #[test]
    fn claims_carry_identity_refs_and_tags() {
        let m = model();
        let mut conv = Converter::new(&m);
        let rel = conv.claim(5);
        assert_eq!(rel.scope(), SCOPE_ROOTED);
        assert_eq!(rel.id(), NodeId::from_raw(m.entities()[5].guid.unwrap()));
        let roles: Vec<&str> = rel.endpoints().iter().map(|e| e.role().as_str()).collect();
        assert_eq!(
            roles,
            vec![
                "self",
                "owner_history",
                "related_elements",
                "relating_structure"
            ]
        );
        assert_eq!(rel.endpoints()[2].node(), m.ids[4]);
        let point = conv.claim(3);
        assert_eq!(point.scope(), SCOPE_RESOURCE);
        assert!(point.endpoints().is_empty());
        assert_eq!(point.tags().get(TAG_STEP), Some(4));
        assert_eq!(conv.claim(4).tags().get(TAG_STOREY), Some(1));
        assert_eq!(point.payload(), b"((0.,0.,0.))");
    }
}
