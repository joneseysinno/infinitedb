//! What the bytes of a record mean, written down in the database itself.
//!
//! A payload is bytes to infinite-db, and a program that did not write it
//! cannot read it. So the program that did writes down, once for each kind,
//! how: a [`KindDefinitionClaim`] under [`definition_id`], with an encoding
//! made by [`Meaning::encoding`]. The server then answers other programs with
//! names and values. The server knows no kind itself.
//!
//! ```
//! use infinite_db::SpaceId;
//! use infinite_db::kind_definition::KindDefinitionClaim;
//! use infinite_db_sync::meaning::{Format, Meaning, definition_id};
//!
//! // `[2, "B1", ["W10x22"]]` in CBOR: the level, the name and the shape.
//! let meaning = Meaning::of(Format::Cbor)
//!     .field("0", "level")
//!     .field("1", "name")
//!     .part("2", "shape", [("0", "size")]);
//! let space = SpaceId(7);
//! let beam = KindDefinitionClaim::new("beam", meaning.encoding())
//!     .with_description("One beam of the frame.");
//! let claim = beam.claim(definition_id(space, "beam"), space);
//! # assert!(Meaning::parse(&beam.payload_encoding) == meaning);
//! ```

use std::collections::BTreeMap;

use infinite_db::{NodeId, SpaceId};
use serde::{Deserialize, Serialize};

/// Where the definition of `kind` in `space` is. There is one for each, so it
/// is found without a search, and says nothing about other spaces.
pub fn definition_id(space: SpaceId, kind: &str) -> NodeId {
    let mut hash = blake3::Hasher::new_derive_key("infinite-db 2027 kind definition id");
    hash.update(&space.0.to_le_bytes());
    hash.update(kind.as_bytes());
    let bytes = hash.finalize();
    let bytes = bytes.as_bytes()[..16].try_into().expect("16 bytes");
    NodeId::from_raw(u128::from_le_bytes(bytes))
}

/// How a payload is encoded.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Format {
    #[serde(rename = "json")]
    Json,
    #[serde(rename = "utf-8")]
    Text,
    #[serde(rename = "cbor")]
    Cbor,
}

impl Format {
    fn word(self) -> &'static str {
        match self {
            Format::Json => "json",
            Format::Text => "utf-8",
            Format::Cbor => "cbor",
        }
    }
}

/// Names for the numbered fields of a record: by place in an array, or by key
/// in a map. A field without a name is shown under its number.
pub type Fields = BTreeMap<String, Field>;

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Field {
    pub name: String,
    /// For people: what it says, and in which unit.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub about: String,
    /// The fields of what is in this field.
    #[serde(default, skip_serializing_if = "Fields::is_empty")]
    pub fields: Fields,
    /// The field is a list, and `fields` is about each item of it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub list: bool,
    /// The field brings its own names: it is `[["span", "load"], {0: 12, 1: 3}]`,
    /// where a whole number as a key, at any depth, is a place in the list.
    /// Of a `list`, each item does.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub keyed: bool,
}

/// What records of a kind in a space are, for the server to write down:
/// `PUT /v1/db/{name}/kinds` takes a list of these.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Described {
    /// A number, or one as text.
    #[serde(deserialize_with = "wide")]
    pub space: u64,
    pub kind: String,
    pub encoding: Format,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub skip: usize,
    #[serde(default, skip_serializing_if = "Fields::is_empty")]
    pub fields: Fields,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub tags: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub owner: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub roles: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub direction: Option<Direction>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Direction {
    Free,
    Directed,
    Undirected,
}

fn wide<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<u64, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Wide {
        Number(u64),
        Text(String),
    }
    match Wide::deserialize(deserializer)? {
        Wide::Number(n) => Ok(n),
        Wide::Text(text) => text.parse().map_err(serde::de::Error::custom),
    }
}

/// How to read the payload of a kind, and what its tags are called.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Meaning {
    /// `None`: in no way that the server reads.
    #[serde(skip)]
    pub format: Option<Format>,
    /// Bytes before the value, such as a version number of the program.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub skip: usize,
    #[serde(default, skip_serializing_if = "Fields::is_empty")]
    pub fields: Fields,
    /// By the number of the tag.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub tags: BTreeMap<String, String>,
}

fn is_zero(n: &usize) -> bool {
    *n == 0
}

impl Meaning {
    pub fn of(format: Format) -> Self {
        Self {
            format: Some(format),
            ..Self::default()
        }
    }

    pub fn skipping(mut self, bytes: usize) -> Self {
        self.skip = bytes;
        self
    }

    pub fn field(mut self, at: &str, name: &str) -> Self {
        self.fields.insert(at.into(), named(name));
        self
    }

    /// A field that has fields of its own.
    pub fn part<'a>(
        mut self,
        at: &str,
        name: &str,
        fields: impl IntoIterator<Item = (&'a str, &'a str)>,
    ) -> Self {
        let field = Field {
            fields: fields
                .into_iter()
                .map(|(k, v)| (k.into(), named(v)))
                .collect(),
            ..named(name)
        };
        self.fields.insert(at.into(), field);
        self
    }

    /// A field that is a list of things with fields of their own.
    pub fn list<'a>(
        self,
        at: &str,
        name: &str,
        fields: impl IntoIterator<Item = (&'a str, &'a str)>,
    ) -> Self {
        let mut out = self.part(at, name, fields);
        out.fields.get_mut(at).expect("just put in").list = true;
        out
    }

    pub fn tag(mut self, tag: u32, name: &str) -> Self {
        self.tags.insert(tag.to_string(), name.into());
        self
    }

    /// Number of the tag called `name`.
    pub fn tag_named(&self, name: &str) -> Option<u32> {
        let found = self.tags.iter().find(|(_, known)| *known == name)?;
        found.0.parse().ok()
    }

    /// The `payload_encoding` of a definition: the format in one word, then
    /// the rest as JSON when there is any.
    pub fn encoding(&self) -> String {
        let format = self.format.map_or("bytes", Format::word);
        let rest = Self {
            format: None,
            ..self.clone()
        };
        match rest == Self::default() {
            true => format.to_string(),
            false => {
                let rest = serde_json::to_string(&rest).expect("plain data");
                format!("{format} {rest}")
            }
        }
    }

    /// Read a `payload_encoding`. Words that are not for a program, such as
    /// `utf-8 STEP arguments`, are passed over.
    pub fn parse(encoding: &str) -> Self {
        let (word, rest) = encoding.split_once(' ').unwrap_or((encoding, ""));
        let all = [Format::Json, Format::Text, Format::Cbor];
        Self {
            format: all.into_iter().find(|format| format.word() == word),
            ..serde_json::from_str(rest).unwrap_or_default()
        }
    }
}

fn named(name: &str) -> Field {
    Field {
        name: name.into(),
        ..Field::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_encoding_reads_back() {
        let plain = Meaning::of(Format::Text);
        assert_eq!(plain.encoding(), "utf-8");
        let full = Meaning::of(Format::Cbor)
            .skipping(2)
            .field("0", "name")
            .list("6", "props", [("0", "key"), ("1", "value")])
            .tag(16, "code");
        for meaning in [plain, full] {
            assert_eq!(Meaning::parse(&meaning.encoding()), meaning);
        }
        let words = Meaning::parse("utf-8 STEP arguments, IFC4");
        assert_eq!(words, Meaning::of(Format::Text));
        assert_eq!(Meaning::parse("zip of drawings").format, None);
    }

    /// Programs have this number in their databases: it may never change.
    #[test]
    fn the_id_of_a_definition_is_fixed() {
        let id = definition_id(SpaceId(7), "beam");
        assert_ne!(id, definition_id(SpaceId(8), "beam"));
        assert_eq!(id.to_string(), "58704e857f27494ec7ed198753d59311");
    }
}
