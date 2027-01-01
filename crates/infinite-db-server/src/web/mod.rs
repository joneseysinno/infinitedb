//! Reading and saving for programs that have no database of their own: a
//! script, a spreadsheet, a program in another language. JSON over the same
//! HTTP, logins and permissions as the sync.
//!
//! `web.json` beside this crate's README describes the requests. They all go
//! through [`answer`]. [`View`] is what a login sees of one moment, `show`
//! puts it into words, and `save` is the one way to change something.

mod save;
mod show;
mod view;

use std::fmt;

use infinite_db::NodeId;
use infinite_db_sync::Method;
use infinite_db_sync::protocol::{Access, Code, Id};
use serde::{Deserialize, Serialize, Serializer};

use crate::hosted::Hosted;
use crate::server::{Answer, Refusal, parse};
use view::View;

/// Who asks, and what for.
pub(crate) struct Who<'a> {
    pub login: &'a str,
    pub name: &'a str,
    pub access: &'a Access,
}

/// JSON readers in other languages keep whole numbers up to here.
const EXACT: u64 = (1 << 53) - 1;

/// A number of 64 bits: as a number while every JSON reader gets it right,
/// else as text. Both are taken.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Wide(u64);

impl Serialize for Wide {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.0 <= EXACT {
            true => serializer.serialize_u64(self.0),
            false => serializer.collect_str(&self.0),
        }
    }
}

impl<'de> Deserialize<'de> for Wide {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Either;
        impl serde::de::Visitor<'_> for Either {
            type Value = Wide;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("a whole number, or one as text")
            }
            fn visit_u64<E>(self, n: u64) -> Result<Wide, E> {
                Ok(Wide(n))
            }
            fn visit_str<E: serde::de::Error>(self, text: &str) -> Result<Wide, E> {
                text.parse().map(Wide).map_err(E::custom)
            }
        }
        deserializer.deserialize_any(Either)
    }
}

pub(crate) fn malformed(why: impl Into<String>) -> Refusal {
    Refusal::new(Code::Malformed, why)
}

/// `%41` is `A`, and `+` is a space.
fn plain(text: &str) -> Result<String, Refusal> {
    let mut out = Vec::with_capacity(text.len());
    let mut rest = text.as_bytes();
    while let Some((first, more)) = rest.split_first() {
        rest = more;
        out.push(match first {
            b'+' => b' ',
            b'%' => {
                let digit = |at: usize| (*more.get(at)? as char).to_digit(16);
                let byte = digit(0).zip(digit(1)).map(|(a, b)| (a * 16 + b) as u8);
                rest = more.get(2..).unwrap_or_default();
                byte.ok_or_else(|| malformed("a % without two hex digits"))?
            }
            byte => *byte,
        });
    }
    String::from_utf8(out).map_err(|_| malformed("the address is not UTF-8"))
}

/// What is asked behind the `?`.
struct Query(Vec<(String, String)>);

impl Query {
    /// A name that is not in `known` is refused: a filter that is misspelt
    /// would otherwise answer with everything.
    fn parse(text: &str, known: &[&str]) -> Result<Self, Refusal> {
        let mut pairs: Vec<(String, String)> = Vec::new();
        for pair in text.split('&').filter(|pair| !pair.is_empty()) {
            let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
            let (name, value) = (plain(name)?, plain(value)?);
            if !known.contains(&name.as_str()) {
                let known = known.join(", ");
                return Err(malformed(format!(
                    "no such filter: {name}. There is {known}"
                )));
            }
            if pairs.iter().any(|(had, _)| *had == name) {
                return Err(malformed(format!("{name} is there twice")));
            }
            pairs.push((name, value));
        }
        Ok(Self(pairs))
    }

    fn get(&self, name: &str) -> Option<&str> {
        let found = self.0.iter().find(|(known, _)| known == name);
        found.map(|(_, value)| value.as_str())
    }

    fn number(&self, name: &str) -> Result<Option<u64>, Refusal> {
        let read = |text: &str| {
            let number = text.parse();
            number.map_err(|_| malformed(format!("{name} is not a whole number")))
        };
        self.get(name).map(read).transpose()
    }

    fn needed(&self, name: &str) -> Result<u64, Refusal> {
        self.number(name)?
            .ok_or_else(|| malformed(format!("say which {name}")))
    }

    fn limit(&self, usual: usize, most: usize) -> Result<usize, Refusal> {
        let asked = self.number("limit")?.map_or(usual, |n| n as usize);
        Ok(asked.clamp(1, most))
    }

    fn record(&self, name: &str) -> Result<Option<NodeId>, Refusal> {
        self.get(name).map(record_id).transpose()
    }
}

fn record_id(text: &str) -> Result<NodeId, Refusal> {
    let id = Id::parse(text).ok_or_else(|| malformed("a record's id is 32 hex digits"))?;
    Ok(NodeId::from_raw(id.0))
}

/// The requests, for programs: OpenAPI 3.1.
pub(crate) fn description() -> Answer {
    Answer {
        status: 200,
        json: true,
        body: include_bytes!("../../web.json").to_vec(),
    }
}

/// Do a request under `/v1/db/{name}/`.
pub(crate) fn answer(
    hosted: &Hosted,
    who: &Who,
    page_bytes: usize,
    method: Method,
    rest: &[&str],
    query: &str,
    body: &[u8],
) -> Result<Answer, Refusal> {
    let ask = |known: &[&str]| Query::parse(query, known);
    let view = |ask: &Query| View::of(hosted, who.access, ask.get("at"), page_bytes);
    match (method, rest) {
        (Method::Get, ["records"]) => {
            let ask = ask(&["at", "space", "kind", "tag", "value", "after", "limit"])?;
            view(&ask)?.list(&ask)
        }
        (Method::Get, ["records", id]) => {
            let ask = ask(&["at"])?;
            view(&ask)?.one(record_id(id)?)
        }
        (Method::Get, ["records", id, "history"]) => {
            let ask = ask(&["at", "skip", "limit"])?;
            view(&ask)?.history(record_id(id)?, &ask)
        }
        (Method::Get, ["records", id, "links"]) => {
            let ask = ask(&["at", "kind", "after", "limit"])?;
            view(&ask)?.links(record_id(id)?, &ask)
        }
        (Method::Get, ["records", id, "around"]) => {
            let ask = ask(&["at", "depth", "limit"])?;
            view(&ask)?.around(record_id(id)?, &ask)
        }
        (Method::Get, ["kinds"]) => {
            let ask = ask(&["at", "space"])?;
            view(&ask)?.kinds(&ask)
        }
        (Method::Put, ["kinds", kind]) => {
            ask(&[])?;
            save::define(hosted, who, &plain(kind)?, parse(body)?)
        }
        (Method::Post, ["changes"]) => {
            ask(&[])?;
            save::save(hosted, who, body)
        }
        _ => Err(Refusal::not_found()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_address_is_read_as_it_was_meant() {
        assert_eq!(plain("a%20b+c%C3%A4").unwrap(), "a b cä");
        for bad in ["%", "%4", "%zz", "%+4", "%ff"] {
            assert!(plain(bad).is_err(), "{bad}");
        }
        let ask = Query::parse("kind=ses.link%2Ebears&limit=0", &["kind", "limit"]).unwrap();
        assert_eq!(ask.get("kind"), Some("ses.link.bears"));
        assert_eq!(ask.limit(100, 1000).unwrap(), 1);
        assert!(Query::parse("knid=x", &["kind"]).is_err());
        assert!(Query::parse("kind=x&kind=y", &["kind"]).is_err());
    }

    #[test]
    fn a_wide_number_is_text_only_when_it_has_to_be() {
        for (n, text) in [
            (EXACT, "9007199254740991"),
            (EXACT + 1, "\"9007199254740992\""),
        ] {
            assert_eq!(serde_json::to_string(&Wide(n)).unwrap(), text);
            assert_eq!(serde_json::from_str::<Wide>(text).unwrap(), Wide(n));
        }
        assert!(serde_json::from_str::<Wide>("-1").is_err());
        assert!(serde_json::from_str::<Wide>("1.5").is_err());
    }
}
