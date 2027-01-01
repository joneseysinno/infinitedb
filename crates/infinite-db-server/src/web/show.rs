//! Payloads as JSON.

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use ciborium::Value as Cbor;
use infinite_db_sync::meaning::{Fields, Format, Meaning};
use serde_json::value::RawValue;
use serde_json::{Map, Value};

use super::EXACT;

/// The most CBOR that is put into words. In memory it takes many times its
/// size, so a larger payload is shown as its bytes.
const MAX_CBOR: usize = 1 << 20;
/// The most that the names of a field that brings them may take, each time
/// they are used.
const MAX_NAMES: usize = 8 << 20;
/// A longer name for a field is not used.
const MAX_NAME: usize = 200;

pub(super) fn base64(bytes: &[u8]) -> String {
    STANDARD.encode(bytes)
}

pub(super) fn from_base64(text: &str) -> Option<Vec<u8>> {
    STANDARD.decode(text).ok()
}

/// `payload` as `meaning` reads it. `None` when it does not.
pub(super) fn value(payload: &[u8], meaning: &Meaning) -> Option<Box<RawValue>> {
    let payload = payload.get(meaning.skip..)?;
    match meaning.format? {
        // As it was written: no number loses a digit here.
        Format::Json => serde_json::from_slice(payload).ok(),
        Format::Text => raw(&std::str::from_utf8(payload).ok()?),
        Format::Cbor if payload.len() > MAX_CBOR => None,
        Format::Cbor => {
            let mut rest = payload;
            let value: Cbor = ciborium::from_reader(&mut rest).ok()?;
            let value = named(
                value,
                Some(&meaning.fields).filter(|fields| !fields.is_empty()),
            )?;
            rest.is_empty().then(|| raw(&value))?
        }
    }
}

pub(super) fn raw(value: &impl serde::Serialize) -> Option<Box<RawValue>> {
    serde_json::value::to_raw_value(value).ok()
}

fn whole(n: i128) -> Value {
    match (u64::try_from(n), i64::try_from(n)) {
        (Ok(n), _) if n <= EXACT => n.into(),
        (_, Ok(n)) if n.unsigned_abs() <= EXACT => n.into(),
        _ => n.to_string().into(),
    }
}

/// `[names, value]` as the value with its names.
fn with_keys(value: Cbor) -> Option<Cbor> {
    fn put(value: Cbor, names: &[Cbor], left: &mut usize) -> Option<Cbor> {
        Some(match value {
            Cbor::Array(items) => {
                let items = items.into_iter().map(|item| put(item, names, left));
                Cbor::Array(items.collect::<Option<_>>()?)
            }
            Cbor::Map(entries) => {
                let entries = entries.into_iter().map(|(key, value)| {
                    let key = match key {
                        Cbor::Integer(at) => {
                            let name = names.get(usize::try_from(at).ok()?)?;
                            *left = left.checked_sub(name.as_text()?.len())?;
                            name.clone()
                        }
                        key => key,
                    };
                    Some((key, put(value, names, left)?))
                });
                Cbor::Map(entries.collect::<Option<_>>()?)
            }
            value => value,
        })
    }
    // A field that is left out is null.
    let Cbor::Array(mut both) = value else {
        return value.is_null().then_some(value);
    };
    let value = both.pop()?;
    let Cbor::Array(names) = both.pop()? else {
        return None;
    };
    both.is_empty()
        .then(|| put(value, &names, &mut { MAX_NAMES }))?
}

/// `None` for what JSON has no place for.
fn named(value: Cbor, fields: Option<&Fields>) -> Option<Value> {
    let field = |at: String, value: Cbor| {
        let Some(known) = fields
            .and_then(|fields| fields.get(&at))
            .filter(|known| known.name.len() <= MAX_NAME)
        else {
            return Some((at, named(value, None)?));
        };
        let inner = Some(&known.fields).filter(|fields| !fields.is_empty());
        let value = match value {
            value if known.keyed && !known.list => named(with_keys(value)?, inner)?,
            Cbor::Array(items) if known.list => {
                let items = items.into_iter().map(|item| match known.keyed {
                    true => named(with_keys(item)?, inner),
                    false => named(item, inner),
                });
                Value::Array(items.collect::<Option<_>>()?)
            }
            value => named(value, inner)?,
        };
        Some((known.name.clone(), value))
    };
    Some(match value {
        Cbor::Integer(n) => whole(n.into()),
        Cbor::Bytes(bytes) => serde_json::json!({ "bytes": base64(&bytes) }),
        // JSON has no NaN and no infinity.
        Cbor::Float(n) if !n.is_finite() => n.to_string().into(),
        Cbor::Float(n) => n.into(),
        Cbor::Text(text) => text.into(),
        Cbor::Bool(b) => b.into(),
        Cbor::Null => Value::Null,
        Cbor::Tag(_, inner) => named(*inner, fields)?,
        Cbor::Array(items) if fields.is_some() => {
            let items = items.into_iter().enumerate();
            let items = items.map(|(at, item)| field(at.to_string(), item));
            Value::Object(items.collect::<Option<Map<_, _>>>()?)
        }
        Cbor::Array(items) => {
            let items = items.into_iter().map(|item| named(item, None));
            Value::Array(items.collect::<Option<_>>()?)
        }
        Cbor::Map(entries) => {
            let entries = entries.into_iter().map(|(key, value)| match key {
                Cbor::Text(key) => field(key, value),
                Cbor::Integer(key) => field(i128::from(key).to_string(), value),
                _ => None,
            });
            Value::Object(entries.collect::<Option<Map<_, _>>>()?)
        }
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cbor(value: &Cbor) -> Vec<u8> {
        let mut out = vec![0xC5, 1];
        ciborium::into_writer(value, &mut out).unwrap();
        out
    }

    fn text(text: &str) -> Cbor {
        Cbor::Text(text.into())
    }

    #[test]
    fn numbered_fields_get_their_names() {
        let meaning = Meaning::of(Format::Cbor)
            .skipping(2)
            .field("0", "name")
            .list("1", "props", [("0", "key"), ("1", "value")])
            .part("2", "shape", [("0", "size")]);
        let prop = Cbor::Array(vec![text("grade"), text("A992")]);
        let record = Cbor::Array(vec![
            text("B1"),
            Cbor::Array(vec![prop]),
            Cbor::Map(vec![(Cbor::Integer(0.into()), text("W10x22"))]),
            Cbor::Integer(u64::MAX.into()),
            Cbor::Float(f64::NAN),
            Cbor::Bytes(vec![1]),
        ]);
        let shown = value(&cbor(&record), &meaning).unwrap();
        let shown: Value = serde_json::from_str(shown.get()).unwrap();
        let expected = serde_json::json!({
            "name": "B1",
            "props": [{"key": "grade", "value": "A992"}],
            "shape": {"size": "W10x22"},
            "3": "18446744073709551615",
            "4": "NaN",
            "5": {"bytes": "AQ=="},
        });
        assert_eq!(shown, expected);
    }

    /// A name is a short number each time it is used. Text with a long name
    /// and a list that uses it often cannot blow up the answer.
    #[test]
    fn a_field_may_bring_its_own_names() {
        let mut meaning = Meaning::of(Format::Cbor).skipping(2).field("0", "input");
        meaning.fields.get_mut("0").unwrap().keyed = true;
        let at = |n: u8, value| (Cbor::Integer(n.into()), value);
        let names = Cbor::Array(vec![text("span"), text("loads")]);
        let read = |names: &Cbor, inner: Cbor| {
            let record = Cbor::Array(vec![Cbor::Array(vec![names.clone(), inner])]);
            let shown = value(&cbor(&record), &meaning)?;
            serde_json::from_str::<Value>(shown.get()).ok()
        };
        let loads = Cbor::Array(vec![Cbor::Map(vec![at(0, Cbor::Float(1.5))])]);
        let shown = read(&names, Cbor::Map(vec![at(0, text("a")), at(1, loads)]));
        let expected = serde_json::json!({"input": {"span": "a", "loads": [{"span": 1.5}]}});
        assert_eq!(shown, Some(expected));
        assert!(read(&names, Cbor::Map(vec![at(2, Cbor::Null)])).is_none());
        // A list in which each item brings its own.
        let mut each = meaning.clone();
        each.fields.get_mut("0").unwrap().list = true;
        let item = Cbor::Array(vec![names.clone(), Cbor::Map(vec![at(0, text("a"))])]);
        let record = Cbor::Array(vec![Cbor::Array(vec![item])]);
        let shown = value(&cbor(&record), &each).unwrap();
        let shown: Value = serde_json::from_str(shown.get()).unwrap();
        assert_eq!(shown, serde_json::json!({"input": [{"span": "a"}]}));
        let long = Cbor::Array(vec![text(&"x".repeat(100_000))]);
        let often = Cbor::Array(vec![Cbor::Map(vec![at(0, Cbor::Null)]); 1000]);
        assert!(read(&long, often).is_none());
    }

    #[test]
    fn what_does_not_read_is_not_guessed() {
        let meaning = Meaning::of(Format::Cbor).skipping(2);
        let good = cbor(&text("a"));
        assert!(value(&good, &meaning).is_some());
        assert!(value(&[&good[..], &[0]].concat(), &meaning).is_none());
        assert!(value(&good[..3], &meaning).is_none());
        assert!(value(&good[..1], &meaning).is_none());
        // A list in a list, a million deep, and one that says it is endless.
        assert!(value(&[0x81; 1 << 20], &meaning).is_none());
        let huge = [0xC5, 1, 0x9b, 0x7f, 255, 255, 255, 255, 255, 255, 255];
        assert!(value(&huge, &meaning).is_none());
        for meaning in [Meaning::of(Format::Json), Meaning::of(Format::Text)] {
            assert!(value(&[0xff], &meaning).is_none());
        }
    }

    #[test]
    fn json_keeps_every_digit() {
        let meaning = Meaning::of(Format::Json);
        let written = br#"{"a":0.1000000000000000055,"b":12345678901234567890123}"#;
        assert_eq!(value(written, &meaning).unwrap().get().as_bytes(), written);
    }
}
