//! A small ISO 10303-21 (STEP physical file) reader, enough for IFC.
//!
//! It does not know the IFC schema. Each instance `#12= IFCWALL(...);`
//! becomes an [`Entity`] with its type name, the raw argument text (kept
//! byte for byte, so the file can be rebuilt), the GlobalId when the first
//! attribute looks like one, and every `#n` reference tagged with the
//! top-level attribute it sits in.

/// One `#n` reference inside an instance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ref {
    /// Zero-based top-level attribute position.
    pub attr: u16,
    /// The referenced instance number.
    pub target: u64,
}

#[derive(Debug, Clone)]
pub struct Entity {
    /// The instance number, `#n`.
    pub step: u64,
    /// The type name as written, e.g. `IFCWALLSTANDARDCASE`. A complex
    /// (multi-type) instance is `COMPLEX`.
    pub kind: String,
    /// The argument list including its outer parentheses.
    pub args: String,
    pub refs: Vec<Ref>,
    /// The decoded 128-bit GlobalId for IfcRoot instances.
    pub guid: Option<u128>,
}

impl Entity {
    /// Size of this instance as written in the file (approximately; the
    /// whitespace around `=` is not kept).
    pub fn source_bytes(&self) -> usize {
        // "#" + digits + "= " + kind + args + ";\n"
        1 + digits(self.step) + 2 + self.kind.len() + self.args.len() + 2
    }

    /// The instance as a STEP line.
    pub fn to_line(&self) -> String {
        if self.kind == "COMPLEX" {
            format!("#{}= {};", self.step, self.args)
        } else {
            format!("#{}= {}{};", self.step, self.kind, self.args)
        }
    }

    pub fn refs_in(&self, attr: u16) -> impl Iterator<Item = u64> + '_ {
        self.refs
            .iter()
            .filter(move |r| r.attr == attr)
            .map(|r| r.target)
    }
}

fn digits(mut n: u64) -> usize {
    let mut d = 1;
    while n >= 10 {
        n /= 10;
        d += 1;
    }
    d
}

#[derive(Debug, Default)]
pub struct StepFile {
    pub schema: String,
    pub entities: Vec<Entity>,
}

/// Parse the DATA section of a STEP file.
pub fn parse(bytes: &[u8]) -> StepFile {
    let schema = header_schema(bytes).unwrap_or_default();
    let start = find(bytes, b"DATA;").map(|i| i + 5).unwrap_or(0);
    let mut i = start;
    let mut entities = Vec::with_capacity(bytes.len() / 60);
    while i < bytes.len() {
        skip_ws_and_comments(bytes, &mut i);
        if i >= bytes.len() {
            break;
        }
        if bytes[i] != b'#' {
            if bytes[i..].starts_with(b"ENDSEC;") {
                break;
            }
            i += 1;
            continue;
        }
        i += 1;
        let num_start = i;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        let Some(step) = std::str::from_utf8(&bytes[num_start..i])
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
        else {
            continue;
        };
        skip_ws_and_comments(bytes, &mut i);
        if i >= bytes.len() || bytes[i] != b'=' {
            continue;
        }
        i += 1;
        skip_ws_and_comments(bytes, &mut i);
        let type_start = i;
        while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
            i += 1;
        }
        let kind = if i == type_start {
            "COMPLEX".to_string()
        } else {
            String::from_utf8_lossy(&bytes[type_start..i]).into_owned()
        };
        skip_ws_and_comments(bytes, &mut i);
        let Some((args, refs)) = take_args(bytes, &mut i) else {
            break;
        };
        // Skip to the terminating ';'.
        while i < bytes.len() && bytes[i] != b';' {
            i += 1;
        }
        i += 1;
        let guid = first_string_attr(&args).and_then(decode_guid);
        entities.push(Entity {
            step,
            kind,
            args,
            refs,
            guid,
        });
    }
    StepFile { schema, entities }
}

fn header_schema(bytes: &[u8]) -> Option<String> {
    let at = find(bytes, b"FILE_SCHEMA")?;
    let rest = &bytes[at..(at + 200).min(bytes.len())];
    let q1 = rest.iter().position(|&b| b == b'\'')?;
    let q2 = rest[q1 + 1..].iter().position(|&b| b == b'\'')?;
    Some(String::from_utf8_lossy(&rest[q1 + 1..q1 + 1 + q2]).into_owned())
}

fn find(hay: &[u8], needle: &[u8]) -> Option<usize> {
    hay.windows(needle.len()).position(|w| w == needle)
}

fn skip_ws_and_comments(bytes: &[u8], i: &mut usize) {
    loop {
        while *i < bytes.len() && bytes[*i].is_ascii_whitespace() {
            *i += 1;
        }
        if bytes[*i..].starts_with(b"/*") {
            match find(&bytes[*i + 2..], b"*/") {
                Some(end) => *i += 2 + end + 2,
                None => *i = bytes.len(),
            }
            continue;
        }
        return;
    }
}

/// Read a balanced `( ... )` starting at `bytes[*i]`, tracking the
/// top-level attribute position of every `#n`. Quotes follow STEP: `''`
/// inside a string is an escaped quote, which the toggle handles.
fn take_args(bytes: &[u8], i: &mut usize) -> Option<(String, Vec<Ref>)> {
    if *i >= bytes.len() || bytes[*i] != b'(' {
        return None;
    }
    let start = *i;
    let mut depth = 0i32;
    let mut quote = false;
    let mut attr: u16 = 0;
    let mut refs = Vec::new();
    while *i < bytes.len() {
        let b = bytes[*i];
        if quote {
            if b == b'\'' {
                quote = false;
            }
            *i += 1;
            continue;
        }
        match b {
            b'\'' => quote = true,
            b'(' => depth += 1,
            b')' => {
                depth -= 1;
                if depth == 0 {
                    *i += 1;
                    break;
                }
            }
            b',' if depth == 1 => attr = attr.saturating_add(1),
            b'#' => {
                let mut j = *i + 1;
                let mut n: u64 = 0;
                let mut any = false;
                while j < bytes.len() && bytes[j].is_ascii_digit() {
                    n = n.wrapping_mul(10).wrapping_add(u64::from(bytes[j] - b'0'));
                    any = true;
                    j += 1;
                }
                if any {
                    refs.push(Ref { attr, target: n });
                }
                *i = j;
                continue;
            }
            _ => {}
        }
        *i += 1;
    }
    Some((
        String::from_utf8_lossy(&bytes[start..*i]).into_owned(),
        refs,
    ))
}

/// The first top-level attribute, when it is a quoted string.
fn first_string_attr(args: &str) -> Option<&str> {
    let rest = args.strip_prefix('(')?.trim_start();
    let rest = rest.strip_prefix('\'')?;
    let end = rest.find('\'')?;
    Some(&rest[..end])
}

const GUID_ALPHABET: &[u8; 64] =
    b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz_$";

/// Decode an IFC GlobalId: 22 characters of base 64, the first carrying
/// two bits and the other 21 carrying six, 128 bits in all. That is the
/// same width as an infinite-db `NodeId`, so a rooted IFC object keeps its
/// own identity in the ledger.
pub fn decode_guid(text: &str) -> Option<u128> {
    let bytes = text.as_bytes();
    if bytes.len() != 22 {
        return None;
    }
    let mut value: u128 = 0;
    for (k, &c) in bytes.iter().enumerate() {
        let digit = GUID_ALPHABET.iter().position(|&a| a == c)? as u128;
        if k == 0 && digit > 3 {
            return None;
        }
        value = (value << 6) | digit;
    }
    Some(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_refs_by_attribute() {
        let text = b"DATA;\n#7= IFCPERSON('TH','x''y',$,(#6,#8),#9);\n#9=IFCFOO();\nENDSEC;";
        let file = parse(text);
        assert_eq!(file.entities.len(), 2);
        let e = &file.entities[0];
        assert_eq!(e.step, 7);
        assert_eq!(e.kind, "IFCPERSON");
        assert_eq!(e.args, "('TH','x''y',$,(#6,#8),#9)");
        assert_eq!(
            e.refs,
            vec![
                Ref { attr: 3, target: 6 },
                Ref { attr: 3, target: 8 },
                Ref { attr: 4, target: 9 }
            ]
        );
        assert_eq!(e.to_line(), "#7= IFCPERSON('TH','x''y',$,(#6,#8),#9);");
    }

    #[test]
    fn decodes_guid() {
        assert_eq!(decode_guid("0000000000000000000000"), Some(0));
        assert_eq!(decode_guid("3$$$$$$$$$$$$$$$$$$$$$"), Some(u128::MAX));
        assert_eq!(decode_guid("4000000000000000000000"), None);
        assert!(decode_guid("2DXeJpxuvA1h9Z4MG05w7A").is_some());
    }
}
