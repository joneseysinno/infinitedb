//! G6. `check.sh` rejects a spec test whose body is one function call.
//! This is the same rule, so `cargo test` catches an alias on Windows too.

use std::path::Path;

#[test]
fn spec_tests_are_not_single_call_aliases() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("spec");
    let mut aliases = Vec::new();
    for entry in std::fs::read_dir(&root).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().and_then(|ext| ext.to_str()) != Some("rs") {
            continue;
        }
        let text = std::fs::read_to_string(&path).unwrap();
        aliases.extend(single_call_tests(&text));
    }
    assert!(
        aliases.is_empty(),
        "spec test body is a single call:\n{}",
        aliases.join("\n")
    );
}

fn single_call_tests(text: &str) -> Vec<String> {
    let mut found = Vec::new();
    let bytes = text.as_bytes();
    let mut index = 0;
    while let Some(at) = text[index..].find("#[test]") {
        index += at;
        let rest = &text[index..];
        let Some(fn_at) = rest.find("fn ") else {
            break;
        };
        let after_fn = index + fn_at + 3;
        let name_end = text[after_fn..]
            .find(|ch: char| !ch.is_ascii_alphanumeric() && ch != '_')
            .map(|end| after_fn + end)
            .unwrap_or(text.len());
        let name = text[after_fn..name_end].trim();
        let Some(brace) = text[name_end..].find('{') else {
            break;
        };
        let body_start = name_end + brace + 1;
        let body_end = matching_brace(bytes, body_start);
        let body = text[body_start..body_end].trim();
        if is_single_call(body) {
            found.push(name.to_string());
        }
        index = body_end + 1;
    }
    found
}

fn matching_brace(bytes: &[u8], start: usize) -> usize {
    let mut depth = 1usize;
    let mut index = start;
    while index < bytes.len() && depth > 0 {
        match bytes[index] {
            b'{' => depth += 1,
            b'}' => depth -= 1,
            _ => {}
        }
        index += 1;
    }
    index.saturating_sub(1)
}

fn is_single_call(body: &str) -> bool {
    let mut chars = body.chars().peekable();
    if !chars
        .peek()
        .is_some_and(|ch| ch.is_ascii_alphabetic() || *ch == '_')
    {
        return false;
    }
    while chars
        .peek()
        .is_some_and(|ch| ch.is_ascii_alphanumeric() || *ch == '_')
    {
        chars.next();
    }
    if chars.next() != Some('(') {
        return false;
    }
    let rest: String = chars.collect();
    let Some(paren) = rest.rfind(')') else {
        return false;
    };
    rest[paren + 1..].trim() == ";" && !rest[..paren].contains(';')
}
