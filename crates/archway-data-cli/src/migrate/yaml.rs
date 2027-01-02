// A single YAML document with block or single-line flow collections. Keep scalar
// text as text so e.g. a numeric identifier never loses leading zeroes.
use serde_json::{Map, Value};

type Result<T> = std::result::Result<T, &'static str>;
const INVALID: &str = "invalid or unsupported inventory YAML";
const LIMIT: &str = "inventory YAML exceeds nesting or line limit";
const MAX_DEPTH: usize = 32;

#[derive(Clone, Copy)]
struct Line<'a> {
    indent: usize,
    text: &'a str,
}

pub(super) fn parse(input: &str) -> Result<Value> {
    let mut lines = Vec::new();
    let mut started = false;
    let mut ended = false;
    let mut block_indent = None;
    for raw in input.lines() {
        let indent = raw.len() - raw.trim_start_matches(' ').len();
        // Never interpret a multiline description or private key as inventory.
        if block_indent.is_some_and(|n| indent > n || raw.trim().is_empty()) {
            continue;
        }
        block_indent = None;
        let (raw, _) = split(raw, '#')?;
        let text = raw.trim_matches(' ');
        if text.is_empty() {
            continue;
        }
        if ended || raw.chars().any(char::is_control) {
            return Err(INVALID);
        }
        if text == "---" && !started {
            started = true;
            continue;
        }
        started = true;
        if text == "..." {
            ended = true;
            continue;
        }
        if text == "---" {
            return Err(INVALID);
        }
        // Treat "- name: x" as a dash followed by an indented map.
        let mut line = if let Some(item) = text.strip_prefix("- ") {
            lines.push(Line { indent, text: "-" });
            let item = item.trim_start();
            Line {
                indent: indent + text.len() - item.len(),
                text: item,
            }
        } else {
            Line { indent, text }
        };
        if let (_, Some("|" | "|-" | "|+" | ">" | ">-" | ">+")) = split(line.text, ':')? {
            block_indent = Some(line.indent);
            line.text = line.text.trim_end_matches(['|', '>', '-', '+', ' ']);
        }
        lines.push(line);
        if lines.len() > 32_768 {
            return Err(LIMIT);
        }
    }
    let mut rest = lines.as_slice();
    let value = block(&mut rest, 0)?;
    if !rest.is_empty() {
        return Err(INVALID);
    }
    Ok(value)
}

fn block(lines: &mut &[Line<'_>], depth: usize) -> Result<Value> {
    if depth > MAX_DEPTH {
        return Err(LIMIT);
    }
    let Line { indent, text } = *lines.first().ok_or(INVALID)?;
    if text == "-" {
        let mut items = Vec::new();
        while lines
            .first()
            .is_some_and(|l| l.indent == indent && l.text == "-")
        {
            *lines = &lines[1..];
            if lines.first().is_none_or(|l| l.indent <= indent) {
                return Err(INVALID);
            }
            items.push(block(lines, depth + 1)?);
        }
        return Ok(Value::Array(items));
    }
    let mut map = Map::new();
    while let Some(line) = lines
        .first()
        .filter(|l| l.indent == indent && l.text != "-")
    {
        let (key, tail) = split(line.text, ':')?;
        *lines = &lines[1..];
        let Some(tail) = tail else {
            if !map.is_empty() {
                return Err(INVALID);
            }
            return inline(key, depth);
        };
        let value = if !tail.is_empty() {
            inline(tail, depth + 1)?
        } else if lines
            .first()
            .is_some_and(|l| l.indent > indent || (l.indent == indent && l.text == "-"))
        {
            block(lines, depth + 1)?
        } else {
            Value::Null
        };
        insert(&mut map, key, value)?;
    }
    Ok(Value::Object(map))
}

fn insert(map: &mut Map<String, Value>, key: &str, value: Value) -> Result<()> {
    let key = scalar(key)?;
    if key.is_empty() || key == "<<" || map.insert(key, value).is_some() {
        return Err(INVALID);
    }
    Ok(())
}

fn inline(text: &str, depth: usize) -> Result<Value> {
    if depth > MAX_DEPTH {
        return Err(LIMIT);
    }
    let object = text.starts_with('{');
    if !object && !text.starts_with('[') {
        let plain = scalar(text)?;
        return Ok(match (text, plain.as_str()) {
            ("true" | "True" | "TRUE", _) => Value::Bool(true),
            ("false" | "False" | "FALSE", _) => Value::Bool(false),
            _ => Value::String(plain),
        });
    }
    let mut rest = text[1..]
        .strip_suffix(if object { '}' } else { ']' })
        .ok_or(INVALID)?
        .trim();
    let mut fields = Map::new();
    let mut items = Vec::new();
    while !rest.is_empty() {
        let (item, more) = split(rest, ',')?;
        if object {
            let (key, tail) = split(item, ':')?;
            insert(&mut fields, key, inline(tail.ok_or(INVALID)?, depth + 1)?)?;
        } else {
            items.push(inline(item, depth + 1)?);
        }
        rest = more.unwrap_or_default();
    }
    Ok(if object {
        Value::Object(fields)
    } else {
        Value::Array(items)
    })
}

fn scalar(text: &str) -> Result<String> {
    if text.starts_with('"') {
        return serde_json::from_str(text).map_err(|_| INVALID);
    }
    if let Some(inner) = text.strip_prefix('\'') {
        let inner = inner.strip_suffix('\'').ok_or(INVALID)?;
        if inner.replace("''", "").contains('\'') {
            return Err(INVALID);
        }
        return Ok(inner.replace("''", "'"));
    }
    if text.is_empty()
        || text.starts_with(['&', '*', '!', '|', '>', '%', '?', '`', '@', '[', '{'])
        || text.contains(": ")
    {
        return Err(INVALID);
    }
    Ok(text.to_owned())
}

// Ignore delimiters inside quoted text and nested flow collections.
fn split(text: &str, delim: char) -> Result<(&str, Option<&str>)> {
    let mut quote = None;
    let mut closing = Vec::new();
    let mut chars = text.char_indices().peekable();
    while let Some((i, ch)) = chars.next() {
        if let Some(q) = quote {
            if q == '"' && ch == '\\' {
                chars.next().ok_or(INVALID)?;
            } else if ch == q {
                if q == '\'' && chars.next_if(|(_, c)| *c == q).is_some() {
                    continue;
                }
                quote = None;
            }
            continue;
        }
        if ch == delim && closing.is_empty() {
            let before = &text[..i];
            let after = &text[i + 1..];
            if (ch != '#' || before.is_empty() || before.ends_with(' '))
                && (ch != ':'
                    || after.is_empty()
                    || after.starts_with(' ')
                    || before.ends_with(['"', '\'']))
            {
                return Ok((before.trim_end_matches(' '), Some(after.trim())));
            }
        }
        match ch {
            '"' | '\'' if i == 0 || text[..i].ends_with([' ', ',', '[', '{', ':']) => {
                quote = Some(ch)
            }
            '[' => closing.push(']'),
            '{' => closing.push('}'),
            ']' | '}' if closing.pop() != Some(ch) => return Err(INVALID),
            _ => {}
        }
        if closing.len() > MAX_DEPTH {
            return Err(LIMIT);
        }
    }
    if quote.is_some() || !closing.is_empty() {
        return Err(INVALID);
    }
    Ok((text.trim_end_matches(' '), None))
}

#[cfg(test)]
mod tests {
    use super::parse;
    use serde_json::json;

    #[test]
    fn nested_sources_with_indented_and_indentless_lists() {
        let input = r#"---
version: 2
sources:
- name: 'a''b # c' # ignored
  tables:
    - name: "items: one"
- name: github
  config: {tags: [a, "b, c"], api_key: sample#value}
next: []
...
"#;
        assert_eq!(
            parse(input).unwrap(),
            json!({
                "version":"2", "sources":[
                    {"name":"a'b # c","tables":[{"name":"items: one"}]},
                    {"name":"github","config":{"tags":["a", "b, c"],"api_key":"sample#value"}}
                ], "next":[]
            })
        );
    }

    #[test]
    fn rejects_ambiguous_or_excessive_yaml() {
        for text in [
            "a: b\n'a': c",
            "a: {b: c, b: d}",
            "a: &item b",
            "a: [*item]",
            "a: !tag b",
            "a: b\n---\na: c",
            "a: b\n  c: d",
            "a: 'broken",
            "a: [b}",
            "a:\n\t- b",
            "a: {b: [c}",
            "a: b\n...\nc: d",
        ] {
            assert!(parse(text).is_err(), "{text}");
        }
        assert!(parse(&format!("a: {}{}", "[".repeat(40), "]".repeat(40))).is_err());
        assert!(parse(&"- name: test\n".repeat(20_000)).is_err());
    }
}
