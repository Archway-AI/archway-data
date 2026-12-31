//! Python `json.dumps(..., sort_keys=True)` renderings (default `ensure_ascii=True`).

use std::fmt::Write as _;

use archway_data_core::pyfmt::{py_float_str, py_json_str};
use serde_json::Value;

fn number(n: &serde_json::Number) -> String {
    if let Some(i) = n.as_i64() {
        i.to_string()
    } else if let Some(u) = n.as_u64() {
        u.to_string()
    } else {
        py_float_str(n.as_f64().unwrap_or(0.0))
    }
}

fn sorted(map: &serde_json::Map<String, Value>) -> Vec<(&String, &Value)> {
    let mut items: Vec<_> = map.iter().collect();
    items.sort_by(|a, b| a.0.cmp(b.0));
    items
}

/// `json.dumps(value, sort_keys=True)` — separators `", "` / `": "`, single line.
pub(crate) fn dumps_sorted(value: &Value) -> String {
    let mut out = String::new();
    write_flat(&mut out, value);
    out
}

fn write_flat(out: &mut String, value: &Value) {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Number(n) => out.push_str(&number(n)),
        Value::String(s) => out.push_str(&py_json_str(s, true)),
        Value::Array(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                write_flat(out, item);
            }
            out.push(']');
        }
        Value::Object(map) => {
            out.push('{');
            for (i, (k, v)) in sorted(map).into_iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                out.push_str(&py_json_str(k, true));
                out.push_str(": ");
                write_flat(out, v);
            }
            out.push('}');
        }
    }
}

/// `json.dumps(value, indent=2, sort_keys=True)`.
pub(crate) fn dumps_pretty_sorted(value: &Value) -> String {
    let mut out = String::new();
    write_pretty(&mut out, value, 0);
    out
}

fn write_pretty(out: &mut String, value: &Value, depth: usize) {
    let pad = |out: &mut String, d: usize| {
        out.push('\n');
        let _ = write!(out, "{:width$}", "", width = d * 2);
    };
    match value {
        Value::Array(items) if !items.is_empty() => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                pad(out, depth + 1);
                write_pretty(out, item, depth + 1);
            }
            pad(out, depth);
            out.push(']');
        }
        Value::Object(map) if !map.is_empty() => {
            out.push('{');
            for (i, (k, v)) in sorted(map).into_iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                pad(out, depth + 1);
                out.push_str(&py_json_str(k, true));
                out.push_str(": ");
                write_pretty(out, v, depth + 1);
            }
            pad(out, depth);
            out.push('}');
        }
        other => write_flat(out, other),
    }
}

/// Python `str(value)` for the scalar values receipts interpolate into Markdown.
pub(crate) fn py_str(value: Option<&Value>, default: &str) -> String {
    match value {
        None => default.to_string(),
        Some(Value::Null) => "None".to_string(),
        Some(Value::Bool(b)) => if *b { "True" } else { "False" }.to_string(),
        Some(Value::Number(n)) => number(n),
        Some(Value::String(s)) => s.clone(),
        Some(other) => dumps_sorted(other),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn matches_python_json_dumps() {
        let v = json!({"b": [1, 2.5, "é"], "a": {"z": null, "y": true}, "e": [], "f": {}});
        assert_eq!(
            dumps_sorted(&v),
            r#"{"a": {"y": true, "z": null}, "b": [1, 2.5, "\u00e9"], "e": [], "f": {}}"#
        );
        assert_eq!(
            dumps_pretty_sorted(&json!({"b": [1], "a": {}})),
            "{\n  \"a\": {},\n  \"b\": [\n    1\n  ]\n}"
        );
        assert_eq!(py_str(Some(&json!(1.0)), "0"), "1.0");
        assert_eq!(py_str(None, "0"), "0");
    }
}
