//! Byte-exact renderings of the Python formatting that `archway-sync` v2 persists.
//!
//! The ledger, canonical scope hashes and provider CLI tails depend on CPython's exact
//! `datetime.isoformat()`, `json.dumps`, `urllib.parse.quote` and `repr(float)` output.

use std::fmt::Write as _;

use chrono::{DateTime, NaiveDate, Timelike, Utc};

/// Python `repr(str)` (enough for error messages).
pub fn py_repr(s: &str) -> String {
    let quote = if s.contains('\'') && !s.contains('"') {
        '"'
    } else {
        '\''
    };
    let mut out = String::with_capacity(s.len() + 2);
    out.push(quote);
    for ch in s.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c == quote => {
                out.push('\\');
                out.push(c);
            }
            c if c.is_control() => out.push_str(&format!("\\x{:02x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push(quote);
    out
}

/// Lowercase hex encoding (Python `hashlib...hexdigest()`).
pub fn hex_lower(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(out, "{b:02x}");
    }
    out
}

/// `hashlib.sha256(data).hexdigest()`.
pub fn sha256_hex(data: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    hex_lower(&Sha256::digest(data))
}

/// Python `dt.astimezone(timezone.utc).isoformat()` — e.g. `2026-01-02T03:04:05+00:00`
/// or `2026-01-02T03:04:05.123456+00:00` (microseconds only when non-zero).
pub fn py_isoformat_utc(dt: &DateTime<Utc>) -> String {
    let micros = dt.nanosecond() % 1_000_000_000 / 1_000;
    let base = dt.format("%Y-%m-%dT%H:%M:%S").to_string();
    if micros == 0 {
        format!("{base}+00:00")
    } else {
        format!("{base}.{micros:06}+00:00")
    }
}

/// Python `dt.isoformat().replace("+00:00", "Z")` for a UTC datetime.
pub fn py_isoformat_utc_z(dt: &DateTime<Utc>) -> String {
    py_isoformat_utc(dt).replace("+00:00", "Z")
}

/// Python `date.isoformat()` (`YYYY-MM-DD`, years zero-padded to 4 digits).
pub fn py_date_iso(d: &NaiveDate) -> String {
    d.format("%Y-%m-%d").to_string()
}

fn push_json_escaped(out: &mut String, s: &str, ensure_ascii: bool) {
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{08}' => out.push_str("\\b"),
            '\u{0c}' => out.push_str("\\f"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c if ensure_ascii && (c as u32) > 0x7e => {
                let mut buf = [0u16; 2];
                for unit in c.encode_utf16(&mut buf) {
                    let _ = write!(out, "\\u{unit:04x}");
                }
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

/// Python `json.dumps(s, ensure_ascii=...)` for a single string (including quotes).
pub fn py_json_str(s: &str, ensure_ascii: bool) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    push_json_escaped(&mut out, s, ensure_ascii);
    out
}

/// Python `json.dumps(list_of_str, ensure_ascii=..., separators=(",", ":"))`.
pub fn py_json_compact_str_list<S: AsRef<str>>(items: &[S], ensure_ascii: bool) -> String {
    let mut out = String::from("[");
    for (i, item) in items.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        push_json_escaped(&mut out, item.as_ref(), ensure_ascii);
    }
    out.push(']');
    out
}

/// Python `json.dumps(list_of_str)` with default separators (`", "`) and `ensure_ascii=True`.
pub fn py_json_dumps_str_list<S: AsRef<str>>(items: &[S]) -> String {
    let mut out = String::from("[");
    for (i, item) in items.iter().enumerate() {
        if i > 0 {
            out.push_str(", ");
        }
        push_json_escaped(&mut out, item.as_ref(), true);
    }
    out.push(']');
    out
}

/// Python `urllib.parse.quote(s, safe=safe)` (UTF-8, uppercase hex).
pub fn py_quote(s: &str, safe: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        let c = b as char;
        if b.is_ascii_alphanumeric() || "_.-~".contains(c) || (b.is_ascii() && safe.contains(c)) {
            out.push(c);
        } else {
            let _ = write!(out, "%{b:02X}");
        }
    }
    out
}

/// Python `urllib.parse.quote_plus(s)` (`safe=""`, spaces become `+`).
pub fn py_quote_plus(s: &str) -> String {
    if !s.contains(' ') {
        return py_quote(s, "");
    }
    s.split(' ')
        .map(|part| py_quote(part, ""))
        .collect::<Vec<_>>()
        .join("+")
}

/// Python `urllib.parse.unquote(s)` (invalid escapes kept literally; UTF-8 with replacement).
pub fn py_unquote(s: &str) -> String {
    if !s.contains('%') {
        return s.to_string();
    }
    let bytes = s.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            let hi = (bytes[i + 1] as char).to_digit(16);
            let lo = (bytes[i + 2] as char).to_digit(16);
            if let (Some(h), Some(l)) = (hi, lo) {
                out.push((h * 16 + l) as u8);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Python `str(float)` / `repr(float)` for finite values.
pub fn py_float_str(f: f64) -> String {
    if f.is_nan() {
        return "nan".into();
    }
    if f.is_infinite() {
        return if f > 0.0 { "inf".into() } else { "-inf".into() };
    }
    let abs = f.abs();
    if abs != 0.0 && !(1e-4..1e16).contains(&abs) {
        // Scientific: Python renders e.g. 1e+16, 1.5e-05.
        let sci = format!("{f:e}");
        let (mantissa, exp) = sci.split_once('e').unwrap_or((&sci, "0"));
        let exp_val: i32 = exp.parse().unwrap_or(0);
        let sign = if exp_val < 0 { '-' } else { '+' };
        return format!("{mantissa}e{sign}{:02}", exp_val.abs());
    }
    if f == f.trunc() {
        return format!("{f:.1}");
    }
    format!("{f}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn isoformat_matches_python() {
        let dt = Utc.with_ymd_and_hms(2026, 1, 2, 3, 4, 5).unwrap();
        assert_eq!(py_isoformat_utc(&dt), "2026-01-02T03:04:05+00:00");
        let dt2 = dt + chrono::Duration::microseconds(1234);
        assert_eq!(py_isoformat_utc(&dt2), "2026-01-02T03:04:05.001234+00:00");
        assert_eq!(py_isoformat_utc_z(&dt2), "2026-01-02T03:04:05.001234Z");
    }

    #[test]
    fn json_matches_python() {
        assert_eq!(py_json_compact_str_list(&["a", "b"], false), r#"["a","b"]"#);
        assert_eq!(
            py_json_compact_str_list(&["\u{e9}", "\u{7f}"], true),
            "[\"\\u00e9\",\"\\u007f\"]"
        );
        assert_eq!(py_json_compact_str_list(&["é"], false), r#"["é"]"#);
        assert_eq!(
            py_json_compact_str_list(&["\u{1F600}"], true),
            "[\"\\ud83d\\ude00\"]"
        );
        assert_eq!(py_json_dumps_str_list(&["a", "b"]), r#"["a", "b"]"#);
        assert_eq!(py_json_dumps_str_list::<&str>(&[]), "[]");
        assert_eq!(
            py_json_str("a\"\\\n\u{1}", false),
            "\"a\\\"\\\\\\n\\u0001\""
        );
    }

    #[test]
    fn quote_and_float_match_python() {
        assert_eq!(
            py_quote("/var/a b/ledger.sqlite3", "/:"),
            "/var/a%20b/ledger.sqlite3"
        );
        assert_eq!(py_quote("a+b/c~", ""), "a%2Bb%2Fc~");
        assert_eq!(py_quote_plus("a b+c"), "a+b%2Bc");
        assert_eq!(py_unquote("a%2e%2E%zz%"), "a..%zz%");
        assert_eq!(py_float_str(30.0), "30.0");
        assert_eq!(py_float_str(0.5), "0.5");
        assert_eq!(py_float_str(1e16), "1e+16");
        assert_eq!(py_float_str(1.5e-5), "1.5e-05");
        assert_eq!(py_float_str(2.25), "2.25");
    }
}
