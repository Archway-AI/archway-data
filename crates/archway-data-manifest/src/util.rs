//! Field-level validators mirroring the private helpers of Python `archway_sync.manifest`.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;

use chrono::{DateTime, Duration, FixedOffset, NaiveDate, NaiveDateTime, NaiveTime};
use regex::Regex;
use serde_json::{Map, Value};

use archway_data_core::fs_safe::{expand_user, resolve_lenient};

use crate::ManifestError;

pub(crate) type Obj = Map<String, Value>;

fn re(pattern: &str) -> Regex {
    Regex::new(pattern).expect("static regex")
}

pub(crate) static NAME_RE: LazyLock<Regex> =
    LazyLock::new(|| re(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$"));
pub(crate) static SQL_IDENT_RE: LazyLock<Regex> =
    LazyLock::new(|| re(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$"));
pub(crate) static DB_FILENAME_RE: LazyLock<Regex> =
    LazyLock::new(|| re(r"^[A-Za-z_][A-Za-z0-9_-]{0,119}\.duckdb$"));
pub(crate) static ISO_DATE_RE: LazyLock<Regex> =
    LazyLock::new(|| re(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$"));
pub(crate) static DBT_PKG_RE: LazyLock<Regex> =
    LazyLock::new(|| re(r"^[A-Za-z_][A-Za-z0-9_-]{0,63}$"));
pub(crate) static DBT_SELECT_RE: LazyLock<Regex> =
    LazyLock::new(|| re(r"^[A-Za-z0-9_+.*:@,/-]{1,256}$"));

pub(crate) const RESERVED_DB_STEMS: &[&str] = &["main", "main_db", "memory", "temp", "system"];
const FORBIDDEN_PATH_PREFIXES: &[&str] = &[
    "http:", "https:", "duckdb:", "file:", "gs:", "s3:", "md:", ":memory:",
];

pub(crate) fn err(msg: impl Into<String>) -> ManifestError {
    ManifestError::Invalid(msg.into())
}

/// Python `repr(str)` (enough for error messages).
pub(crate) fn py_repr(s: &str) -> String {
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

/// Python-ish `repr` of an arbitrary JSON value for error messages.
pub(crate) fn py_repr_value(v: Option<&Value>) -> String {
    match v {
        None | Some(Value::Null) => "None".into(),
        Some(Value::String(s)) => py_repr(s),
        Some(Value::Bool(true)) => "True".into(),
        Some(Value::Bool(false)) => "False".into(),
        Some(other) => other.to_string(),
    }
}

/// Python `_has_control_chars`: any `Cc` (or surrogate, impossible in Rust strings).
pub(crate) fn has_control_chars(s: &str) -> bool {
    s.chars().any(char::is_control)
}

pub(crate) fn char_len(s: &str) -> usize {
    s.chars().count()
}

/// Python `val != val.strip()` (Unicode whitespace plus `\x1c`-`\x1f`).
pub(crate) fn not_stripped(s: &str) -> bool {
    let is_ws = |c: char| c.is_whitespace() || ('\x1c'..='\x1f').contains(&c);
    s.starts_with(is_ws) || s.ends_with(is_ws)
}

fn bounded_str_ok(v: &str, max_len: usize) -> bool {
    !v.is_empty() && !not_stripped(v) && char_len(v) <= max_len && !has_control_chars(v)
}

/// Python `_req_str`.
pub(crate) fn req_str(
    map: &Obj,
    key: &str,
    max_len: usize,
    disallow_leading_dash: bool,
) -> Result<String, ManifestError> {
    match map.get(key) {
        Some(Value::String(v)) if bounded_str_ok(v, max_len) => {
            if disallow_leading_dash && v.starts_with('-') {
                return Err(err(format!("{key} must not start with '-'")));
            }
            Ok(v.clone())
        }
        _ => Err(err(format!(
            "{key} must be a non-empty bounded string without control characters"
        ))),
    }
}

/// Python `_opt_str`.
pub(crate) fn opt_str(
    map: &Obj,
    key: &str,
    max_len: usize,
    disallow_leading_dash: bool,
) -> Result<Option<String>, ManifestError> {
    match map.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(_) => req_str(map, key, max_len, disallow_leading_dash).map(Some),
    }
}

/// Python `_reject_unknown_keys` (sorted unknown keys in the message).
pub(crate) fn reject_unknown_keys(
    map: &Obj,
    allowed: &[&str],
    label: &str,
) -> Result<(), ManifestError> {
    let unknown: BTreeSet<&str> = map
        .keys()
        .map(String::as_str)
        .filter(|k| !allowed.contains(k))
        .collect();
    if unknown.is_empty() {
        Ok(())
    } else {
        Err(err(format!(
            "{label} contains unknown key(s): {}",
            unknown.into_iter().collect::<Vec<_>>().join(", ")
        )))
    }
}

/// Python `_closed_object`.
pub(crate) fn closed_object<'a>(
    raw: Option<&'a Value>,
    label: &str,
    keys: &[&str],
) -> Result<&'a Obj, ManifestError> {
    match raw {
        Some(Value::Object(m)) => {
            reject_unknown_keys(m, keys, label)?;
            Ok(m)
        }
        _ => Err(err(format!("{label} must be an object"))),
    }
}

/// Python `type(v) is int` → value.
pub(crate) fn as_int(v: &Value) -> Option<i64> {
    match v {
        Value::Number(n) if n.is_i64() || n.is_u64() => Some(n.as_i64().unwrap_or(i64::MAX)),
        _ => None,
    }
}

/// Python `type(v) in (int, float)` → value as f64.
pub(crate) fn as_number(v: &Value) -> Option<f64> {
    match v {
        Value::Number(n) => n.as_f64(),
        _ => None,
    }
}

/// Python `_int_bound` (incremental-key flavoured message).
pub(crate) fn int_bound(
    raw: &Obj,
    key: &str,
    default: i64,
    lo: i64,
    hi: i64,
    name: &str,
) -> Result<i64, ManifestError> {
    let val = match raw.get(key) {
        None => Some(default),
        Some(v) => as_int(v),
    };
    match val {
        Some(v) if (lo..=hi).contains(&v) => Ok(v),
        _ => Err(err(format!(
            "connector {} incremental.{key} must be an integer in [{lo}, {hi}]",
            py_repr(name)
        ))),
    }
}

/// Python `_bool_field` (default `False`).
pub(crate) fn bool_field(raw: &Obj, key: &str, label: &str) -> Result<bool, ManifestError> {
    match raw.get(key) {
        None => Ok(false),
        Some(Value::Bool(b)) => Ok(*b),
        Some(_) => Err(err(format!("{label}.{key} must be boolean"))),
    }
}

/// Python `_incremental_fields`: `None` → `{}`, must be an object, `lookback_days` in [0, 90].
pub(crate) fn incremental_fields(
    raw: Option<&Value>,
    name: &str,
) -> Result<(Obj, i64), ManifestError> {
    let obj = match raw {
        None | Some(Value::Null) => Obj::new(),
        Some(Value::Object(m)) => m.clone(),
        Some(_) => {
            return Err(err(format!(
                "connector {} incremental must be an object",
                py_repr(name)
            )));
        }
    };
    let lookback = int_bound(&obj, "lookback_days", 7, 0, 90, name)?;
    Ok((obj, lookback))
}

/// Python `datetime.fromisoformat` (3.11+) for the forms archway manifests use: date
/// `YYYY-MM-DD` / `YYYYMMDD`, any single separator, time `HH[:MM[:SS[.f]]]` or
/// `HHMM[SS[.f]]`, and offset `Z` / `±HH[:MM[:SS[.f]]]` / `±HHMM[SS]`.
/// Returns the naive local time and optional offset (seconds east of UTC).
pub(crate) fn parse_py_isoformat(s: &str) -> Option<(NaiveDateTime, Option<i32>)> {
    let chars: Vec<char> = s.chars().collect();
    let digits = |from: usize, n: usize| -> Option<u32> {
        if from + n > chars.len() || !chars[from..from + n].iter().all(|c| c.is_ascii_digit()) {
            return None;
        }
        chars[from..from + n]
            .iter()
            .collect::<String>()
            .parse()
            .ok()
    };
    let (date, mut pos) = if chars.len() >= 10 && chars[4] == '-' && chars[7] == '-' {
        (
            NaiveDate::from_ymd_opt(digits(0, 4)? as i32, digits(5, 2)?, digits(8, 2)?)?,
            10,
        )
    } else {
        (
            NaiveDate::from_ymd_opt(digits(0, 4)? as i32, digits(4, 2)?, digits(6, 2)?)?,
            8,
        )
    };
    if pos == chars.len() {
        return Some((date.and_hms_opt(0, 0, 0)?, None));
    }
    pos += 1; // any single separator character
    let tz_start = chars[pos..]
        .iter()
        .position(|c| matches!(c, '+' | '-' | 'Z'))
        .map(|i| i + pos);
    let time_end = tz_start.unwrap_or(chars.len());
    let time: String = chars[pos..time_end].iter().collect();
    let parse_hms = |t: &str| -> Option<(u32, u32, u32, u32)> {
        let (main, frac) = match t.find(['.', ',']) {
            Some(i) => (&t[..i], Some(&t[i + 1..])),
            None => (t, None),
        };
        let nums: Vec<u32> = if main.contains(':') {
            let parts: Vec<&str> = main.split(':').collect();
            if parts
                .iter()
                .any(|p| p.len() != 2 || !p.bytes().all(|b| b.is_ascii_digit()))
            {
                return None;
            }
            parts
                .iter()
                .map(|p| p.parse().ok())
                .collect::<Option<Vec<_>>>()?
        } else {
            if main.len() % 2 != 0 || main.is_empty() || !main.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            (0..main.len() / 2)
                .map(|i| main[i * 2..i * 2 + 2].parse().ok())
                .collect::<Option<Vec<_>>>()?
        };
        if nums.is_empty() || nums.len() > 3 {
            return None;
        }
        let micros = match frac {
            None => 0,
            Some(f) => {
                if f.is_empty() || !f.bytes().all(|b| b.is_ascii_digit()) || nums.len() != 3 {
                    return None;
                }
                let six: String = f.chars().chain(std::iter::repeat('0')).take(6).collect();
                six.parse().ok()?
            }
        };
        Some((
            nums[0],
            *nums.get(1).unwrap_or(&0),
            *nums.get(2).unwrap_or(&0),
            micros,
        ))
    };
    let (h, m, sec, micros) = parse_hms(&time)?;
    let naive = date.and_time(NaiveTime::from_hms_micro_opt(h, m, sec, micros)?);
    let offset = match tz_start {
        None => None,
        Some(i) if chars[i] == 'Z' => {
            if i + 1 != chars.len() {
                return None;
            }
            Some(0)
        }
        Some(i) => {
            let sign = if chars[i] == '-' { -1 } else { 1 };
            let tz: String = chars[i + 1..].iter().collect();
            let (th, tm, ts, _micro) = parse_hms(&tz)?;
            if th > 23 || tm > 59 || ts > 59 {
                return None;
            }
            let total = Duration::hours(th.into())
                + Duration::minutes(tm.into())
                + Duration::seconds(ts.into());
            Some(sign * total.num_seconds() as i32)
        }
    };
    Some((naive, offset))
}

/// Parse a validated aware ISO timestamp into a fixed-offset datetime.
pub(crate) fn parse_aware(s: &str) -> Option<DateTime<FixedOffset>> {
    let (naive, offset) = parse_py_isoformat(&s.replace('Z', "+00:00"))?;
    let off = FixedOffset::east_opt(offset?)?;
    naive.and_local_timezone(off).single()
}

/// Python `_validate_iso_timestamp`.
pub(crate) fn validate_iso_timestamp(
    label: &str,
    raw: Option<&Value>,
) -> Result<String, ManifestError> {
    let s = match raw {
        Some(Value::String(s)) if bounded_str_ok(s, 64) && !s.starts_with('-') => s,
        _ => {
            return Err(err(format!(
                "{label} must be a valid ISO-8601 timestamp string"
            )));
        }
    };
    match parse_py_isoformat(&s.replace('Z', "+00:00")) {
        None => Err(err(format!("{label} is not a valid ISO-8601 timestamp"))),
        Some((_, None)) => Err(err(format!(
            "{label} must include an explicit timezone offset or 'Z'"
        ))),
        Some((_, Some(_))) => Ok(s.clone()),
    }
}

/// Python `_validate_iso_date`.
pub(crate) fn validate_iso_date(
    label: &str,
    raw: Option<&Value>,
) -> Result<NaiveDate, ManifestError> {
    let s = match raw {
        Some(Value::String(s)) if ISO_DATE_RE.is_match(s) => s,
        _ => return Err(err(format!("{label} must be YYYY-MM-DD"))),
    };
    let parsed = NaiveDate::parse_from_str(s, "%Y-%m-%d")
        .map_err(|_| err(format!("{label} is not a valid calendar date")))?;
    if parsed.format("%Y-%m-%d").to_string() != *s {
        return Err(err(format!("{label} must be canonical YYYY-MM-DD")));
    }
    Ok(parsed)
}

/// Python `archway_data_runtime.binding.duckdb_catalog_name`.
pub(crate) fn duckdb_catalog_name(filename: &str) -> String {
    let name = Path::new(filename)
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    if name.is_empty() {
        return String::new();
    }
    let base = name
        .split('?')
        .find(|p| !p.is_empty())
        .unwrap_or(&name)
        .to_string();
    let trimmed = base.trim_start_matches('.');
    let mut catalog = if trimmed.is_empty() {
        base.clone()
    } else {
        trimmed.split('.').next().unwrap_or("").to_string()
    };
    if ["main", "temp", "system"].contains(&catalog.as_str()) {
        catalog.push_str("_db");
    }
    catalog
}

static DLT_NON_ALNUM: LazyLock<Regex> = LazyLock::new(|| re(r"[^a-zA-Z\d_]+"));
static DLT_SNAKE_1: LazyLock<Regex> = LazyLock::new(|| re(r"([^_])([A-Z][a-z]+)"));
static DLT_SNAKE_2: LazyLock<Regex> = LazyLock::new(|| re(r"([a-z0-9])([A-Z])"));
static DLT_LEADING_DIGIT: LazyLock<Regex> = LazyLock::new(|| re(r"^\d"));
static DLT_MULTI_UNDERSCORE: LazyLock<Regex> = LazyLock::new(|| re(r"_+"));

/// Python `binding._normalize_dlt_dataset_name` (dlt snake_case normalization).
pub(crate) fn normalize_dlt_dataset_name(identifier: &str) -> String {
    let translated: String = identifier
        .trim()
        .chars()
        .map(|c| match c {
            '+' | '*' => 'x',
            '-' => '_',
            '@' => 'a',
            '|' => 'l',
            other => other,
        })
        .collect();
    let v = DLT_NON_ALNUM.replace_all(&translated, "_");
    let v = DLT_SNAKE_1.replace_all(&v, "${1}_${2}");
    let mut v = DLT_SNAKE_2.replace_all(&v, "${1}_${2}").to_lowercase();
    if DLT_LEADING_DIGIT.is_match(&v) {
        v.insert(0, '_');
    }
    let stripped = v.trim_end_matches('_');
    let pad = v.len() - stripped.len();
    let padded = format!("{stripped}{}", "x".repeat(pad));
    DLT_MULTI_UNDERSCORE.replace_all(&padded, "_").into_owned()
}

/// Python `binding.duckdb_catalog_collides_with_dataset`.
pub(crate) fn duckdb_catalog_collides_with_dataset(filename: &str, dataset_name: &str) -> bool {
    if dataset_name.trim().is_empty() {
        return false;
    }
    let raw = dataset_name.trim();
    let raw_folded = raw.to_lowercase();
    let norm_folded = normalize_dlt_dataset_name(raw).to_lowercase();
    let staging = normalize_dlt_dataset_name(&format!("{raw}_staging")).to_lowercase();
    let candidates = [
        dataset_name.to_lowercase(),
        raw_folded.clone(),
        norm_folded.clone(),
        format!("{raw_folded}_staging"),
        format!("{norm_folded}_staging"),
        staging,
    ];
    if candidates.iter().any(|c| c == "temp" || c == "system") {
        return true;
    }
    let catalog = duckdb_catalog_name(filename).to_lowercase();
    !catalog.is_empty() && candidates.contains(&catalog)
}

/// Python `_validate_db_filename`.
pub(crate) fn validate_db_filename(
    label: &str,
    value: Option<&Value>,
    dataset_name: Option<&str>,
) -> Result<String, ManifestError> {
    let v = match value {
        Some(Value::String(v)) if bounded_str_ok(v, 128) => v,
        _ => return Err(err(format!("{label} must be a bounded filename"))),
    };
    if !DB_FILENAME_RE.is_match(v) {
        return Err(err(format!(
            "{label} must be a simple single-dot .duckdb filename (no path separators or extra dots)"
        )));
    }
    let stem = v[..v.len() - 7].to_lowercase();
    if RESERVED_DB_STEMS.contains(&stem.as_str()) {
        return Err(err(format!(
            "{label} uses reserved DuckDB catalog stem {}",
            py_repr(&stem)
        )));
    }
    if let Some(ds) = dataset_name
        && duckdb_catalog_collides_with_dataset(v, ds)
    {
        return Err(err(format!(
            "{label} catalog name collides with dataset_name {} or its staging schema",
            py_repr(ds)
        )));
    }
    Ok(v.clone())
}

/// Python `_validate_env_var_name`.
pub(crate) fn validate_env_var_name(
    var: Option<&Value>,
    label: &str,
) -> Result<String, ManifestError> {
    let s = match var {
        Some(Value::String(s)) if archway_data_core::is_valid_env_var_name(s) => s,
        other => {
            return Err(err(format!(
                "{label} contains invalid environment variable name: {}",
                py_repr_value(other)
            )));
        }
    };
    if archway_data_core::is_forbidden_env_var(s) {
        return Err(err(format!(
            "{label} contains forbidden/unsafe environment variable: {}",
            py_repr(s)
        )));
    }
    Ok(s.clone())
}

fn normalize_path(p: &Path) -> PathBuf {
    p.components().collect()
}

/// Python `_validate_local_dir_path`: absolute local directory path, not a URI, not a
/// symlink, not an existing non-directory; returned resolved (`Path.resolve()`).
pub(crate) fn validate_local_dir_path(
    label: &str,
    raw: Option<&Value>,
) -> Result<PathBuf, ManifestError> {
    let s = match raw {
        Some(Value::String(s)) if !s.is_empty() && !not_stripped(s) && !has_control_chars(s) => s,
        _ => {
            return Err(err(format!(
                "{label} must be a non-empty local directory path"
            )));
        }
    };
    let lowered = s.to_lowercase();
    if s.contains("://")
        || FORBIDDEN_PATH_PREFIXES
            .iter()
            .any(|p| lowered.starts_with(p))
    {
        return Err(err(format!(
            "{label} must be a local filesystem directory path, not a URI"
        )));
    }
    let p = normalize_path(&expand_user(s));
    if !p.is_absolute() {
        return Err(err(format!("{label} must be an absolute path")));
    }
    match std::fs::symlink_metadata(&p) {
        Ok(meta) if meta.file_type().is_symlink() => {
            return Err(err(format!("{label} must not be a symlink")));
        }
        Ok(meta) if !meta.is_dir() => {
            return Err(err(format!(
                "{label} must not point to an existing non-directory file"
            )));
        }
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(_) => return Err(err(format!("{label} cannot be inspected safely"))),
    }
    Ok(resolve_lenient(&p))
}

/// Python `_validate_executable_path`: absolute, existing, non-directory, `X_OK`.
pub(crate) fn validate_executable_path(
    label: &str,
    raw: Option<&Value>,
) -> Result<PathBuf, ManifestError> {
    let s = match raw {
        Some(Value::String(s)) if !s.is_empty() && !not_stripped(s) && !has_control_chars(s) => s,
        _ => return Err(err(format!("{label} must be an absolute executable path"))),
    };
    let p = normalize_path(&expand_user(s));
    if !p.is_absolute() {
        return Err(err(format!("{label} must be an absolute path")));
    }
    let ok =
        p.exists() && !p.is_dir() && rustix::fs::access(&p, rustix::fs::Access::EXEC_OK).is_ok();
    if !ok {
        return Err(err(format!(
            "{label} must point to an existing executable file"
        )));
    }
    Ok(p)
}

/// ASCII Python `str.isidentifier()` for one dotted-module component.
pub(crate) fn is_ascii_identifier(s: &str) -> bool {
    let b = s.as_bytes();
    !b.is_empty()
        && (b[0].is_ascii_alphabetic() || b[0] == b'_')
        && b.iter().all(|c| c.is_ascii_alphanumeric() || *c == b'_')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn isoformat_parser_matches_python_forms() {
        for ok in [
            "2024-01-01T00:00:00+00:00",
            "2024-01-01 00:00:00+00:00",
            "2024-01-01X00:00+00:00",
            "20240101T000000+0000",
            "2024-01-01T00:00:00.1234567+00:00",
            "2024-01-01T00+01",
            "2024-01-01T00:00:00,5+00:00",
            "2024-01-01T00:00:00Z",
        ] {
            let (_, off) =
                parse_py_isoformat(&ok.replace('Z', "+00:00")).unwrap_or_else(|| panic!("{ok}"));
            assert!(off.is_some(), "{ok}");
        }
        assert!(parse_py_isoformat("2024-01-01T24:00:00+00:00").is_none());
        assert!(parse_py_isoformat("2024-02-30T00:00:00+00:00").is_none());
        assert_eq!(parse_py_isoformat("2024-01-01T00:00:00").unwrap().1, None);
        assert_eq!(
            parse_py_isoformat("2024-01-01T00:00-05:30").unwrap().1,
            Some(-19800)
        );
    }

    #[test]
    fn dlt_normalization_matches_python() {
        assert_eq!(normalize_dlt_dataset_name("src_shopify"), "src_shopify");
        assert_eq!(normalize_dlt_dataset_name("SrcShopify"), "src_shopify");
        assert_eq!(normalize_dlt_dataset_name("a__b_"), "a_bx");
        assert_eq!(normalize_dlt_dataset_name("9lives"), "_9lives");
        assert!(duckdb_catalog_collides_with_dataset(
            "src_shopify.duckdb",
            "src_shopify"
        ));
        assert!(duckdb_catalog_collides_with_dataset(
            "src_shopify_staging.duckdb",
            "src_shopify"
        ));
        assert!(!duckdb_catalog_collides_with_dataset(
            "shopify_raw.duckdb",
            "src_shopify"
        ));
        assert!(duckdb_catalog_collides_with_dataset("x.duckdb", "temp"));
        assert_eq!(duckdb_catalog_name("main.duckdb"), "main_db");
    }
}
