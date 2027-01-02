//! Set-valued parity: money per `(period_key, currency)` bucket and exact entity-ID
//! coverage. Only counts and the largest bucket delta leave this module, never keys.
use std::collections::{BTreeMap, HashSet};

use duckdb::types::Value;
use serde::Serialize;

use super::ReferenceRows;
use super::values::{Delta, compare, integer, number, wide_number};

/// Why a result set cannot be compared. Each one fails the check closed.
pub(super) type Invalid = &'static str;

/// Bucket-level result of a `period_currency_money_parity` check.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct BucketSummary {
    pub local_bucket_count: usize,
    pub reference_bucket_count: usize,
    /// Buckets on both sides whose amounts differ by more than the tolerance.
    pub mismatched_bucket_count: usize,
    pub local_only_bucket_count: usize,
    pub reference_only_bucket_count: usize,
    /// Largest exact absolute difference among buckets present on both sides.
    pub max_abs_delta: String,
}

/// ID-set result of an `identity_coverage_parity` check.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct IdentitySummary {
    pub local_id_count: usize,
    pub reference_id_count: usize,
    pub local_only_count: usize,
    pub reference_only_count: usize,
}

fn text_key(value: &Value) -> Option<String> {
    match value {
        Value::Text(text) if !text.trim().is_empty() => Some(text.clone()),
        _ => None,
    }
}

fn period_key(value: &Value) -> Result<String, Invalid> {
    match value {
        Value::Null => Err("null_period"),
        Value::Date32(days) => chrono::NaiveDate::from_epoch_days(*days)
            .map(|date| date.to_string())
            .ok_or("invalid_period"),
        _ => text_key(value)
            .or_else(|| integer(value))
            .ok_or("invalid_period"),
    }
}

fn currency_key(value: &Value) -> Result<String, Invalid> {
    match value {
        Value::Null => Err("null_currency"),
        _ => text_key(value).ok_or("invalid_currency"),
    }
}

fn amount(value: &Value) -> Result<String, Invalid> {
    let text = match value {
        Value::Null => return Err("null_amount"),
        Value::Text(text) => text.trim().to_owned(),
        _ => number(value).ok_or("invalid_amount")?,
    };
    wide_number(&text).map_err(|_| "invalid_amount")?;
    Ok(text)
}

fn buckets(rows: &ReferenceRows) -> Result<BTreeMap<(String, String), String>, Invalid> {
    let mut out = BTreeMap::new();
    for row in rows {
        let [period, currency, value] = row.as_slice() else {
            return Err("invalid_shape");
        };
        let key = (period_key(period)?, currency_key(currency)?);
        if out.insert(key, amount(value)?).is_some() {
            return Err("duplicate_bucket");
        }
    }
    Ok(out)
}

/// Compare every bucket on either side. A bucket missing on one side always mismatches.
pub(super) fn period_currency_parity(
    local: &ReferenceRows,
    reference: &ReferenceRows,
    tolerance: &str,
) -> Result<(bool, BucketSummary), Invalid> {
    let (local, reference) = (buckets(local)?, buckets(reference)?);
    let mut summary = BucketSummary {
        local_bucket_count: local.len(),
        reference_bucket_count: reference.len(),
        mismatched_bucket_count: 0,
        local_only_bucket_count: 0,
        reference_only_bucket_count: reference.keys().filter(|k| !local.contains_key(*k)).count(),
        max_abs_delta: String::new(),
    };
    let mut max = Delta::zero();
    for (key, left) in &local {
        let Some(right) = reference.get(key) else {
            summary.local_only_bucket_count += 1;
            continue;
        };
        if !compare(left, right, tolerance, false).map_err(|_| "invalid_amount")? {
            summary.mismatched_bucket_count += 1;
        }
        max = max.max(Delta::between(left, right).map_err(|_| "invalid_amount")?);
    }
    summary.max_abs_delta = max.text();
    let ok = summary.mismatched_bucket_count == 0
        && summary.local_only_bucket_count == 0
        && summary.reference_only_bucket_count == 0;
    Ok((ok, summary))
}

fn identities(rows: &ReferenceRows) -> Result<HashSet<String>, Invalid> {
    let mut out = HashSet::with_capacity(rows.len());
    for row in rows {
        let [value] = row.as_slice() else {
            return Err("invalid_shape");
        };
        let id = match value {
            Value::Null => return Err("null_identity"),
            _ => text_key(value)
                .or_else(|| integer(value))
                .ok_or("invalid_identity")?,
        };
        if !out.insert(id) {
            return Err("duplicate_identity");
        }
    }
    Ok(out)
}

/// Exact symmetric ID-set equality: nothing only local, nothing only in the reference.
pub(super) fn identity_parity(
    local: &ReferenceRows,
    reference: &ReferenceRows,
) -> Result<(bool, IdentitySummary), Invalid> {
    let (local, reference) = (identities(local)?, identities(reference)?);
    let summary = IdentitySummary {
        local_id_count: local.len(),
        reference_id_count: reference.len(),
        local_only_count: local.difference(&reference).count(),
        reference_only_count: reference.difference(&local).count(),
    };
    let ok = summary.local_only_count == 0 && summary.reference_only_count == 0;
    Ok((ok, summary))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(s: &str) -> Value {
        Value::Text(s.into())
    }

    fn bucket(period: &str, currency: &str, amount: &str) -> Vec<Value> {
        vec![text(period), text(currency), text(amount)]
    }

    #[test]
    fn swapped_periods_and_currencies_mismatch_with_equal_totals() {
        let local = vec![
            bucket("2026-01", "USD", "100.00"),
            bucket("2026-02", "USD", "80.00"),
        ];
        let swapped = vec![
            bucket("2026-01", "USD", "80.00"),
            bucket("2026-02", "USD", "100.00"),
        ];
        let (ok, summary) = period_currency_parity(&local, &swapped, "0").unwrap();
        assert!(!ok);
        assert_eq!(summary.mismatched_bucket_count, 2);
        assert_eq!(summary.max_abs_delta, "20.00");
        let (ok, summary) = period_currency_parity(&local, &local, "0").unwrap();
        assert!(ok);
        assert_eq!(summary.max_abs_delta, "0.00");
    }

    #[test]
    fn a_bucket_on_one_side_only_mismatches_even_at_zero() {
        let local = vec![bucket("2026-01", "USD", "0")];
        let (ok, summary) = period_currency_parity(&local, &Vec::new(), "1000").unwrap();
        assert!(!ok);
        assert_eq!(summary.local_only_bucket_count, 1);
        let (ok, summary) = period_currency_parity(&Vec::new(), &local, "1000").unwrap();
        assert!(!ok);
        assert_eq!(summary.reference_only_bucket_count, 1);
    }

    #[test]
    fn null_duplicate_and_misshapen_buckets_fail_closed() {
        let good = bucket("2026-01", "USD", "1");
        let cases: [(Vec<Vec<Value>>, &str); 6] = [
            (
                vec![vec![Value::Null, text("USD"), text("1")]],
                "null_period",
            ),
            (
                vec![vec![text("2026-01"), Value::Null, text("1")]],
                "null_currency",
            ),
            (
                vec![vec![text("2026-01"), text("USD"), Value::Null]],
                "null_amount",
            ),
            (vec![good.clone(), good.clone()], "duplicate_bucket"),
            (vec![vec![text("2026-01"), text("1")]], "invalid_shape"),
            (vec![bucket("2026-01", "USD", "ten")], "invalid_amount"),
        ];
        for (rows, reason) in cases {
            assert_eq!(
                period_currency_parity(&rows, &vec![good.clone()], "0").unwrap_err(),
                reason
            );
            assert_eq!(
                period_currency_parity(&vec![good.clone()], &rows, "0").unwrap_err(),
                reason
            );
        }
    }

    #[test]
    fn substituted_ids_mismatch_and_integer_ids_match_their_text() {
        let ids = |v: &[i64]| {
            v.iter()
                .map(|i| vec![Value::BigInt(*i)])
                .collect::<Vec<_>>()
        };
        let (ok, summary) = identity_parity(&ids(&[1001, 1002]), &ids(&[1001, 9999])).unwrap();
        assert!(!ok);
        assert_eq!(
            (summary.local_only_count, summary.reference_only_count),
            (1, 1)
        );
        let as_text = vec![vec![text("1001")], vec![text("1002")]];
        assert!(identity_parity(&ids(&[1001, 1002]), &as_text).unwrap().0);
        assert_eq!(
            identity_parity(&ids(&[1, 1]), &ids(&[1])).unwrap_err(),
            "duplicate_identity"
        );
        assert_eq!(
            identity_parity(&vec![vec![Value::Null]], &ids(&[1])).unwrap_err(),
            "null_identity"
        );
    }
}
