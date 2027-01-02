//! Exact numeric handling for parity checks. Amounts are compared as decimals or,
//! beyond `rust_decimal`'s range, as scaled big integers. Floats never decide a result.
use duckdb::types::Value;
use num_bigint::BigInt;
use rust_decimal::Decimal;

use super::ReferenceRows;
use crate::EngineError;

pub(super) fn number(value: &Value) -> Option<String> {
    Some(match value {
        Value::TinyInt(v) => v.to_string(),
        Value::SmallInt(v) => v.to_string(),
        Value::Int(v) => v.to_string(),
        Value::BigInt(v) => v.to_string(),
        Value::HugeInt(v) => v.to_string(),
        Value::UTinyInt(v) => v.to_string(),
        Value::USmallInt(v) => v.to_string(),
        Value::UInt(v) => v.to_string(),
        Value::UBigInt(v) => v.to_string(),
        Value::UHugeInt(v) => v.to_string(),
        Value::Decimal(v) => v.to_string(),
        Value::Float(v) if v.is_finite() => f64::from(*v).to_string(),
        Value::Double(v) if v.is_finite() => v.to_string(),
        _ => return None,
    })
}

/// An integer of any width as text, for identity keys.
pub(super) fn integer(value: &Value) -> Option<String> {
    match value {
        Value::TinyInt(_)
        | Value::SmallInt(_)
        | Value::Int(_)
        | Value::BigInt(_)
        | Value::HugeInt(_)
        | Value::UTinyInt(_)
        | Value::USmallInt(_)
        | Value::UInt(_)
        | Value::UBigInt(_)
        | Value::UHugeInt(_) => number(value),
        _ => None,
    }
}

pub(super) fn scalar(rows: &ReferenceRows) -> Result<String, EngineError> {
    if let [row] = rows.as_slice()
        && let [value] = row.as_slice()
    {
        return match value {
            Value::Text(text) => Ok(text.trim().to_owned()),
            _ => number(value).ok_or(EngineError::InvalidInput),
        };
    }
    Err(EngineError::InvalidInput)
}

// DuckDB DECIMAL(38,s) exceeds rust_decimal's 96-bit coefficient. Compare
// scaled integers when either conversion or the subtraction would round.
pub(super) fn wide_number(text: &str) -> Result<(BigInt, i32), EngineError> {
    let invalid = || EngineError::InvalidInput;
    let (base, exponent) = match text.split_once(['e', 'E']) {
        Some((base, exp)) => (base, exp.parse::<i32>().map_err(|_| invalid())?),
        None => (text, 0),
    };
    let (whole, fraction) = base.split_once('.').unwrap_or((base, ""));
    if base.len() > 1024
        || exponent.unsigned_abs() > 1024
        || !fraction.bytes().all(|c| c.is_ascii_digit())
    {
        return Err(invalid());
    }
    let digits = format!("{whole}{fraction}");
    let value = digits.parse::<BigInt>().map_err(|_| invalid())?;
    Ok((value, fraction.len() as i32 - exponent))
}

fn pow10(n: i32) -> BigInt {
    BigInt::from(10).pow(n as u32)
}

pub(super) fn compare(
    left: &str,
    right: &str,
    tolerance: &str,
    counts: bool,
) -> Result<bool, EngineError> {
    let parse = Decimal::from_str_exact;
    if let (Ok(a), Ok(b), Ok(t)) = (parse(left), parse(right), parse(tolerance)) {
        if t < Decimal::ZERO
            || (counts
                && [a, b]
                    .iter()
                    .any(|v| *v < Decimal::ZERO || !v.fract().is_zero()))
        {
            return Err(EngineError::InvalidInput);
        }
        if let Some(diff) = a.checked_sub(b)
            && diff.scale() == a.scale().max(b.scale())
        {
            return Ok(diff.abs() <= t);
        }
    }
    let (a, b, t) = (
        wide_number(left)?,
        wide_number(right)?,
        wide_number(tolerance)?,
    );
    let scale = 0.max(a.1).max(b.1).max(t.1);
    let [a, b, t] = [a, b, t].map(|(v, s)| v * pow10(scale - s));
    if t < BigInt::ZERO
        || (counts
            && [&a, &b]
                .iter()
                .any(|&v| v < &BigInt::ZERO || v % pow10(scale) != BigInt::ZERO))
    {
        return Err(EngineError::InvalidInput);
    }
    Ok(if a >= b { a - b } else { b - a } <= t)
}

/// An exact non-negative difference `|left - right|` as a scaled integer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Delta {
    value: BigInt,
    scale: i32,
}

impl Delta {
    pub(super) fn zero() -> Self {
        Self {
            value: BigInt::ZERO,
            scale: 0,
        }
    }

    pub(super) fn between(left: &str, right: &str) -> Result<Self, EngineError> {
        let (a, sa) = wide_number(left)?;
        let (b, sb) = wide_number(right)?;
        let scale = 0.max(sa).max(sb);
        let (a, b) = (a * pow10(scale - sa), b * pow10(scale - sb));
        Ok(Self {
            value: if a >= b { a - b } else { b - a },
            scale,
        })
    }

    pub(super) fn max(self, other: Self) -> Self {
        let scale = self.scale.max(other.scale);
        let a = &self.value * pow10(scale - self.scale);
        let b = &other.value * pow10(scale - other.scale);
        // Equal values keep the wider scale, so `0.00` never collapses to `0`.
        if a > b || (a == b && self.scale >= other.scale) {
            self
        } else {
            other
        }
    }

    /// Plain decimal text, for example `20.00`.
    pub(super) fn text(&self) -> String {
        let digits = self.value.to_string();
        let scale = self.scale as usize;
        if scale == 0 {
            return digits;
        }
        let padded = format!("{digits:0>width$}", width = scale + 1);
        let (whole, fraction) = padded.split_at(padded.len() - scale);
        format!("{whole}.{fraction}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deltas_are_exact_and_keep_the_wider_scale() {
        assert_eq!(Delta::between("100.00", "80").unwrap().text(), "20.00");
        assert_eq!(Delta::between("0.05", "0.1").unwrap().text(), "0.05");
        assert_eq!(Delta::between("-3", "4").unwrap().text(), "7");
        let wide = "12345678901234567890123456789.123456";
        assert_eq!(Delta::between(wide, wide).unwrap().text(), "0.000000");
        let max = Delta::between("1.5", "1")
            .unwrap()
            .max(Delta::between("2", "0").unwrap());
        assert_eq!(max.text(), "2");
        assert_eq!(Delta::zero().text(), "0");
    }
}
