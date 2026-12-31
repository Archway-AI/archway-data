//! 5-field Vixie cron evaluator in IANA timezones (parity with Python `archway_sync.cron`).
//!
//! * DOM/DOW: when either field is a star-wildcard (`*` or `*/n`) both must match;
//!   otherwise either may match.
//! * DST fall-back: the repeated (second, `fold == 1`) local hour never fires twice.
//! * DST spring-forward: non-existent local wall times are skipped.

use std::collections::BTreeSet;

use chrono::{
    DateTime, Datelike, Duration, LocalResult, NaiveDate, NaiveDateTime, Offset, TimeZone,
    Timelike, Utc,
};
use chrono_tz::Tz;
use sha2::{Digest, Sha256};

use crate::error::CoreError;

const MAX_SEARCH_DAYS: i64 = 366 * 4 + 2;
const MAX_MONTH_DAYS: [u32; 13] = [0, 31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];

/// A parsed, validated cron expression.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CronSchedule {
    /// Normalized expression (fields joined by single spaces).
    pub expression: String,
    /// Matching minutes (0-59).
    pub minutes: BTreeSet<u32>,
    /// Matching hours (0-23).
    pub hours: BTreeSet<u32>,
    /// Matching days of month (1-31).
    pub days_of_month: BTreeSet<u32>,
    /// Matching months (1-12).
    pub months: BTreeSet<u32>,
    /// Matching days of week (0=Sunday .. 6=Saturday; 7 maps to 0).
    pub days_of_week: BTreeSet<u32>,
    /// DOM field was `*` or `*/n`.
    pub dom_wildcard: bool,
    /// DOW field was `*` or `*/n`.
    pub dow_wildcard: bool,
}

fn cron_err(msg: impl Into<String>) -> CoreError {
    CoreError::Cron(msg.into())
}

fn is_digits(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit())
}

fn parse_num(s: &str) -> u64 {
    s.parse::<u64>().unwrap_or(u64::MAX)
}

fn parse_field(
    token: &str,
    min: u32,
    max: u32,
    map_seven_to_zero: bool,
) -> Result<(BTreeSet<u32>, bool), CoreError> {
    if token.is_empty()
        || !token
            .bytes()
            .all(|b| b.is_ascii_digit() || b"*,/-".contains(&b))
    {
        return Err(cron_err(format!("invalid cron field token: {token:?}")));
    }
    let map = |n: u32| if map_seven_to_zero && n == 7 { 0 } else { n };
    if token == "*" {
        return Ok(((min..=max).map(map).collect(), true));
    }
    let parts: Vec<&str> = token.split(',').collect();
    let is_star = parts.len() == 1 && parts[0].starts_with("*/");
    let mut result = BTreeSet::new();
    for part in &parts {
        if part.is_empty() {
            return Err(cron_err(format!(
                "empty list element in cron field: {token:?}"
            )));
        }
        let (base, step) = if part.contains('/') {
            let pieces: Vec<&str> = part.split('/').collect();
            if pieces.len() != 2 || !is_digits(pieces[1]) {
                return Err(cron_err(format!("invalid cron step syntax: {part:?}")));
            }
            let step = parse_num(pieces[1]);
            if step == 0 {
                return Err(cron_err(format!("cron step must be positive: {part:?}")));
            }
            (pieces[0], step)
        } else {
            (*part, 1)
        };
        let (lo, hi) = if base == "*" {
            (u64::from(min), u64::from(max))
        } else if base.contains('-') {
            let bounds: Vec<&str> = base.split('-').collect();
            if bounds.len() != 2 || !is_digits(bounds[0]) || !is_digits(bounds[1]) {
                return Err(cron_err(format!("invalid cron range: {part:?}")));
            }
            let (lo, hi) = (parse_num(bounds[0]), parse_num(bounds[1]));
            if lo > hi || lo < u64::from(min) || hi > u64::from(max) {
                return Err(cron_err(format!(
                    "cron range out of bounds [{min}..{max}]: {part:?}"
                )));
            }
            (lo, hi)
        } else if is_digits(base) {
            let val = parse_num(base);
            if val < u64::from(min) || val > u64::from(max) {
                return Err(cron_err(format!(
                    "cron value out of bounds [{min}..{max}]: {part:?}"
                )));
            }
            if part.contains('/') {
                (val, u64::from(max))
            } else {
                (val, val)
            }
        } else {
            return Err(cron_err(format!("invalid cron component: {part:?}")));
        };
        let mut n = lo;
        while n <= hi {
            result.insert(map(n as u32));
            n = match n.checked_add(step) {
                Some(next) => next,
                None => break,
            };
        }
    }
    if result.is_empty() {
        return Err(cron_err(format!("cron field matched no values: {token:?}")));
    }
    Ok((result, is_star))
}

/// Parse and validate a standard 5-field cron expression (`minute hour dom month dow`).
pub fn parse_cron_expression(expression: &str) -> Result<CronSchedule, CoreError> {
    if !expression.is_ascii() || expression.chars().count() > 128 {
        return Err(cron_err("cron expression must be a bounded ASCII string"));
    }
    // Python str.split() whitespace for ASCII input (includes \x0b and \x1c-\x1f).
    let fields: Vec<&str> = expression
        .split(|c: char| {
            matches!(
                c,
                ' ' | '\t' | '\n' | '\r' | '\x0b' | '\x0c' | '\x1c'..='\x1f'
            )
        })
        .filter(|f| !f.is_empty())
        .collect();
    if fields.len() != 5 {
        return Err(cron_err(
            "cron expression must have exactly 5 whitespace-separated fields",
        ));
    }
    let (minutes, _) = parse_field(fields[0], 0, 59, false)?;
    let (hours, _) = parse_field(fields[1], 0, 23, false)?;
    let (dom, dom_wild) = parse_field(fields[2], 1, 31, false)?;
    let (months, _) = parse_field(fields[3], 1, 12, false)?;
    let (dow, dow_wild) = parse_field(fields[4], 0, 7, true)?;
    if (dom_wild || dow_wild)
        && !months
            .iter()
            .any(|m| dom.iter().any(|d| *d <= MAX_MONTH_DAYS[*m as usize]))
    {
        return Err(cron_err(format!(
            "cron expression {expression:?} specifies an impossible calendar date"
        )));
    }
    Ok(CronSchedule {
        expression: fields.join(" "),
        minutes,
        hours,
        days_of_month: dom,
        months,
        days_of_week: dow,
        dom_wildcard: dom_wild,
        dow_wildcard: dow_wild,
    })
}

/// Validate a cron expression and return its normalized spelling.
pub fn validate_cron_expression(expression: &str) -> Result<String, CoreError> {
    Ok(parse_cron_expression(expression)?.expression)
}

/// Validate an IANA timezone name (`^[A-Za-z0-9_/+:-]{1,64}$`, no `..`, no leading `/`,
/// trimmed, known to the tz database) and return the parsed zone.
pub fn parse_iana_timezone(tz_name: &str) -> Result<Tz, CoreError> {
    if tz_name.is_empty() || tz_name != tz_name.trim() {
        return Err(CoreError::Timezone(
            "timezone must be a non-empty IANA timezone name".into(),
        ));
    }
    let shape_ok = tz_name.len() <= 64
        && tz_name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_/+:-".contains(&b))
        && !tz_name.contains("..")
        && !tz_name.starts_with('/');
    if !shape_ok {
        return Err(CoreError::Timezone(format!(
            "invalid IANA timezone: {tz_name:?}"
        )));
    }
    tz_name
        .parse::<Tz>()
        .map_err(|_| CoreError::Timezone(format!("unknown IANA timezone: {tz_name:?}")))
}

/// Validate an IANA timezone name and return it unchanged.
pub fn validate_iana_timezone(tz_name: &str) -> Result<String, CoreError> {
    parse_iana_timezone(tz_name).map(|_| tz_name.to_string())
}

/// Python `datetime(..., tzinfo=ZoneInfo(...))` with `fold=0` converted to UTC: ambiguous
/// times take the earlier (pre-transition) offset; non-existent times use the offset in
/// effect before the gap.
fn localize_fold0(tz: &Tz, naive: NaiveDateTime) -> DateTime<Utc> {
    match tz.from_local_datetime(&naive) {
        LocalResult::Single(dt) => dt.with_timezone(&Utc),
        LocalResult::Ambiguous(earliest, _) => earliest.with_timezone(&Utc),
        LocalResult::None => {
            let before = naive.and_utc() - Duration::hours(24);
            let offset = tz.offset_from_utc_datetime(&before.naive_utc()).fix();
            (naive - Duration::seconds(i64::from(offset.local_minus_utc()))).and_utc()
        }
    }
}

fn is_fold1(tz: &Tz, candidate: &DateTime<Utc>, local: &NaiveDateTime) -> bool {
    matches!(tz.from_local_datetime(local), LocalResult::Ambiguous(_, latest) if latest.with_timezone(&Utc) == *candidate)
}

fn day_matches(s: &CronSchedule, date: NaiveDate) -> bool {
    let dom_ok = s.days_of_month.contains(&date.day());
    let dow_ok = s
        .days_of_week
        .contains(&date.weekday().num_days_from_sunday());
    if s.dom_wildcard || s.dow_wildcard {
        dom_ok && dow_ok
    } else {
        dom_ok || dow_ok
    }
}

/// The strictly-next UTC instant after `after_utc` matching `expr` evaluated in IANA
/// timezone `tz` (Python `next_run_after`). Errors when nothing matches within ~4 years.
pub fn next_cron_utc(
    expr: &str,
    tz: &str,
    after_utc: DateTime<Utc>,
) -> Result<DateTime<Utc>, CoreError> {
    let sched = parse_cron_expression(expr)?;
    let zone = parse_iana_timezone(tz)?;
    let base = after_utc
        .with_second(0)
        .and_then(|d| d.with_nanosecond(0))
        .unwrap_or(after_utc);
    let mut candidate = base + Duration::minutes(1);
    let deadline = candidate + Duration::days(MAX_SEARCH_DAYS);
    while candidate <= deadline {
        let local = candidate.with_timezone(&zone).naive_local();
        if is_fold1(&zone, &candidate, &local) {
            candidate += Duration::minutes(1);
            continue;
        }
        if !sched.months.contains(&local.month()) {
            let (y, m) = if local.month() == 12 {
                (local.year() + 1, 1)
            } else {
                (local.year(), local.month() + 1)
            };
            let first = NaiveDate::from_ymd_opt(y, m, 1)
                .and_then(|d| d.and_hms_opt(0, 0, 0))
                .ok_or_else(|| cron_err("calendar overflow"))?;
            candidate = (candidate + Duration::minutes(1)).max(localize_fold0(&zone, first));
            continue;
        }
        if !day_matches(&sched, local.date()) {
            let next_day = local
                .date()
                .succ_opt()
                .and_then(|d| d.and_hms_opt(0, 0, 0))
                .ok_or_else(|| cron_err("calendar overflow"))?;
            candidate = (candidate + Duration::minutes(1)).max(localize_fold0(&zone, next_day));
            continue;
        }
        if !sched.hours.contains(&local.hour()) {
            candidate += Duration::minutes(i64::from(60 - local.minute()));
            continue;
        }
        if sched.minutes.contains(&local.minute()) {
            return Ok(candidate);
        }
        candidate += Duration::minutes(1);
    }
    Err(cron_err(format!(
        "cron expression {expr:?} has no matching run within 4 years"
    )))
}

/// Deterministic bounded jitter in `[0, max_jitter]` (Python `compute_jitter_seconds`):
/// `int.from_bytes(sha256(f"{name}:{bucket}")[:4], "big") % (max_jitter + 1)`.
pub fn compute_jitter_seconds(connector_name: &str, bucket: i64, max_jitter: u32) -> u32 {
    if max_jitter == 0 {
        return 0;
    }
    let digest = Sha256::digest(format!("{connector_name}:{bucket}").as_bytes());
    let head = u32::from_be_bytes([digest[0], digest[1], digest[2], digest[3]]);
    (u64::from(head) % (u64::from(max_jitter) + 1)) as u32
}

#[cfg(test)]
mod tests {
    use super::*;

    fn utc(s: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc)
    }

    #[test]
    fn validates_expressions() {
        assert_eq!(
            validate_cron_expression("  15   * * * * ").unwrap(),
            "15 * * * *"
        );
        for bad in [
            "* * * *",
            "60 * * * *",
            "* 24 * * *",
            "* * 0 * *",
            "* * * 13 *",
            "* * * * 8",
            "*/0 * * * *",
            "a * * * *",
            "1,,2 * * * *",
            "5-1 * * * *",
            "0 0 31 2 *",
            "0 0 30 2 *",
            "1/2/3 * * * *",
            "* * * * * *",
        ] {
            assert!(validate_cron_expression(bad).is_err(), "{bad}");
        }
        // OR semantics: DOM 31 in February is fine when DOW is restricted.
        validate_cron_expression("0 0 31 2 1").unwrap();
        let s = parse_cron_expression("0 0 * * 7").unwrap();
        assert!(s.days_of_week.contains(&0));
        assert!(
            parse_cron_expression("*/15 * * * *")
                .unwrap()
                .minutes
                .contains(&45)
        );
        assert!(
            parse_cron_expression("5/20 * * * *")
                .unwrap()
                .minutes
                .contains(&45)
        );
    }

    #[test]
    fn timezones() {
        validate_iana_timezone("America/Los_Angeles").unwrap();
        validate_iana_timezone("UTC").unwrap();
        for bad in [
            "",
            " UTC",
            "Mars/Olympus",
            "../etc/passwd",
            "/UTC",
            "America/Los Angeles",
        ] {
            assert!(validate_iana_timezone(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn next_run_basic_and_strictly_after() {
        assert_eq!(
            next_cron_utc("15 * * * *", "UTC", utc("2026-01-01T00:15:00Z")).unwrap(),
            utc("2026-01-01T01:15:00Z")
        );
        assert_eq!(
            next_cron_utc("15 * * * *", "UTC", utc("2026-01-01T00:14:59Z")).unwrap(),
            utc("2026-01-01T00:15:00Z")
        );
        // Monday 08:30 LA (PST = UTC-8).
        assert_eq!(
            next_cron_utc(
                "30 8 * * 1",
                "America/Los_Angeles",
                utc("2026-01-01T00:00:00Z")
            )
            .unwrap(),
            utc("2026-01-05T16:30:00Z")
        );
        // Vixie OR: 13th or Friday.
        assert_eq!(
            next_cron_utc("0 0 13 * 5", "UTC", utc("2026-02-01T00:00:00Z")).unwrap(),
            utc("2026-02-06T00:00:00Z")
        );
        // Leap day.
        assert_eq!(
            next_cron_utc("0 0 29 2 *", "UTC", utc("2026-03-01T00:00:00Z")).unwrap(),
            utc("2028-02-29T00:00:00Z")
        );
    }

    #[test]
    fn dst_spring_forward_and_fall_back() {
        // 2026-03-08 02:30 does not exist in LA; next 02:30 is on 03-09 (PDT = UTC-7).
        assert_eq!(
            next_cron_utc(
                "30 2 * * *",
                "America/Los_Angeles",
                utc("2026-03-08T09:00:00Z")
            )
            .unwrap(),
            utc("2026-03-09T09:30:00Z")
        );
        // 2026-11-01 01:30 occurs twice in LA; fire only the first (PDT, 08:30Z).
        let first = next_cron_utc(
            "30 1 * * *",
            "America/Los_Angeles",
            utc("2026-11-01T07:00:00Z"),
        )
        .unwrap();
        assert_eq!(first, utc("2026-11-01T08:30:00Z"));
        let second = next_cron_utc("30 1 * * *", "America/Los_Angeles", first).unwrap();
        assert_eq!(second, utc("2026-11-02T09:30:00Z"));
    }

    #[test]
    fn jitter_is_deterministic_and_bounded() {
        assert_eq!(compute_jitter_seconds("a", 1, 0), 0);
        let j = compute_jitter_seconds("shopify_main", 42, 30);
        assert!(j <= 30);
        assert_eq!(j, compute_jitter_seconds("shopify_main", 42, 30));
    }
}
