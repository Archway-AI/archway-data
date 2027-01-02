use crate::{RestError, RestStreamSpec, Result, TimezoneMismatchPolicy};
use serde::Serialize;

/// The half-open local report days `[window_start, window_end)` a `replace_window` stream
/// replaced, and the time zone they were computed in.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ReplaceWindowReceipt {
    pub configured_timezone: String,
    pub discovered_timezone: Option<String>,
    pub mismatch_detected: bool,
    pub policy: TimezoneMismatchPolicy,
    pub effective_timezone: String,
    #[serde(serialize_with = "display")]
    pub window_start: chrono::NaiveDate,
    #[serde(serialize_with = "display")]
    pub window_end: chrono::NaiveDate,
    pub include_today: bool,
    /// Legacy field for the requested Google Ads customer.
    pub discovered_account_timezone: Option<String>,
    /// Legacy alias for `mismatch_detected`.
    pub timezone_mismatch: bool,
}

fn display<S: serde::Serializer>(
    date: &chrono::NaiveDate,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    serializer.collect_str(date)
}

/// Whether two zones keep the same UTC offset for every hour of the 400 days around `now`.
fn same_offsets(a: &str, b: &str, now: chrono::DateTime<chrono::Utc>) -> bool {
    use chrono::{Offset, TimeZone};
    let (Ok(a), Ok(b)) = (
        archway_data_core::parse_iana_timezone(a),
        archway_data_core::parse_iana_timezone(b),
    ) else {
        return false;
    };
    (-400 * 24..=400 * 24).all(|hour| {
        let at = (now + chrono::Duration::hours(hour)).naive_utc();
        a.offset_from_utc_datetime(&at).fix() == b.offset_from_utc_datetime(&at).fix()
    })
}

impl ReplaceWindowReceipt {
    /// The window `stream` replaces as of `now`, before any account time zone is
    /// discovered. `None` when the stream has no `replace_window`.
    pub fn at(stream: &RestStreamSpec, now: chrono::DateTime<chrono::Utc>) -> Result<Option<Self>> {
        Self::resolve(stream, now, None)
    }

    pub(crate) fn resolve(
        stream: &RestStreamSpec,
        now: chrono::DateTime<chrono::Utc>,
        discovered: Option<String>,
    ) -> Result<Option<Self>> {
        let Some(window) = &stream.replace_window else {
            return Ok(None);
        };
        let configured = stream.window_timezone(window)?.unwrap_or("UTC");
        let policy = window.timezone_mismatch_policy;
        let mut effective = configured;
        let mut mismatch_detected = false;
        if let Some(zone) = discovered.as_deref() {
            archway_data_core::parse_iana_timezone(zone)
                .map_err(|_| RestError::Response("invalid provider timezone"))?;
            mismatch_detected = configured != zone && !same_offsets(configured, zone, now);
            match policy {
                TimezoneMismatchPolicy::FailClosed if mismatch_detected => {
                    return Err(RestError::Invalid(
                        "replace_window timezone differs from provider timezone",
                    ));
                }
                TimezoneMismatchPolicy::UseDiscovered => effective = zone,
                _ => {}
            }
        }
        let (window_start, window_end) = window.date_range_in(now, Some(effective))?;
        Ok(Some(Self {
            configured_timezone: configured.to_owned(),
            effective_timezone: effective.to_owned(),
            discovered_account_timezone: stream.ads_report_customer().and(discovered.clone()),
            discovered_timezone: discovered,
            policy,
            mismatch_detected,
            timezone_mismatch: mismatch_detected,
            window_start,
            window_end,
            include_today: window.include_today,
        }))
    }

    pub(super) fn warning(&self) -> Option<String> {
        (self.mismatch_detected && self.policy == TimezoneMismatchPolicy::WarnOnly).then(|| {
            format!(
                "replace_window uses {} calendar days but the provider reports {}",
                self.configured_timezone,
                self.discovered_timezone.as_deref().unwrap_or_default()
            )
        })
    }
}

pub(crate) fn account_zone(
    conn: &duckdb::Connection,
    dataset: &str,
    customer: &str,
) -> Result<Option<String>> {
    use duckdb::OptionalExt;
    let has_columns: bool = conn.query_row(
        "SELECT count(*) = 2 FROM information_schema.columns
         WHERE table_catalog = current_database() AND table_schema = ?
           AND table_name = 'accounts' AND column_name IN ('id','time_zone')",
        [dataset],
        |r| r.get(0),
    )?;
    if !has_columns {
        return Ok(None);
    }
    let schema = crate::loader::schema(conn, dataset)?;
    Ok(conn
        .query_row(
            &format!(
                "SELECT trim(time_zone) FROM {schema}.accounts WHERE id = CAST(? AS BIGINT)
          AND nullif(trim(time_zone), '') IS NOT NULL"
            ),
            [customer],
            |r| r.get(0),
        )
        .optional()?)
}
