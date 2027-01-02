//! Inspect the last committed Stripe snapshot before any stream can change it.
//! Only the request window widens. The saved high-water mark never moves backwards.

use chrono::{DateTime, SecondsFormat, Utc};
use duckdb::{Connection, params};
use serde::Serialize;

use crate::{
    CursorFormat, ErdBlueprint, PaginationSpec, RestError, RestSourceSpec, RestStreamSpec, Result,
    loader,
};

const BALANCE: &str = "balance_transactions";
const LAST_FLOOR: &str = "stripe:successful_sweep_floor";

#[derive(Debug, Serialize)]
pub struct StripeSweepFreshness {
    /// Unsettled objects observed before this run, across all three financial tables.
    pub unresolved_count: u64,
    pub oldest_unresolved_created_at_utc: Option<String>,
    pub unresolved_disputes: u64,
    pub oldest_unresolved_dispute_created_at_utc: Option<String>,
    pub unresolved_payouts: u64,
    pub oldest_unresolved_payout_created_at_utc: Option<String>,
    /// None for an unbounded first read.
    pub effective_sweep_floor_utc: Option<String>,
    pub auto_resweep_triggered: bool,
    pub last_successful_sweep_floor_utc: Option<String>,
    #[serde(skip)]
    lookback_seconds: u64,
}

pub(super) struct Plan {
    lookback_seconds: u64,
}

pub(super) fn plan(spec: &RestSourceSpec, backfill: bool) -> Option<Plan> {
    if backfill || spec.name != "stripe" {
        return None;
    }
    let stream = spec.streams.iter().find(|s| s.name == BALANCE)?;
    let inc = stream.incremental.as_ref()?;
    (matches!(stream.pagination, PaginationSpec::Stripe)
        && inc.cursor_format == CursorFormat::EpochSeconds
        && inc.cursor_param == "created[gte]"
        && inc.cursor_field == "created"
        && inc.initial_value.is_none())
    .then_some(Plan {
        lookback_seconds: inc.lookback_seconds,
    })
}

fn utc(seconds: i64) -> Result<String> {
    DateTime::<Utc>::from_timestamp(seconds, 0)
        .map(|time| time.to_rfc3339_opts(SecondsFormat::Secs, true))
        .ok_or(RestError::Response("invalid Stripe timestamp"))
}

impl Plan {
    pub(super) fn inspect(self, db: &Connection, dataset: &str) -> Result<StripeSweepFreshness> {
        let schema = loader::schema(db, dataset)?;
        let mut unresolved_count = 0;
        let mut oldest: Option<i64> = None;
        let mut disputes = (0, None);
        let mut payouts = (0, None);
        let mut oldest_pending_balance = None;
        for (table, query) in ErdBlueprint::stripe_unresolved_queries(&schema) {
            // Partial packs and interrupted first loads may have only one of the tables.
            if !loader::table_exists(db, dataset, table)? {
                continue;
            }
            // epoch(TIMESTAMPTZ) needs ICU. epoch_us works with external extensions disabled.
            let (count, epoch, pending): (u64, Option<i64>, Option<i64>) = db.query_row(
                &format!(
                    "SELECT unresolved_count, epoch_us(oldest_created_at) // 1000000, \
                     epoch_us(oldest_pending_created_at) // 1000000 FROM ({query})"
                ),
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )?;
            // Disputes and payouts are fetched in full, regardless of the balance cursor.
            match table {
                BALANCE => oldest_pending_balance = pending,
                "disputes" => disputes = (count, epoch),
                "payouts" => payouts = (count, epoch),
                _ => {}
            }
            unresolved_count += count;
            oldest = oldest.into_iter().chain(epoch).min();
        }
        let mut lookback_seconds = self.lookback_seconds;
        let floor = if let Some(saved) = loader::cursor(db, dataset, BALANCE)? {
            let newest = saved.parse::<i64>().map_err(|_| RestError::Database)?;
            if let Some(at) = oldest_pending_balance
                && at < newest
            {
                let cap = ErdBlueprint::MAX_BALANCE_LOOKBACK_DAYS * 86_400;
                lookback_seconds = lookback_seconds.max(newest.abs_diff(at).min(cap));
            }
            let start = newest
                .checked_sub_unsigned(lookback_seconds)
                .ok_or(RestError::Database)?;
            Some(utc(start)?)
        } else {
            None
        };
        Ok(StripeSweepFreshness {
            unresolved_count,
            oldest_unresolved_created_at_utc: oldest.map(utc).transpose()?,
            unresolved_disputes: disputes.0,
            oldest_unresolved_dispute_created_at_utc: disputes.1.map(utc).transpose()?,
            unresolved_payouts: payouts.0,
            oldest_unresolved_payout_created_at_utc: payouts.1.map(utc).transpose()?,
            effective_sweep_floor_utc: floor,
            auto_resweep_triggered: lookback_seconds > self.lookback_seconds,
            last_successful_sweep_floor_utc: loader::cursor(db, dataset, LAST_FLOOR)?
                .map(|value| {
                    let previous =
                        DateTime::parse_from_rfc3339(&value).map_err(|_| RestError::Database)?;
                    utc(previous.timestamp())
                })
                .transpose()?,
            lookback_seconds,
        })
    }
}

pub(super) fn adjusted(
    stream: &RestStreamSpec,
    sweep: Option<&StripeSweepFreshness>,
) -> Option<RestStreamSpec> {
    let sweep = sweep?;
    if stream.name != BALANCE || !sweep.auto_resweep_triggered {
        return None;
    }
    let mut adjusted = stream.clone();
    adjusted.incremental.as_mut()?.lookback_seconds = sweep.lookback_seconds;
    Some(adjusted)
}

impl StripeSweepFreshness {
    /// Commit with the cursor so an incomplete run cannot claim a successful sweep.
    pub(super) fn record_success(&mut self, db: &Connection, dataset: &str) -> Result<()> {
        let state = super::state_table(db, dataset)?;
        db.execute(
            &format!("INSERT OR REPLACE INTO {state} VALUES (?, ?, ?, NULL)"),
            params![
                LAST_FLOOR,
                self.effective_sweep_floor_utc,
                Utc::now().to_rfc3339()
            ],
        )?;
        self.last_successful_sweep_floor_utc
            .clone_from(&self.effective_sweep_floor_utc);
        Ok(())
    }
}
