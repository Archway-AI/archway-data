//! Resumable chunked backfills. A `rest_source` backfill loads every unit of work (a
//! claimed chunk, or one sub-day interval of a bisected day) into a scratch copy of its
//! durable staging database and commits it there only once it loaded cleanly, marking
//! the chunk completed (or recording the sub-day interval) afterwards; a failed or
//! truncated unit is discarded. Production is replaced once, by the run that finishes the
//! whole planned range (no failed or pending chunk, gap-free coverage, promoted cursors),
//! so a failed, bounded (`max_chunks`), yielded or gapped run leaves it byte-for-byte
//! untouched while its completed chunks stay in the staging database for the finishing
//! run. A whole-day chunk that still
//! truncates is bisected into half-open UTC sub-day intervals
//! (`12h -> 6h -> 3h -> 1h -> 15m -> 1m`) inside the same run instead of failing, and
//! completed sub-day intervals persist across process restarts. Chunk completions are
//! bound to the source spec digest and account, so a changed spec or account never
//! inherits stale coverage.

use std::collections::VecDeque;
use std::time::Instant;

use archway_data_core::WorkerResult;
use archway_data_ledger::{BackfillCoverage, MetadataUpdate, plan_backfill_chunks};
use archway_data_manifest::{
    ConnectorKind, ConnectorSpec, InvocationParams, ensure_destination_enabled,
};
use archway_data_rest::BackfillInterval;
use chrono::{DateTime, NaiveDate, Utc};
use serde_json::{Value, json};

use super::{DB_WRITE_LOCK_TIMEOUT, Orchestrator, i64_of, ledger_err};
use crate::leases::LeaseWatch;
use crate::util::{CliError, round_to, scrub_tail};

/// Counters of one `rest_source` backfill run.
#[derive(Default)]
struct RestTotals {
    attempted: u32,
    completed: u32,
    failed: u32,
    split: u32,
    yielded: bool,
    error: Option<String>,
    engine: Option<Value>,
    native: Option<(u64, u64)>,
    /// The schema observation of the promoted (or refused) staging database.
    observation: Option<super::Observation>,
}

impl<'a> Orchestrator<'a> {
    pub(super) fn backfill_skip(
        connector: &ConnectorSpec,
        status: &str,
        key: &str,
        reason: &str,
    ) -> Value {
        let mut v =
            json!({"name": connector.name, "provider": connector.provider, "status": status});
        v[key] = json!(reason);
        v
    }

    /// Python `_backfill_one_connector`. `default_limit` caps chunks when neither the CLI
    /// nor the manifest sets one (the daemon uses it to keep ticks bounded).
    pub(super) fn backfill_one(
        &self,
        connector: &ConnectorSpec,
        max_chunks: Option<u32>,
        default_limit: Option<u32>,
        now: DateTime<Utc>,
        run_id: &str,
        lease: &LeaseWatch,
    ) -> Result<Value, CliError> {
        let t0 = Instant::now();
        let bf = &connector.backfill;
        let Some(start_date) = bf.start_date.filter(|_| bf.enabled) else {
            return Ok(Self::backfill_skip(
                connector,
                "skipped",
                "reason",
                "backfill_disabled",
            ));
        };
        if let Err(e) = ensure_destination_enabled(&connector.destination) {
            let meta = MetadataUpdate {
                connector_kind: Some(connector.kind.as_str().into()),
                destination_kind: Some(connector.destination.kind().into()),
                ..MetadataUpdate::default()
            };
            self.ledger
                .update_connector_metadata(&connector.name, &meta)
                .map_err(ledger_err)?;
            let mut v = Self::backfill_skip(connector, "failed", "error", e.diagnostic_code());
            v["diagnostic_code"] = json!(e.diagnostic_code());
            return Ok(v);
        }
        // Refuse a spec that cannot be backfilled by window before touching the ledger,
        // the raw database or the credentials.
        if connector.kind == ConnectorKind::RestSource
            && let Err(e) = self
                .specs
                .get(connector)
                .and_then(crate::native::validate_backfill_spec)
        {
            let err = scrub_tail(&format!("backfill_spec_invalid: {e}"), &self.secrets, 300);
            return Ok(Self::backfill_skip(connector, "failed", "error", &err));
        }
        let end_d = self
            .ledger
            .get_or_set_backfill_anchor(&connector.name, now.date_naive(), bf.end_date)
            .map_err(ledger_err)?;
        if start_date > end_d {
            return Ok(Self::backfill_skip(
                connector,
                "failed",
                "error",
                "backfill_start_after_end",
            ));
        }
        let limit = max_chunks.or(bf.max_chunks_per_tick).or(default_limit);
        let mut before = Some(self.snapshot(connector));
        let mut completed = 0u32;
        let mut deferred = 0u32;
        let mut failed = 0u32;
        let mut last_error: Option<String> = None;
        let state = self
            .ledger
            .get_connector_state(&connector.name)
            .map_err(ledger_err)?;
        let mut initialized = state.as_ref().is_some_and(|s| s.initialized);
        let mut history_cursor = state
            .as_ref()
            .and_then(|s| s.last_history_cursor_date.clone());
        let mut worker: Option<WorkerResult> = None;
        let mut engine: Option<Value> = None;
        let mut yielded = false;
        let mut attempted = 0u32;
        let mut split = 0u32;
        let mut native_totals: Option<(u64, u64)> = None;
        // A `rest_source` backfill is observed (and gated) on its staging database
        // before promotion, inside `backfill_rest`.
        let mut rest_observation: Option<Option<super::Observation>> = None;
        let parse_date = |s: &str| {
            NaiveDate::parse_from_str(s, "%Y-%m-%d")
                .map_err(|_| CliError::failure(format!("invalid chunk date {s:?}")))
        };

        // Only the packaged Python adapter has Klaviyo's three-phase backfill. A native
        // `rest_source` named klaviyo backfills by date window like any other REST source.
        if connector.kind == ConnectorKind::ArchwayPackage && connector.provider == "klaviyo" {
            for phase in ["reference", "profiles", "events"] {
                self.ledger
                    .seed_backfill_chunks(&connector.name, &[(start_date, end_d)], phase)
                    .map_err(ledger_err)?;
            }
            'phases: for phase in ["reference", "profiles", "events"] {
                if limit.is_some_and(|l| attempted >= l) {
                    break;
                }
                lease.check()?;
                if self.sync_waiting(&connector.name, 0.0) {
                    yielded = true;
                    break;
                }
                let claimed = self
                    .ledger
                    .claim_next_chunks(&connector.name, Some(1), phase, true)
                    .map_err(ledger_err)?;
                for chunk in claimed {
                    if attempted > 0
                        && bf.chunk_pause_seconds > 0.0
                        && self.sync_waiting(&connector.name, bf.chunk_pause_seconds)
                    {
                        self.ledger
                            .release_yielded_chunk(chunk.id)
                            .map_err(ledger_err)?;
                        yielded = true;
                        break 'phases;
                    }
                    lease.check()?;
                    attempted += 1;
                    let mut params = InvocationParams::backfill(
                        parse_date(&chunk.chunk_start)?,
                        parse_date(&chunk.chunk_end)?,
                        Some(now),
                    );
                    params.phase = Some(phase.to_string());
                    let inv = self.invoke_once(connector, &params, initialized);
                    lease.check()?;
                    engine = inv.engine.clone();
                    if inv.ok
                        && let Some(w) = inv.worker
                    {
                        initialized = true;
                        if phase == "events"
                            && w.status == "partial"
                            && w.diagnostic_code.as_deref() == Some("repull_deferred")
                        {
                            self.ledger
                                .mark_chunk_pending(
                                    chunk.id,
                                    &w.native_load_ids,
                                    Some("repull_deferred"),
                                )
                                .map_err(ledger_err)?;
                            deferred += 1;
                        } else {
                            lease.check()?;
                            self.ledger
                                .mark_chunk_completed(chunk.id, &w.native_load_ids)
                                .map_err(ledger_err)?;
                            completed += 1;
                        }
                        let meta = MetadataUpdate {
                            last_reference_sync_utc: (phase == "reference").then(Utc::now),
                            initialized: Some(true),
                            ..MetadataUpdate::default()
                        };
                        self.ledger
                            .update_connector_metadata(&connector.name, &meta)
                            .map_err(ledger_err)?;
                        worker = Some(w);
                    } else {
                        let err = if inv.detail.is_empty() {
                            format!("klaviyo_{phase}_failed")
                        } else {
                            inv.detail
                        };
                        self.ledger
                            .mark_chunk_failed(chunk.id, &err)
                            .map_err(ledger_err)?;
                        failed += 1;
                        last_error = Some(err);
                        worker = inv.worker;
                        break;
                    }
                }
                if failed > 0 || yielded {
                    break;
                }
            }
        } else if connector.kind == ConnectorKind::RestSource {
            let totals = self.backfill_rest(
                connector,
                start_date,
                end_d,
                limit,
                run_id,
                lease,
                before.take().unwrap_or(Err(())),
            )?;
            attempted = totals.attempted;
            completed = totals.completed;
            failed = totals.failed;
            split = totals.split;
            yielded = totals.yielded;
            if totals.error.is_some() {
                last_error = totals.error;
            }
            engine = totals.engine;
            native_totals = totals.native;
            rest_observation = Some(totals.observation);
        } else {
            let planned =
                plan_backfill_chunks(start_date, end_d, i64::from(bf.chunk_days), bf.order)
                    .map_err(ledger_err)?;
            self.ledger
                .seed_backfill_chunks(&connector.name, &planned, "primary")
                .map_err(ledger_err)?;
            // Every chunk an interrupted run left `running` is claimable again.
            self.ledger
                .reset_interrupted_chunks(&connector.name, "primary")
                .map_err(ledger_err)?;
            while limit.is_none_or(|l| attempted < l) {
                lease.check()?;
                if self.sync_waiting(&connector.name, 0.0) {
                    yielded = true;
                    break;
                }
                let claimed = self
                    .ledger
                    .claim_next_chunks(&connector.name, Some(1), "primary", false)
                    .map_err(ledger_err)?;
                let Some(chunk) = claimed.into_iter().next() else {
                    break;
                };
                if attempted > 0
                    && bf.chunk_pause_seconds > 0.0
                    && self.sync_waiting(&connector.name, bf.chunk_pause_seconds)
                {
                    self.ledger
                        .release_yielded_chunk(chunk.id)
                        .map_err(ledger_err)?;
                    yielded = true;
                    break;
                }
                lease.check()?;
                attempted += 1;
                let is_first = chunk.order_index == 0 && history_cursor.is_none();
                let mut params = InvocationParams::backfill(
                    parse_date(&chunk.chunk_start)?,
                    parse_date(&chunk.chunk_end)?,
                    Some(now),
                );
                params.history_cursor_date = if is_first {
                    None
                } else {
                    history_cursor.clone()
                };
                params.is_first_chunk = is_first;
                let inv = self.invoke_once(connector, &params, initialized);
                lease.check()?;
                engine = inv.engine.clone();
                if inv.ok
                    && let Some(w) = inv.worker
                {
                    initialized = true;
                    lease.check()?;
                    self.ledger
                        .mark_chunk_completed(chunk.id, &w.native_load_ids)
                        .map_err(ledger_err)?;
                    completed += 1;
                    let mut meta = MetadataUpdate {
                        initialized: Some(true),
                        ..MetadataUpdate::default()
                    };
                    if connector.provider == "meta_ads" && history_cursor.is_none() {
                        history_cursor = Some(now.date_naive().format("%Y-%m-%d").to_string());
                        meta.last_history_cursor_date = history_cursor.clone();
                    }
                    self.ledger
                        .update_connector_metadata(&connector.name, &meta)
                        .map_err(ledger_err)?;
                    worker = Some(w);
                } else {
                    let err = if inv.detail.is_empty() {
                        "backfill_chunk_failed".to_string()
                    } else {
                        inv.detail
                    };
                    self.ledger
                        .mark_chunk_failed(chunk.id, &err)
                        .map_err(ledger_err)?;
                    failed += 1;
                    last_error = Some(err);
                    worker = inv.worker;
                    break;
                }
            }
        }

        lease.check()?;
        if attempted > 0 {
            let meta = MetadataUpdate {
                connector_kind: Some(connector.kind.as_str().into()),
                destination_kind: Some(connector.destination.kind().into()),
                worker_wall_ms: i64_of(
                    native_totals
                        .map(|(_, wall)| wall)
                        .or_else(|| worker.as_ref().map(|w| w.wall_ms)),
                ),
                rows_loaded: i64_of(
                    native_totals
                        .map(|(rows, _)| rows)
                        .or_else(|| worker.as_ref().and_then(|w| w.rows_loaded)),
                ),
                ..MetadataUpdate::default()
            };
            self.ledger
                .update_connector_metadata(&connector.name, &meta)
                .map_err(ledger_err)?;
        }
        let mut transform_value = Value::Null;
        let observation = match rest_observation {
            Some(observed) => observed,
            None => (completed > 0 || deferred > 0)
                .then(|| self.observe(connector, before.take().unwrap_or(Err(())))),
        };
        let gated = connector.kind == ConnectorKind::RestSource;
        if let Some(reason) = observation
            .as_ref()
            .filter(|_| !gated)
            .and_then(|o| o.failure(connector.schema_drift_policy))
        {
            failed += 1;
            last_error = Some(reason.to_owned());
        }
        if !yielded && failed == 0 && observation.is_some() {
            let tx = self.run_transform(connector);
            if let Some(err) = self.transform_failure(&tx) {
                failed += 1;
                transform_value = json!({"status": "failed", "error": err});
                last_error = Some(err);
            } else if let Some(Ok(v)) = tx {
                if v.get("status").and_then(Value::as_str) == Some("ok") {
                    let meta = MetadataUpdate {
                        last_transform_completed_utc: Some(Utc::now()),
                        last_transform_ms: v
                            .get("elapsed_ms")
                            .and_then(Value::as_f64)
                            .map(|ms| ms as i64),
                        last_manifest_cache_key: v
                            .get("cache_key")
                            .and_then(Value::as_str)
                            .map(str::to_string),
                        ..MetadataUpdate::default()
                    };
                    self.ledger
                        .update_connector_metadata(&connector.name, &meta)
                        .map_err(ledger_err)?;
                }
                transform_value = v;
            }
        }
        let progress = self
            .ledger
            .backfill_progress(&connector.name, None)
            .map_err(ledger_err)?;
        if progress.total > 0 && progress.completed == progress.total && bf.end_date.is_none() {
            self.ledger
                .clear_backfill_anchor(&connector.name)
                .map_err(ledger_err)?;
        }
        let mut row = json!({
            "name": connector.name,
            "provider": connector.provider,
            "status": if failed == 0 { "ok" } else { "failed" },
            "chunks_completed_this_run": completed,
            "yielded_to_sync": yielded,
            "chunks_deferred_this_run": deferred,
            "chunks_failed_this_run": failed,
            "chunks_split_this_run": split,
            "progress": progress,
            "error": last_error,
            "elapsed_seconds": round_to(t0.elapsed().as_secs_f64(), 4),
            "transform": transform_value,
            "worker": engine,
        });
        if let Some(obs) = observation {
            self.record_observation(connector, run_id, obs, &mut row);
        }
        Ok(row)
    }

    /// The `rest_source` branch of [`Self::backfill_one`].
    #[allow(clippy::too_many_arguments)]
    fn backfill_rest(
        &self,
        connector: &ConnectorSpec,
        start_date: NaiveDate,
        end_d: NaiveDate,
        limit: Option<u32>,
        run_id: &str,
        lease: &LeaseWatch,
        before: Result<Option<archway_data_ops::DuckDbTableSnapshot>, ()>,
    ) -> Result<RestTotals, CliError> {
        let bf = &connector.backfill;
        let mut t = RestTotals::default();
        let fail = |t: &mut RestTotals, code: &str, e: &str| {
            t.failed += 1;
            t.error = Some(scrub_tail(&format!("{code}: {e}"), &self.secrets, 300));
        };
        // The invocation's one snapshot of the spec: this run executes, binds its chunks to,
        // stamps and records exactly these bytes, whatever happens to the file meanwhile.
        let snapshot = match self.specs.get(connector) {
            Ok(snapshot) => snapshot,
            Err(e) => {
                fail(&mut t, "backfill_spec_invalid", &e);
                return Ok(t);
            }
        };
        let binding = snapshot.binding(connector);
        let loaded = match crate::native::load_rest(snapshot) {
            Ok(loaded) => loaded,
            Err(e) => {
                fail(&mut t, "backfill_spec_invalid", &e);
                return Ok(t);
            }
        };
        // Chunks of another spec or account, or of unknown provenance, never count.
        let invalidated = self
            .ledger
            .bind_backfill_chunks(&connector.name, "primary", &binding)
            .map_err(ledger_err)?;
        if invalidated > 0 {
            eprintln!(
                "{}",
                crate::util::json_line(&json!({
                    "event": "backfill_chunks_invalidated",
                    "connector": self.scrub(&connector.name),
                    "chunks": invalidated,
                    "reason": "spec_or_account_changed",
                }))
            );
        }
        let planned = plan_backfill_chunks(start_date, end_d, i64::from(bf.chunk_days), bf.order)
            .map_err(ledger_err)?;
        self.ledger
            .seed_backfill_chunks(&connector.name, &planned, "primary")
            .map_err(ledger_err)?;
        self.ledger
            .stamp_backfill_chunks(&connector.name, "primary", &binding)
            .map_err(ledger_err)?;
        // Every chunk an interrupted run left `running` is claimable again.
        self.ledger
            .reset_interrupted_chunks(&connector.name, "primary")
            .map_err(ledger_err)?;
        let workers = self
            .workers
            .as_ref()
            .ok_or_else(|| CliError::failure("backfill needs a writable orchestrator"))?;
        let parse_date = |s: &str| {
            NaiveDate::parse_from_str(s, "%Y-%m-%d")
                .map_err(|_| CliError::failure(format!("invalid chunk date {s:?}")))
        };
        // Reuse (or reseed) the durable staging database. Chunks only a stale staging
        // database held go back to `pending` before anything is claimed.
        let mut staged = match crate::native::BackfillStage::open(
            self.manifest,
            connector,
            self.env,
            DB_WRITE_LOCK_TIMEOUT,
            run_id,
            &self.ledger,
            invalidated > 0,
            loaded,
        ) {
            Ok(stage) => stage,
            Err(e) => {
                fail(&mut t, "backfill_chunk_failed", &e);
                return Ok(t);
            }
        };
        let mut chunk_failed = false;
        let mut completed_any = false;
        while limit.is_none_or(|l| t.attempted < l) {
            lease.check()?;
            if self.sync_waiting(&connector.name, 0.0) {
                t.yielded = true;
                break;
            }
            let claimed = self
                .ledger
                .claim_next_chunks(&connector.name, Some(1), "primary", false)
                .map_err(ledger_err)?;
            let Some(chunk) = claimed.into_iter().next() else {
                break;
            };
            if t.attempted > 0
                && bf.chunk_pause_seconds > 0.0
                && self.sync_waiting(&connector.name, bf.chunk_pause_seconds)
            {
                self.ledger
                    .release_yielded_chunk(chunk.id)
                    .map_err(ledger_err)?;
                t.yielded = true;
                break;
            }
            lease.check()?;
            t.attempted += 1;
            let (start, end) = (
                parse_date(&chunk.chunk_start)?,
                parse_date(&chunk.chunk_end)?,
            );
            let whole = BackfillInterval::try_from(archway_data_rest::DateWindow { start, end })
                .map_err(|e| CliError::failure(e.to_string()))?;
            // Sub-day intervals a previous run already promoted are never repeated.
            let done: Vec<BackfillInterval> = self
                .ledger
                .chunk_intervals(chunk.id)
                .map_err(ledger_err)?
                .iter()
                .filter_map(|(s, e)| parse_interval(s, e))
                .collect();
            // A single day is bisected into sub-day intervals until each one fits. Each
            // unit loads into a scratch copy and is committed into the staging database
            // only if it completed cleanly.
            let mut queue = VecDeque::from([whole]);
            let mut outcome: Result<bool, String> = Ok(false);
            while let Some(interval) = queue.pop_front() {
                lease.check()?;
                if done
                    .iter()
                    .any(|d| d.start <= interval.start && interval.end <= d.end)
                {
                    continue;
                }
                let partly_done = done
                    .iter()
                    .any(|d| d.start < interval.end && interval.start < d.end);
                if partly_done && start == end {
                    let pieces = interval.split();
                    if !pieces.is_empty() {
                        for piece in pieces.into_iter().rev() {
                            queue.push_front(piece);
                        }
                        continue;
                    }
                }
                if let Err(e) = staged.begin() {
                    outcome = Err(e);
                    break;
                }
                let load = match staged.load(&workers.handle, interval) {
                    Ok(load) => load,
                    Err(e) => {
                        outcome = Err(crate::native::with_cleanup(e, staged.discard()));
                        break;
                    }
                };
                t.engine = Some(json!({
                    "engine_used": connector.kind.as_str(),
                    "wall_ms": load.wall_ms,
                    "rows_loaded": load.rows,
                }));
                let (rows, wall) = t.native.unwrap_or_default();
                t.native = Some((rows + load.rows, wall + load.wall_ms));
                if !load.truncated {
                    lease.check()?;
                    if let Err(e) = staged.commit(Some(chunk.id)) {
                        outcome = Err(format!("staging commit failed: {e}"));
                        break;
                    }
                    if interval != whole {
                        self.ledger
                            .record_chunk_interval(
                                chunk.id,
                                &interval.start.to_rfc3339(),
                                &interval.end.to_rfc3339(),
                            )
                            .map_err(ledger_err)?;
                    }
                    continue;
                }
                // Truncated: the partial unit never reaches the staging database, and a
                // scratch copy that cannot be removed fails the chunk before any split.
                if let Err(e) = staged.discard() {
                    outcome = Err(e);
                    break;
                }
                if start < end {
                    // Multi-day: split by days in the ledger and retry each half.
                    outcome = Ok(true);
                    break;
                }
                let pieces = interval.split();
                if pieces.is_empty() {
                    outcome = Err("chunk_truncated".into());
                    break;
                }
                t.split += 1;
                for piece in pieces.into_iter().rev() {
                    queue.push_front(piece);
                }
            }
            lease.check()?;
            match outcome {
                Ok(false) => {
                    self.ledger
                        .mark_chunk_completed_bound(chunk.id, &binding)
                        .map_err(ledger_err)?;
                    t.completed += 1;
                    completed_any = true;
                }
                Ok(true) => {
                    let mid = start + chrono::Duration::days((end - start).num_days() / 2);
                    let next = mid
                        .succ_opt()
                        .ok_or_else(|| CliError::failure("invalid chunk date"))?;
                    self.ledger
                        .split_backfill_chunk(chunk.id, (start, mid), (next, end))
                        .map_err(ledger_err)?;
                    t.split += 1;
                }
                Err(e) => {
                    let err = if e == "chunk_truncated" {
                        e
                    } else {
                        scrub_tail(&format!("backfill_chunk_failed: {e}"), &self.secrets, 300)
                    };
                    self.ledger
                        .mark_chunk_failed(chunk.id, &err)
                        .map_err(ledger_err)?;
                    t.failed += 1;
                    t.error = Some(err);
                    chunk_failed = true;
                    break;
                }
            }
        }
        if completed_any {
            let meta = MetadataUpdate {
                initialized: Some(true),
                ..MetadataUpdate::default()
            };
            self.ledger
                .update_connector_metadata(&connector.name, &meta)
                .map_err(ledger_err)?;
        }
        // The live cursor moves only once completed chunks cover every day of the
        // planned range, with no gap a held cursor could jump over.
        let coverage = self
            .ledger
            .backfill_coverage(&connector.name, "primary", start_date, end_d)
            .map_err(ledger_err)?;
        if let (0, BackfillCoverage::Gap { from, to }) = (t.failed, coverage) {
            t.failed += 1;
            t.error = Some(format!(
                "backfill_coverage_gap: no completed chunk covers {from}..{to}, so the held \
                 cursor is not promoted; widen backfill start_date/end_date to include \
                 these days"
            ));
        }
        if let (0, BackfillCoverage::Complete { end, .. }) = (t.failed, coverage) {
            lease.check()?;
            let promoted = staged.has_held_cursors().and_then(|held| {
                if held {
                    staged.promote_cursors(end)
                } else {
                    Ok(0)
                }
            });
            if let Err(e) = promoted {
                t.failed += 1;
                t.error = Some(if crate::native::is_coverage_gap(&e) {
                    e
                } else {
                    scrub_tail(
                        &format!("backfill_cursor_promotion_failed: {e}"),
                        &self.secrets,
                        300,
                    )
                });
            }
        }
        // Production is replaced only by the run that finishes the whole planned range: no
        // failed chunk, no failure of any kind (coverage gap, cursor promotion), no chunk
        // left pending (a max_chunks bound or a yield to a due sync) and gap-free coverage.
        // Anything else keeps production byte-for-byte untouched while the completed units
        // wait in the staging database for the finishing run.
        let progress = self
            .ledger
            .backfill_progress(&connector.name, Some("primary"))
            .map_err(ledger_err)?;
        let remaining = progress.total - progress.completed;
        let covered = matches!(coverage, BackfillCoverage::Complete { .. });
        if !chunk_failed && t.failed == 0 && !t.yielded && remaining == 0 && covered {
            lease.check()?;
            let mut before = Some(before);
            let mut observation = None;
            let mut gate = |staging: &std::path::Path| -> Result<(), String> {
                let observed =
                    self.observe_staged(connector, before.take().unwrap_or(Err(())), staging);
                let refused = observed
                    .failure(connector.schema_drift_policy)
                    .map(str::to_owned);
                observation = Some(observed);
                refused.map_or(Ok(()), Err)
            };
            match staged.finish(&self.ledger, run_id, &mut gate) {
                Ok(None) => {}
                Ok(Some(reason)) => {
                    t.failed += 1;
                    t.error = Some(reason);
                }
                Err(e) => {
                    t.failed += 1;
                    t.error = Some(scrub_tail(
                        &format!("backfill_promotion_failed: {e}"),
                        &self.secrets,
                        300,
                    ));
                }
            }
            t.observation = observation;
        }
        // Every unit removed its scratch copy strictly or failed on it, and `finish` does
        // too. A run that stops without `finish` (bounded, yielded or failed) confirms it
        // strictly here, so an unremovable scratch copy never survives a run reported ok.
        if let Err(e) = staged.discard() {
            let e = scrub_tail(
                &format!("backfill_scratch_cleanup_failed: {e}"),
                &self.secrets,
                300,
            );
            // Counted once: a run that already failed keeps its count and its first error.
            t.error = Some(match t.error.take() {
                Some(first) if t.failed > 0 => format!("{first}; {e}"),
                _ => {
                    t.failed += 1;
                    e
                }
            });
        }
        Ok(t)
    }
}

/// A recorded `[start, end)` RFC 3339 sub-day interval.
fn parse_interval(start: &str, end: &str) -> Option<BackfillInterval> {
    Some(BackfillInterval {
        start: DateTime::parse_from_rfc3339(start)
            .ok()?
            .with_timezone(&Utc),
        end: DateTime::parse_from_rfc3339(end).ok()?.with_timezone(&Utc),
    })
}
