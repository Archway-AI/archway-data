//! Backfill chunk planner and first-run detection (Python `plan_backfill_chunks`,
//! `detect_first_run`).

use std::path::Path;

use archway_data_core::BackfillOrder;
use chrono::{Duration, NaiveDate};

use crate::LedgerError;

/// Tile `[start_date, end_date]` inclusively into contiguous, disjoint windows of at
/// most `chunk_days` days (`1..=90`), ordered per `order`.
pub fn plan_backfill_chunks(
    start_date: NaiveDate,
    end_date: NaiveDate,
    chunk_days: i64,
    order: BackfillOrder,
) -> Result<Vec<(NaiveDate, NaiveDate)>, LedgerError> {
    if start_date > end_date {
        return Err(LedgerError::InvalidArgument(
            "start_date must be <= end_date".into(),
        ));
    }
    if !(1..=90).contains(&chunk_days) {
        return Err(LedgerError::InvalidArgument(
            "chunk_days must be an integer in [1, 90]".into(),
        ));
    }
    let span = Duration::days(chunk_days - 1);
    let one = Duration::days(1);
    let mut chunks = Vec::new();
    match order {
        BackfillOrder::NewestFirst => {
            let mut cursor_end = end_date;
            while cursor_end >= start_date {
                let cursor_start = start_date.max(cursor_end - span);
                chunks.push((cursor_start, cursor_end));
                match cursor_start.checked_sub_signed(one) {
                    Some(d) => cursor_end = d,
                    None => break,
                }
            }
        }
        BackfillOrder::OldestFirst => {
            let mut cursor_start = start_date;
            while cursor_start <= end_date {
                let cursor_end = end_date.min(
                    cursor_start
                        .checked_add_signed(span)
                        .unwrap_or(NaiveDate::MAX),
                );
                chunks.push((cursor_start, cursor_end));
                match cursor_end.checked_add_signed(one) {
                    Some(d) => cursor_start = d,
                    None => break,
                }
            }
        }
    }
    Ok(chunks)
}

/// `true` iff no initialized DuckDB file, owner/binding sidecar, or dlt account binding
/// exists yet for a connector (Python `detect_first_run`).
pub fn detect_first_run(
    db_path: &Path,
    dlt_state_root: Option<&Path>,
    initialized_in_ledger: bool,
) -> bool {
    if initialized_in_ledger {
        return false;
    }
    if db_path.exists() {
        match db_path.metadata() {
            Ok(m) if m.len() > 0 => return false,
            Err(_) => return false,
            Ok(_) => {}
        }
    }
    // Python `Path("demo.duckdb").parent` is `Path(".")`; Rust yields `Some("")`.
    let parent = match db_path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    if let Some(name) = db_path.file_name().and_then(|n| n.to_str())
        && parent.is_dir()
    {
        let prefixes = [format!("{name}.archway-"), format!("{name}.archwayai-")];
        if let Ok(entries) = std::fs::read_dir(parent) {
            for entry in entries.flatten() {
                let entry_name = entry.file_name();
                let Some(e) = entry_name.to_str() else {
                    continue;
                };
                if prefixes.iter().any(|p| e.starts_with(p.as_str()))
                    && (e.ends_with("-owner.json") || e.ends_with("-bindings.json"))
                {
                    return false;
                }
            }
        }
    }
    if let Some(root) = dlt_state_root {
        for dirname in [".account-bindings", ".archwayai-klaviyo-bindings"] {
            let dir = root.join(dirname);
            if dir.is_dir()
                && let Ok(entries) = std::fs::read_dir(&dir)
            {
                // Python `pathlib.Path.glob("*.json")` (matches dot-files too).
                if entries
                    .flatten()
                    .any(|e| e.file_name().to_str().is_some_and(|n| n.ends_with(".json")))
                {
                    return false;
                }
            }
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    fn d(y: i32, m: u32, day: u32) -> NaiveDate {
        NaiveDate::from_ymd_opt(y, m, day).unwrap()
    }

    #[test]
    fn newest_first_tiles_inclusively() {
        let c = plan_backfill_chunks(
            d(2025, 1, 1),
            d(2025, 1, 25),
            10,
            BackfillOrder::NewestFirst,
        )
        .unwrap();
        assert_eq!(
            c,
            vec![
                (d(2025, 1, 16), d(2025, 1, 25)),
                (d(2025, 1, 6), d(2025, 1, 15)),
                (d(2025, 1, 1), d(2025, 1, 5))
            ]
        );
    }

    #[test]
    fn oldest_first_tiles_inclusively() {
        let c = plan_backfill_chunks(
            d(2025, 1, 1),
            d(2025, 1, 25),
            10,
            BackfillOrder::OldestFirst,
        )
        .unwrap();
        assert_eq!(
            c,
            vec![
                (d(2025, 1, 1), d(2025, 1, 10)),
                (d(2025, 1, 11), d(2025, 1, 20)),
                (d(2025, 1, 21), d(2025, 1, 25))
            ]
        );
        assert_eq!(
            plan_backfill_chunks(d(2025, 1, 1), d(2025, 1, 1), 1, BackfillOrder::OldestFirst)
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn rejects_invalid_arguments() {
        assert!(
            plan_backfill_chunks(d(2025, 2, 1), d(2025, 1, 1), 10, BackfillOrder::OldestFirst)
                .is_err()
        );
        assert!(
            plan_backfill_chunks(d(2025, 1, 1), d(2025, 2, 1), 0, BackfillOrder::OldestFirst)
                .is_err()
        );
        assert!(
            plan_backfill_chunks(d(2025, 1, 1), d(2025, 2, 1), 91, BackfillOrder::OldestFirst)
                .is_err()
        );
    }

    #[test]
    fn first_run_detection() {
        let tmp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(tmp.path()).unwrap();
        let db = root.join("x_raw.duckdb");
        assert!(detect_first_run(&db, None, false));
        assert!(!detect_first_run(&db, None, true));
        std::fs::write(&db, b"").unwrap();
        assert!(detect_first_run(&db, None, false));
        std::fs::write(root.join("x_raw.duckdb.archway-acct-owner.json"), b"{}").unwrap();
        assert!(!detect_first_run(&db, None, false));
        let db2 = root.join("y_raw.duckdb");
        let state = root.join("dlt");
        std::fs::create_dir_all(state.join(".account-bindings")).unwrap();
        assert!(detect_first_run(&db2, Some(&state), false));
        std::fs::write(state.join(".account-bindings/a.json"), b"{}").unwrap();
        assert!(!detect_first_run(&db2, Some(&state), false));
    }

    /// Serializes tests that change the process working directory.
    static CWD_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    struct CwdGuard(std::path::PathBuf);
    impl Drop for CwdGuard {
        fn drop(&mut self) {
            let _ = std::env::set_current_dir(&self.0);
        }
    }

    #[test]
    fn first_run_detection_bare_filename_scans_cwd() {
        let _serial = CWD_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let tmp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(tmp.path()).unwrap();
        let _restore = CwdGuard(std::env::current_dir().unwrap());
        std::env::set_current_dir(&root).unwrap();
        let bare = Path::new("demo.duckdb");
        assert!(detect_first_run(bare, None, false));
        std::fs::write(root.join("demo.duckdb.archway-acct-owner.json"), b"{}").unwrap();
        assert!(!detect_first_run(bare, None, false));
        let bare2 = Path::new("other.duckdb");
        assert!(detect_first_run(bare2, None, false));
        std::fs::write(
            root.join("other.duckdb.archwayai-klaviyo-bindings.json"),
            b"{}",
        )
        .unwrap();
        assert!(!detect_first_run(bare2, None, false));
    }
}
