//! Value-level output parity, always run outside the timed intervals.
//!
//! Two relations are equal when both `EXCEPT ALL` directions are empty and their row
//! counts match, which is exact multiset equality (duplicates included): an equal row
//! count with a different total, group assignment or duplicate row is a mismatch.
use crate::fixtures::err;
use duckdb::{AccessMode, Config, Connection};
use serde::Serialize;
use std::path::Path;

/// Exact comparison of one relation between a retained baseline and a candidate.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct RelationParity {
    pub relation: String,
    pub baseline_rows: i64,
    pub candidate_rows: i64,
    /// Rows in the baseline missing from the candidate (`EXCEPT ALL`).
    pub baseline_minus_candidate: i64,
    /// Rows in the candidate missing from the baseline (`EXCEPT ALL`).
    pub candidate_minus_baseline: i64,
}

impl RelationParity {
    pub fn ok(&self) -> bool {
        self.baseline_rows == self.candidate_rows
            && self.baseline_minus_candidate == 0
            && self.candidate_minus_baseline == 0
    }
}

/// Parity of every compared relation for one variant.
#[derive(Debug, Clone, Serialize)]
pub struct VariantParity {
    pub variant: String,
    pub ok: bool,
    /// Comparisons run (one per trial and relation set).
    pub comparisons: usize,
    /// Every relation that differed at least once (empty when `ok`).
    pub mismatches: Vec<RelationParity>,
}

impl VariantParity {
    pub fn new(variant: &str) -> Self {
        Self {
            variant: variant.into(),
            ok: true,
            comparisons: 0,
            mismatches: Vec::new(),
        }
    }

    pub fn record(&mut self, relations: Vec<RelationParity>) {
        self.comparisons += 1;
        for r in relations {
            if !r.ok() {
                self.ok = false;
                if !self.mismatches.iter().any(|m| m.relation == r.relation) {
                    self.mismatches.push(r);
                }
            }
        }
    }

    /// Record a non-relational failure (e.g. a skip that did not happen).
    pub fn fail(&mut self, relation: &str) {
        self.ok = false;
        self.mismatches.push(RelationParity {
            relation: relation.into(),
            baseline_rows: -1,
            candidate_rows: -1,
            baseline_minus_candidate: -1,
            candidate_minus_baseline: -1,
        });
    }
}

fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn literal(path: &Path) -> Result<String, String> {
    let path = path.to_str().ok_or("non-UTF-8 path")?;
    Ok(format!("'{}'", path.replace('\'', "''")))
}

/// Exact multiset comparison of two fully qualified relations on `con`.
pub fn compare_on(
    con: &Connection,
    label: &str,
    baseline: &str,
    candidate: &str,
) -> Result<RelationParity, String> {
    let sql = format!(
        "SELECT (SELECT count(*) FROM {baseline}),
                (SELECT count(*) FROM {candidate}),
                (SELECT count(*) FROM (SELECT * FROM {baseline} EXCEPT ALL SELECT * FROM {candidate})),
                (SELECT count(*) FROM (SELECT * FROM {candidate} EXCEPT ALL SELECT * FROM {baseline}))"
    );
    let (b, c, bmc, cmb) = con
        .query_row(&sql, [], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
        })
        .map_err(err)?;
    Ok(RelationParity {
        relation: label.into(),
        baseline_rows: b,
        candidate_rows: c,
        baseline_minus_candidate: bmc,
        candidate_minus_baseline: cmb,
    })
}

/// Compare `(schema, relation)` pairs between two analytics databases built from the
/// same DAG. Both files are attached read-only under distinct aliases; DuckDB binds a
/// persisted view against the database that holds it, so each side's views read that
/// side's tables (the view cases in the tests below prove it).
pub fn compare_databases(
    baseline: &Path,
    candidate: &Path,
    relations: &[(String, String)],
) -> Result<Vec<RelationParity>, String> {
    let con = Connection::open_in_memory().map_err(err)?;
    con.execute_batch(&format!(
        "SET autoinstall_known_extensions = false;
         SET autoload_known_extensions = false;
         ATTACH {} AS parity_baseline (READ_ONLY);
         ATTACH {} AS parity_candidate (READ_ONLY);
         SET enable_external_access = false;",
        literal(baseline)?,
        literal(candidate)?
    ))
    .map_err(err)?;
    relations
        .iter()
        .map(|(schema, name)| {
            let rel = format!("{}.{}", quote(schema), quote(name));
            compare_on(
                &con,
                &format!("{schema}.{name}"),
                &format!("parity_baseline.{rel}"),
                &format!("parity_candidate.{rel}"),
            )
        })
        .collect()
}

/// Open a database read-only (for spot checks).
pub fn open_readonly(path: &Path) -> Result<Connection, String> {
    Connection::open_with_flags(
        path,
        Config::default()
            .access_mode(AccessMode::ReadOnly)
            .map_err(err)?,
    )
    .map_err(err)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn db(dir: &Path, name: &str, sql: &str) -> std::path::PathBuf {
        let sub = dir.join(name);
        std::fs::create_dir_all(&sub).unwrap();
        let path = sub.join("shop.duckdb");
        let con = Connection::open(&path).unwrap();
        con.execute_batch(sql).unwrap();
        con.execute_batch("CHECKPOINT").unwrap();
        path
    }

    const SCHEMA: &str = "CREATE SCHEMA marts;
        CREATE TABLE marts.revenue AS SELECT * FROM (VALUES (1, 10.00::DECIMAL(12,2)), (2, 20.00::DECIMAL(12,2)), (3, 30.00::DECIMAL(12,2))) t(id, revenue);
        CREATE VIEW marts.total AS SELECT sum(revenue) AS total FROM marts.revenue;";

    fn relations() -> Vec<(String, String)> {
        vec![
            ("marts".into(), "revenue".into()),
            ("marts".into(), "total".into()),
        ]
    }

    #[test]
    fn identical_outputs_match_including_views() {
        let dir = tempfile::tempdir().unwrap();
        let a = db(dir.path(), "a", SCHEMA);
        let b = db(dir.path(), "b", SCHEMA);
        let out = compare_databases(&a, &b, &relations()).unwrap();
        assert!(out.iter().all(RelationParity::ok), "{out:?}");
        assert_eq!(out[0].baseline_rows, 3);
        assert_eq!(out[1].baseline_rows, 1);
    }

    #[test]
    fn equal_row_count_with_a_wrong_total_is_caught() {
        let dir = tempfile::tempdir().unwrap();
        let a = db(dir.path(), "a", SCHEMA);
        // Same three rows' count, one revenue off by a cent: counts agree, values do not.
        let b = db(
            dir.path(),
            "b",
            &SCHEMA.replace("30.00::DECIMAL", "30.01::DECIMAL"),
        );
        let out = compare_databases(&a, &b, &relations()).unwrap();
        let revenue = &out[0];
        assert_eq!(revenue.baseline_rows, revenue.candidate_rows);
        assert!(!revenue.ok());
        assert_eq!(
            (
                revenue.baseline_minus_candidate,
                revenue.candidate_minus_baseline
            ),
            (1, 1)
        );
        let total = &out[1];
        assert_eq!((total.baseline_rows, total.candidate_rows), (1, 1));
        assert!(!total.ok(), "the view total differs too");

        // A swapped group assignment (same multiset of revenues, same count) is caught.
        let c = db(
            dir.path(),
            "c",
            &SCHEMA
                .replace("(1, 10.00", "(1, 20.00")
                .replace("(2, 20.00", "(2, 10.00"),
        );
        let out = compare_databases(&a, &c, &relations()).unwrap();
        assert!(!out[0].ok() && out[1].ok(), "{out:?}");

        let mut parity = VariantParity::new("candidate");
        parity.record(out);
        assert!(!parity.ok);
        assert_eq!(parity.mismatches.len(), 1);
    }

    #[test]
    fn duplicate_rows_are_not_collapsed() {
        let dir = tempfile::tempdir().unwrap();
        let a = db(
            dir.path(),
            "a",
            "CREATE TABLE t AS SELECT * FROM (VALUES (1), (1), (2)) v(x)",
        );
        let b = db(
            dir.path(),
            "b",
            "CREATE TABLE t AS SELECT * FROM (VALUES (1), (2), (2)) v(x)",
        );
        let out = compare_databases(&a, &b, &[("main".into(), "t".into())]).unwrap();
        assert!(!out[0].ok());
    }
}
