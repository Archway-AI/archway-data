//! Deterministic publish request fingerprints.
//!
//! A replay of an existing `publish_id` is only honoured when the new request's fingerprint
//! equals the one persisted at the original commit. The fingerprint is the SHA-256 of a
//! canonical JSON document over the write mode and the sorted table specs (name, ordered
//! columns, row count and a per-table source content digest), so any change in table
//! selection, schema, write mode or source content yields a different fingerprint.

use serde_json::json;
use sha2::{Digest, Sha256};

use crate::WriteMode;
use crate::export::SourceColumn;

/// One table's contribution to a request fingerprint.
#[derive(Debug, Clone, Copy)]
pub struct FingerprintTable<'a> {
    /// Source table name.
    pub name: &'a str,
    /// Ordered source columns (order is significant).
    pub columns: &'a [SourceColumn],
    /// Source row count.
    pub row_count: u64,
    /// Hex SHA-256 digest of the table's source content as the backend measured it.
    pub content_sha256: &'a str,
}

/// Compute the lowercase hex SHA-256 request fingerprint. Table order does not matter.
pub fn request_fingerprint(write_mode: WriteMode, tables: &[FingerprintTable<'_>]) -> String {
    let mut sorted: Vec<&FingerprintTable<'_>> = tables.iter().collect();
    sorted.sort_by(|a, b| a.name.cmp(b.name));
    let tables: Vec<serde_json::Value> = sorted
        .iter()
        .map(|t| {
            json!({
                "name": t.name,
                "columns": t
                    .columns
                    .iter()
                    .map(|c| json!([c.name, c.duckdb_type, c.nullable]))
                    .collect::<Vec<_>>(),
                "row_count": t.row_count,
                "content_sha256": t.content_sha256,
            })
        })
        .collect();
    let doc = json!({
        "schema": "archway.publish-fingerprint/1",
        "write_mode": write_mode,
        "tables": tables,
    });
    let bytes = serde_json::to_vec(&doc).unwrap_or_default();
    let digest = Sha256::digest(&bytes);
    digest.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn col(name: &str, ty: &str) -> SourceColumn {
        SourceColumn {
            name: name.into(),
            duckdb_type: ty.into(),
            nullable: true,
        }
    }

    #[test]
    fn fingerprint_is_order_independent_and_sensitive() {
        let a = [col("id", "BIGINT")];
        let b = [col("x", "VARCHAR")];
        let t1 = FingerprintTable {
            name: "a",
            columns: &a,
            row_count: 4,
            content_sha256: "00",
        };
        let t2 = FingerprintTable {
            name: "b",
            columns: &b,
            row_count: 1,
            content_sha256: "11",
        };
        let base = request_fingerprint(WriteMode::Replace, &[t1, t2]);
        assert_eq!(base.len(), 64);
        assert_eq!(base, request_fingerprint(WriteMode::Replace, &[t2, t1]));
        assert_ne!(base, request_fingerprint(WriteMode::Append, &[t1, t2]));
        assert_ne!(base, request_fingerprint(WriteMode::Replace, &[t1]));
        let t1_more = FingerprintTable { row_count: 5, ..t1 };
        assert_ne!(
            base,
            request_fingerprint(WriteMode::Replace, &[t1_more, t2])
        );
        let t1_content = FingerprintTable {
            content_sha256: "01",
            ..t1
        };
        assert_ne!(
            base,
            request_fingerprint(WriteMode::Replace, &[t1_content, t2])
        );
    }
}
