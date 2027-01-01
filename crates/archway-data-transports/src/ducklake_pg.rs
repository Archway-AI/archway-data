//! PostgreSQL catalog for the `ducklake` destination's Archway Parquet snapshots.
//! The `archway-parquet-snapshot/1` format uses `ducklake_snapshots`, `ducklake_tables`,
//! `ducklake_data_files` and `ducklake_schema_columns`. It does not implement the
//! upstream DuckLake SQL catalog or support attachment by upstream readers.
//! A transaction-scoped lock preserves global snapshot order, including first-use DDL.
use crate::{LivePostgresTransport, PostgresLiveConfig, Result, postgres_live::classify};
use archway_data_destinations::{
    TransportError as Error, TransportErrorCode as Code, WriteMode,
    ducklake::{
        DuckLakeCatalogTransport, DuckLakeCommitResult, DuckLakeFileRecord, DuckLakeSnapshot,
        DuckLakeSnapshotCommit,
    },
};
use sha2::{Digest, Sha256};
use tokio_postgres::{
    Client,
    types::{ToSql, Type},
};

const INITIALIZE: &str = "
SET TRANSACTION ISOLATION LEVEL READ COMMITTED;
SELECT pg_advisory_xact_lock(6881134056449401201);
CREATE TABLE IF NOT EXISTS ducklake_snapshots (
    snapshot_id BIGINT PRIMARY KEY,
    created_at_utc TEXT NOT NULL,
    connector_name TEXT NOT NULL,
    publish_id TEXT NOT NULL,
    tables_published BIGINT NOT NULL,
    rows_exported BIGINT NOT NULL,
    bytes_written BIGINT NOT NULL,
    request_fingerprint TEXT NOT NULL,
    UNIQUE (connector_name, publish_id)
);
CREATE TABLE IF NOT EXISTS ducklake_tables (
    connector_name TEXT NOT NULL,
    table_name TEXT NOT NULL,
    created_snapshot BIGINT NOT NULL REFERENCES ducklake_snapshots(snapshot_id),
    PRIMARY KEY (connector_name, table_name)
);
CREATE TABLE IF NOT EXISTS ducklake_data_files (
    data_file_id BIGSERIAL PRIMARY KEY,
    connector_name TEXT NOT NULL,
    table_name TEXT NOT NULL,
    begin_snapshot BIGINT NOT NULL REFERENCES ducklake_snapshots(snapshot_id),
    end_snapshot BIGINT REFERENCES ducklake_snapshots(snapshot_id),
    path TEXT NOT NULL,
    record_count BIGINT NOT NULL,
    file_size_bytes BIGINT NOT NULL,
    sha256 TEXT NOT NULL,
    FOREIGN KEY (connector_name, table_name) REFERENCES ducklake_tables(connector_name, table_name)
);
CREATE INDEX IF NOT EXISTS ducklake_data_files_live
    ON ducklake_data_files(connector_name, table_name, begin_snapshot, end_snapshot);
CREATE TABLE IF NOT EXISTS ducklake_schema_columns (
    connector_name TEXT NOT NULL,
    table_name TEXT NOT NULL,
    begin_snapshot BIGINT NOT NULL REFERENCES ducklake_snapshots(snapshot_id),
    end_snapshot BIGINT REFERENCES ducklake_snapshots(snapshot_id),
    column_index BIGINT NOT NULL,
    column_name TEXT NOT NULL,
    column_type TEXT NOT NULL,
    nullable BOOLEAN NOT NULL,
    PRIMARY KEY (connector_name, table_name, begin_snapshot, column_index),
    FOREIGN KEY (connector_name, table_name) REFERENCES ducklake_tables(connector_name, table_name)
);
";

pub struct LivePostgresDuckLakeCatalog {
    session: LivePostgresTransport,
    dsn_hash: [u8; 32],
}

impl LivePostgresDuckLakeCatalog {
    /// Open one session with the same TLS and timeout policy as PostgreSQL publishing.
    pub fn connect(dsn: &str, limits: PostgresLiveConfig) -> Result<Self> {
        Ok(Self {
            session: LivePostgresTransport::connect(dsn, limits)?,
            dsn_hash: Sha256::digest(dsn.as_bytes()).into(),
        })
    }
}

type Param<'a> = (&'a (dyn ToSql + Sync), Type);

async fn write_snapshot(
    client: &Client,
    commit: &DuckLakeSnapshotCommit<'_>,
) -> Result<DuckLakeCommitResult> {
    client.batch_execute(INITIALIZE).await.map_err(classify)?;
    let connector: Param = (&commit.connector_name, Type::TEXT);
    let publish: Param = (&commit.publish_id, Type::TEXT);
    let fingerprint = commit.fingerprint();
    if let Some(prior) = client.query_typed_opt(
        "SELECT snapshot_id, request_fingerprint, bytes_written FROM ducklake_snapshots WHERE connector_name = $1 AND publish_id = $2",
        &[connector.clone(), publish.clone()]
    ).await.map_err(classify)? {
        if prior.try_get::<_, String>(1).map_err(classify)? != fingerprint {
            return Err(Error::new(Code::ConstraintViolation));
        }
        return Ok(DuckLakeCommitResult {
            snapshot_id: prior.try_get(0).map_err(classify)?,
            bytes_written: prior.try_get(2).map_err(classify)?,
            replayed: true,
        });
    }
    let snapshot_id: i64 = client.query_typed_one(
        "INSERT INTO ducklake_snapshots (snapshot_id, created_at_utc, connector_name, publish_id, tables_published, rows_exported, bytes_written, request_fingerprint)
         SELECT COALESCE(MAX(snapshot_id), 0) + 1, $1, $2, $3, $4, $5, $6, $7 FROM ducklake_snapshots RETURNING snapshot_id",
        &[(&commit.created_at_utc, Type::TEXT), connector.clone(), publish, (&(commit.tables.len() as i64), Type::INT8),
            (&commit.rows_exported, Type::INT8), (&commit.bytes_written, Type::INT8), (&fingerprint, Type::TEXT)]
    ).await.map_err(classify)?.try_get(0).map_err(classify)?;
    let id: Param = (&snapshot_id, Type::INT8);
    for table in &commit.tables {
        let name: Param = (&table.name, Type::TEXT);
        let key = [connector.clone(), name.clone(), id.clone()];
        client.execute_typed(
            "INSERT INTO ducklake_tables (connector_name, table_name, created_snapshot) VALUES ($1, $2, $3)
             ON CONFLICT (connector_name, table_name) DO NOTHING",
            &key,
        ).await.map_err(classify)?;
        if commit.write_mode == WriteMode::Replace {
            client
                .execute_typed(
                    "UPDATE ducklake_data_files SET end_snapshot = $3
                 WHERE connector_name = $1 AND table_name = $2 AND end_snapshot IS NULL",
                    &key,
                )
                .await
                .map_err(classify)?;
        }
        client.execute_typed(
            "INSERT INTO ducklake_data_files (connector_name, table_name, begin_snapshot, path, record_count, file_size_bytes, sha256)
             VALUES ($1, $2, $3, $4, $5, $6, $7)",
            &[connector.clone(), name.clone(), id.clone(), (&table.relative_path, Type::TEXT),
                (&table.rows, Type::INT8), (&table.bytes, Type::INT8), (&table.sha256, Type::TEXT)],
        ).await.map_err(classify)?;
        client
            .execute_typed(
                "UPDATE ducklake_schema_columns SET end_snapshot = $3
             WHERE connector_name = $1 AND table_name = $2 AND end_snapshot IS NULL",
                &key,
            )
            .await
            .map_err(classify)?;
        for (index, col) in table.columns.iter().enumerate() {
            client.execute_typed(
                "INSERT INTO ducklake_schema_columns (connector_name, table_name, begin_snapshot, column_index, column_name, column_type, nullable)
                 VALUES ($1, $2, $3, $4, $5, $6, $7)",
                &[connector.clone(), name.clone(), id.clone(), (&(index as i64), Type::INT8), (&col.name, Type::TEXT),
                    (&col.duckdb_type, Type::TEXT), (&col.nullable, Type::BOOL)]
            ).await.map_err(classify)?;
        }
    }
    Ok(DuckLakeCommitResult {
        snapshot_id,
        bytes_written: commit.bytes_written,
        replayed: false,
    })
}

impl DuckLakeCatalogTransport for LivePostgresDuckLakeCatalog {
    fn validate_dsn(&mut self, dsn: &str) -> Result<()> {
        let requested: [u8; 32] = Sha256::digest(dsn.as_bytes()).into();
        if self.dsn_hash != requested {
            return Err(Error::new(Code::PermissionDenied));
        }
        Ok(())
    }

    fn commit_snapshot(
        &mut self,
        commit: &DuckLakeSnapshotCommit<'_>,
    ) -> Result<DuckLakeCommitResult> {
        let client = &self.session.client;
        let outcome = self.session.run(async {
            client.batch_execute("BEGIN").await.map_err(classify)?;
            match write_snapshot(client, commit).await {
                Ok(outcome) => Ok(outcome),
                Err(error) => {
                    client.batch_execute("ROLLBACK").await.map_err(classify)?;
                    Err(error)
                }
            }
        })?;
        self.session
            .run(async { client.batch_execute("COMMIT").await.map_err(classify) })
            .map_err(|_| Error::new(Code::CommitUncertain))?;
        Ok(outcome)
    }

    fn read_snapshots(&mut self) -> Result<Vec<DuckLakeSnapshot>> {
        self.session.run(async {
            self.session.client.query_typed(
                "SELECT snapshot_id, created_at_utc, connector_name, publish_id, tables_published, rows_exported, bytes_written
                 FROM ducklake_snapshots ORDER BY snapshot_id", &[],
            ).await.map_err(classify)?.iter().map(|r| {
                Ok(DuckLakeSnapshot {
                    snapshot_id: r.try_get(0).map_err(classify)?,
                    created_at_utc: r.try_get(1).map_err(classify)?,
                    connector_name: r.try_get(2).map_err(classify)?,
                    publish_id: r.try_get(3).map_err(classify)?,
                    tables_published: r.try_get(4).map_err(classify)?,
                    rows_exported: r.try_get(5).map_err(classify)?,
                    bytes_written: r.try_get(6).map_err(classify)?,
                })
            }).collect()
        })
    }

    fn live_files(
        &mut self,
        snapshot: i64,
        connector: &str,
        table: &str,
    ) -> Result<Vec<DuckLakeFileRecord>> {
        self.session.run(async {
            let client = &self.session.client;
            if client.query_typed_opt(
                "SELECT snapshot_id FROM ducklake_snapshots WHERE snapshot_id = $1",
                &[(&snapshot, Type::INT8)],
            ).await.map_err(classify)?.is_none() {
                return Err(Error::new(Code::TableNotFound));
            }
            client.query_typed(
                "SELECT path, record_count, file_size_bytes, sha256, begin_snapshot, end_snapshot FROM ducklake_data_files
                 WHERE connector_name = $1 AND table_name = $2 AND begin_snapshot <= $3 AND (end_snapshot IS NULL OR end_snapshot > $3)
                 ORDER BY data_file_id",
                &[(&connector, Type::TEXT), (&table, Type::TEXT), (&snapshot, Type::INT8)],
            ).await.map_err(classify)?.iter().map(|r| {
                Ok(DuckLakeFileRecord {
                    relative_path: r.try_get(0).map_err(classify)?,
                    record_count: r.try_get(1).map_err(classify)?,
                    file_size_bytes: r.try_get(2).map_err(classify)?,
                    sha256: r.try_get(3).map_err(classify)?,
                    begin_snapshot: r.try_get(4).map_err(classify)?,
                    end_snapshot: r.try_get(5).map_err(classify)?,
                })
            }).collect()
        })
    }
}
