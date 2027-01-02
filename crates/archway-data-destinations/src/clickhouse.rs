//! ClickHouse HTTP publishes. A journal row is the commit point for one table.
use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use crate::error::{io_err, transport};
use crate::export::{ExportPlan, ExportedFile, export_parquet_compressed};
use crate::util::{publish_token, require_env, require_identifier};
use crate::{
    DestinationBackend, DestinationCapability, DestinationError, DestinationPublishReceipt,
    DestinationPublishRequest, FingerprintTable, ParquetCompression, PostPublishVerification,
    PublishProgress, Result, SharedTransport, SourceColumn, TransportError, TransportErrorCode,
    WriteMode, inspect_source, request_fingerprint, settle_verification,
};

const JOURNAL: &str = "_archway_publish_journal";

pub use archway_data_manifest::ClickHouseConfig;

pub fn clickhouse_type(column: &SourceColumn) -> Result<String> {
    let ty = match column.duckdb_type.to_ascii_uppercase().as_str() {
        "TINYINT" => "Int8".into(),
        "SMALLINT" => "Int16".into(),
        "INTEGER" => "Int32".into(),
        "BIGINT" => "Int64".into(),
        "HUGEINT" => "Int128".into(),
        "UTINYINT" => "UInt8".into(),
        "USMALLINT" => "UInt16".into(),
        "UINTEGER" => "UInt32".into(),
        "UBIGINT" => "UInt64".into(),
        "UHUGEINT" => "UInt128".into(),
        "DOUBLE" => "Float64".into(),
        "REAL" | "FLOAT" => "Float32".into(),
        "BOOLEAN" => "Bool".into(),
        "TIMESTAMP"
        | "TIMESTAMPTZ"
        | "TIMESTAMP WITH TIME ZONE"
        | "TIMESTAMP_MS"
        | "TIMESTAMP_S"
        | "TIMESTAMP_NS" => "DateTime64(6, 'UTC')".into(),
        "DATE" => "Date32".into(),
        t if t.starts_with("DECIMAL(") => {
            let (p, s) = t
                .strip_prefix("DECIMAL(")
                .and_then(|v| v.strip_suffix(')'))
                .and_then(|v| v.split_once(','))
                .and_then(|(p, s)| {
                    Some((p.trim().parse::<u8>().ok()?, s.trim().parse::<u8>().ok()?))
                })
                .filter(|(p, s)| (1..=38).contains(p) && s <= p)
                .ok_or_else(|| DestinationError::Unsupported("invalid decimal type".into()))?;
            format!("Decimal({p},{s})")
        }
        _ => "String".into(),
    };
    Ok(if column.nullable {
        format!("Nullable({ty})")
    } else {
        ty
    })
}

#[non_exhaustive]
pub struct ClickHouseSession<'a> {
    pub config: &'a ClickHouseConfig,
    pub username: &'a str,
    pub password: &'a str,
    pub connector: &'a str,
    pub publish_id: &'a str,
}

pub enum ClickHouseOp<'a> {
    EnsureJournal,
    Lookup,
    EnsureTarget {
        table: &'a str,
        columns: &'a str,
    },
    CreateStage {
        stage: &'a str,
        columns: &'a str,
    },
    Insert {
        table: &'a str,
        file: &'a ExportedFile,
    },
    Exchange {
        table: &'a str,
        stage: &'a str,
    },
    Record {
        table: &'a str,
        snapshot: &'a str,
        rows: u64,
    },
    DropStage {
        stage: &'a str,
    },
}

impl ClickHouseOp<'_> {
    pub fn sql(&self, session: &ClickHouseSession<'_>) -> String {
        let db = &session.config.database;
        let engine = match session.config.engine() {
            "MergeTree()" => "MergeTree() ORDER BY tuple()",
            engine => engine,
        };
        let connector = session.connector;
        let id = session.publish_id;
        let journal = format!("`{db}`.{JOURNAL}");
        match self {
            Self::EnsureJournal => format!(
                "CREATE TABLE IF NOT EXISTS {journal} (publish_id String, connector_name String, table_name String, snapshot_id String, rows_exported UInt64, committed_at DateTime64(6, 'UTC')) ENGINE = MergeTree() ORDER BY (publish_id, table_name)"
            ),
            Self::Lookup => format!(
                "SELECT table_name, snapshot_id FROM {journal} WHERE publish_id = '{id}' AND connector_name = '{connector}' FORMAT TabSeparated"
            ),
            Self::EnsureTarget { table, columns } => {
                format!("CREATE TABLE IF NOT EXISTS `{db}`.`{table}` ({columns}) ENGINE = {engine}")
            }
            Self::CreateStage { stage, columns } => {
                format!("CREATE TABLE `{db}`.`{stage}` ({columns}) ENGINE = {engine}")
            }
            Self::Insert { table, .. } => format!("INSERT INTO `{db}`.`{table}` FORMAT Parquet"),
            Self::Exchange { table, stage } => {
                format!("EXCHANGE TABLES `{db}`.`{table}` AND `{db}`.`{stage}`")
            }
            Self::Record {
                table,
                snapshot,
                rows,
            } => format!(
                "INSERT INTO {journal} VALUES ('{id}', '{connector}', '{table}', '{snapshot}', {rows}, now64(6))"
            ),
            Self::DropStage { stage } => format!("DROP TABLE `{db}`.`{stage}`"),
        }
    }
}

pub type ClickHouseJournal = BTreeMap<String, String>;

pub trait ClickHouseTransport: Send {
    /// Only Lookup returns rows (table name to snapshot fingerprint).
    fn execute(
        &mut self,
        session: &ClickHouseSession<'_>,
        op: ClickHouseOp<'_>,
    ) -> Result<ClickHouseJournal, TransportError>;
}

pub struct ClickHouseDestination {
    config: ClickHouseConfig,
    credentials: BTreeMap<String, String>,
    transport: Option<SharedTransport<dyn ClickHouseTransport>>,
    last_verification: Option<PostPublishVerification>,
}

impl ClickHouseDestination {
    pub fn new(
        config: ClickHouseConfig,
        env: &BTreeMap<String, String>,
        transport: Option<Box<dyn ClickHouseTransport>>,
    ) -> Result<Self> {
        Self::from_shared(config, env, transport.map(crate::share))
    }

    pub(crate) fn from_shared(
        config: ClickHouseConfig,
        env: &BTreeMap<String, String>,
        transport: Option<SharedTransport<dyn ClickHouseTransport>>,
    ) -> Result<Self> {
        config.validate()?;
        let credentials = config
            .username_env
            .iter()
            .chain([&config.password_env])
            .filter_map(|name| env.get(name).map(|value| (name.clone(), value.clone())))
            .collect();
        Ok(Self {
            config,
            credentials,
            transport,
            last_verification: None,
        })
    }

    fn auth(&self) -> Result<(&str, &str)> {
        let username = self
            .config
            .username_env
            .as_ref()
            .map(|key| require_env(&self.credentials, key))
            .transpose()?
            .unwrap_or("default");
        let password = require_env(&self.credentials, &self.config.password_env)?;
        if username.contains(':')
            || username
                .chars()
                .chain(password.chars())
                .any(char::is_control)
        {
            return Err(DestinationError::InvalidConfig(
                "invalid ClickHouse credentials".into(),
            ));
        }
        Ok((username, password))
    }

    fn publish_inner(
        &self,
        req: &DestinationPublishRequest,
        progress: &mut PublishProgress,
    ) -> Result<DestinationPublishReceipt> {
        use ClickHouseOp::*;
        let start = Instant::now();
        req.validate()?;
        let (username, password) = self.auth()?;
        let client = self
            .transport
            .as_ref()
            .ok_or_else(|| DestinationError::TransportUnavailable(self.kind().into()))?;
        let pinned = req.pin_source()?;
        let tables = inspect_source(pinned.path(), &req.source_schema, req.tables.as_deref())?;
        let mut plans = Vec::new();
        let mut definitions = Vec::new();
        for table in &tables {
            if table.name.eq_ignore_ascii_case(JOURNAL) || table.name.contains("__stage_") {
                return Err(DestinationError::InvalidConfig(
                    "reserved ClickHouse table name".into(),
                ));
            }
            let mut columns = Vec::new();
            let mut projection = Vec::new();
            for col in &table.columns {
                require_identifier("column", &col.name)?;
                let ty = clickhouse_type(col)?;
                let name = crate::util::quote_ident(&col.name);
                // Parquet has no signed 128-bit integer physical type. DuckDB would write DOUBLE.
                projection.push(
                    if ty.contains("Int128") || (ty.contains("String") && col.duckdb_type != "BLOB")
                    {
                        format!("CAST({name} AS VARCHAR) AS {name}")
                    } else {
                        name
                    },
                );
                columns.push(format!("`{}` {ty}", col.name));
            }
            definitions.push(columns.join(", "));
            plans.push(ExportPlan {
                table,
                projection: projection.join(", "),
                field_ids: None,
            });
        }
        let dir = tempfile::Builder::new()
            .permissions(std::fs::Permissions::from_mode(0o700))
            .prefix(".archway-clickhouse-")
            .tempdir_in(crate::util::canonical_temp_root()?)
            .map_err(|e| io_err("cannot stage ClickHouse publish", &e))?;
        let compression = if self.config.compression.as_deref() == Some("none") {
            ParquetCompression::Uncompressed
        } else {
            ParquetCompression::Zstd
        };
        let files = export_parquet_compressed(
            pinned.path(),
            &req.source_schema,
            &plans,
            dir.path(),
            compression,
        )?;
        let fingerprint = request_fingerprint(
            req.write_mode,
            &tables
                .iter()
                .zip(&files)
                .map(|(t, f)| FingerprintTable {
                    name: &t.name,
                    columns: &t.columns,
                    row_count: t.row_count,
                    content_sha256: &f.sha256,
                })
                .collect::<Vec<_>>(),
        );
        progress.plan(files.iter().map(|f| f.table.as_str()));
        let mut receipt = DestinationPublishReceipt::new(self.kind(), req, fingerprint.clone());
        let session = ClickHouseSession {
            config: &self.config,
            username,
            password,
            connector: &req.connector_name,
            publish_id: &req.publish_id,
        };
        let mut client = client
            .lock()
            .map_err(|_| DestinationError::TransportUnavailable(self.kind().into()))?;
        client
            .execute(&session, EnsureJournal)
            .map_err(transport("ensure_journal"))?;
        let committed = client
            .execute(&session, Lookup)
            .map_err(transport("lookup"))?;
        if committed.values().any(|v| *v != fingerprint) {
            return Err(DestinationError::InvalidConfig(
                "publish_id already used for a different request".into(),
            ));
        }
        receipt.replayed = true;
        for (file, columns) in files.iter().zip(&definitions) {
            let table = file.table.as_str();
            receipt.tables_published.push(table.into());
            receipt.checksums.insert(table.into(), file.sha256.clone());
            receipt.rows_exported += file.rows;
            receipt
                .table_outcomes
                .insert(table.into(), "already_committed".into());
            if committed.contains_key(table) {
                progress.visible(table);
                continue;
            }
            match session.publish_table(
                client.as_mut(),
                req.write_mode,
                file,
                columns,
                &mut receipt,
            ) {
                Ok(()) => progress.visible(table),
                Err(error) => {
                    if matches!(error, DestinationError::CommitUncertain { .. }) {
                        progress.uncertain(table);
                    }
                    return Err(error);
                }
            }
        }
        receipt.wall_ms = start.elapsed().as_millis() as u64;
        Ok(receipt)
    }
}

impl ClickHouseSession<'_> {
    fn publish_table(
        &self,
        client: &mut dyn ClickHouseTransport,
        mode: WriteMode,
        file: &ExportedFile,
        columns: &str,
        receipt: &mut DestinationPublishReceipt,
    ) -> Result<()> {
        use ClickHouseOp::*;
        let table = file.table.as_str();
        let stage = &format!(
            "{}__stage_{}",
            &table[..table.len().min(104)],
            publish_token(&format!("{}:{}:{table}", self.connector, self.publish_id))
        );
        require_identifier("staging table", stage)?;
        client
            .execute(self, EnsureTarget { table, columns })
            .map_err(transport("create_table"))?;
        // Exclusive creation also fences append retries across the insert-to-journal gap.
        client
            .execute(self, CreateStage { stage, columns })
            .map_err(transport("reserve_stage"))?;
        let seen = match client.execute(self, Lookup) {
            Ok(seen) => seen,
            Err(error) => {
                let _ = client.execute(self, DropStage { stage });
                return Err(transport("recheck")(error));
            }
        };
        let conflict = seen.values().any(|v| *v != receipt.snapshot_id);
        if conflict || seen.contains_key(table) {
            let _ = client.execute(self, DropStage { stage });
            if conflict {
                return Err(DestinationError::InvalidConfig(
                    "publish_id conflict".into(),
                ));
            }
            return Ok(());
        }
        let replace = mode == WriteMode::Replace;
        let uncertain = |_| DestinationError::CommitUncertain {
            publish_id: self.publish_id.into(),
        };
        if let Err(e) = client.execute(
            self,
            Insert {
                table: if replace { stage } else { table },
                file,
            },
        ) {
            if replace
                || matches!(
                    e.code,
                    TransportErrorCode::AuthFailed | TransportErrorCode::PermissionDenied
                )
            {
                let _ = client.execute(self, DropStage { stage });
                return Err(transport("insert")(e));
            }
            return Err(uncertain(e));
        }
        if replace {
            client
                .execute(self, Exchange { table, stage })
                .map_err(uncertain)?;
        }
        client
            .execute(
                self,
                Record {
                    table,
                    snapshot: &receipt.snapshot_id,
                    rows: file.rows,
                },
            )
            .map_err(uncertain)?;
        if client.execute(self, DropStage { stage }).is_err() {
            receipt
                .warnings
                .push(format!("could not drop staging table {stage}"));
        }
        receipt.bytes_written += file.bytes;
        receipt.replayed = false;
        receipt
            .table_outcomes
            .insert(table.into(), "committed".into());
        Ok(())
    }
}

impl DestinationBackend for ClickHouseDestination {
    fn kind(&self) -> &'static str {
        "clickhouse"
    }
    fn capability(&self) -> DestinationCapability {
        if self.transport.is_some() {
            DestinationCapability::ActiveWithTransport
        } else {
            DestinationCapability::PreflightOnly
        }
    }
    fn preflight(&self) -> Result<()> {
        self.auth().map(|_| ())
    }
    fn publish(&mut self, req: &DestinationPublishRequest) -> Result<DestinationPublishReceipt> {
        let mut progress = PublishProgress::default();
        let mut result = self.publish_inner(req, &mut progress);
        let verification = settle_verification("clickhouse", &progress, &mut result);
        self.last_verification = Some(crate::util::scrub_verification(
            verification,
            self.credentials.get(&self.config.password_env).into_iter(),
        ));
        crate::util::scrub_publish(
            result,
            self.credentials.get(&self.config.password_env).into_iter(),
        )
    }

    fn post_publish_verification(&self) -> Option<PostPublishVerification> {
        self.last_verification.clone()
    }
}

#[derive(Default)]
struct Memory {
    journal: BTreeMap<(String, String, String), ClickHouseJournal>,
    rows: BTreeMap<(String, String), u64>,
    inserts: usize,
    failure: Option<TransportError>,
}

#[derive(Default, Clone)]
pub struct InMemoryClickHouseTransport(Arc<Mutex<Memory>>);

impl InMemoryClickHouseTransport {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn row_count(&self, database: &str, table: &str) -> Option<u64> {
        self.0
            .lock()
            .ok()?
            .rows
            .get(&(database.into(), table.into()))
            .copied()
    }
    pub fn inserts(&self) -> usize {
        self.0.lock().unwrap().inserts
    }
    pub fn fail_next_insert(&self, error: TransportError) {
        self.0.lock().unwrap().failure = Some(error);
    }
}

impl ClickHouseTransport for InMemoryClickHouseTransport {
    fn execute(
        &mut self,
        session: &ClickHouseSession<'_>,
        op: ClickHouseOp<'_>,
    ) -> Result<ClickHouseJournal, TransportError> {
        use ClickHouseOp::*;
        let mut state = self
            .0
            .lock()
            .map_err(|_| TransportError::new(TransportErrorCode::TransportFailed))?;
        let db = &session.config.database;
        let key = (
            db.clone(),
            session.connector.into(),
            session.publish_id.into(),
        );
        let name = |table: &str| (db.clone(), table.to_string());
        let absent = || TransportError::new(TransportErrorCode::TableNotFound);
        match op {
            EnsureJournal => (),
            Lookup => return Ok(state.journal.get(&key).cloned().unwrap_or_default()),
            EnsureTarget { table, .. } => {
                state.rows.entry(name(table)).or_default();
            }
            CreateStage { stage, .. } => {
                if state.rows.contains_key(&name(stage)) {
                    return Err(TransportError::new(TransportErrorCode::ConstraintViolation));
                }
                state.rows.insert(name(stage), 0);
            }
            Insert { table, file } => {
                if let Some(error) = state.failure.take() {
                    return Err(error);
                }
                *state.rows.get_mut(&name(table)).ok_or_else(absent)? += file.rows;
                state.inserts += 1;
            }
            Exchange { table, stage } => {
                let rows = *state.rows.get(&name(stage)).ok_or_else(absent)?;
                let old = state.rows.insert(name(table), rows).ok_or_else(absent)?;
                state.rows.insert(name(stage), old);
            }
            Record {
                table, snapshot, ..
            } => {
                state
                    .journal
                    .entry(key)
                    .or_default()
                    .insert(table.into(), snapshot.into());
            }
            DropStage { stage } => {
                state.rows.remove(&name(stage));
            }
        }
        Ok(BTreeMap::new())
    }
}
