//! Snowflake SQL API publisher. Stages are private to one attempt. DML and
//! its journal entry share a transaction, while each replacement SWAP is DDL
//! and therefore commits independently in Snowflake.

use crate::error::transport;
use crate::export::{TextRow, for_each_text_batch};
use crate::util::{derive_uuid, publish_token, quote_ident, require_env, require_identifier};
use crate::{
    DestinationBackend, DestinationCapability, DestinationError, DestinationPublishReceipt,
    DestinationPublishRequest, FingerprintTable, PostPublishVerification, PublishProgress, Result,
    SharedTransport, SourceTable, TransportError, TransportErrorCode, WriteMode, inspect_source,
    request_fingerprint, settle_verification,
};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Instant;

const JOURNAL: &str = "_ARCHWAY_PUBLISH_JOURNAL";
const STAGE_PREFIX: &str = "_ARCHWAY_STAGE_";
const BATCH_ROWS: usize = 500;

pub use archway_data_manifest::SnowflakeConfig;

/// Database and schema used for fully qualified Snowflake table names.
pub fn target_schema(config: &SnowflakeConfig) -> (String, String) {
    (
        config.database.to_ascii_uppercase(),
        config.schema.to_ascii_uppercase(),
    )
}

/// The authenticated identity and the SQL request deliberately omit Debug.
pub enum SnowflakeAuth<'a> {
    KeyPair { user: &'a str, pem: &'a str },
    OAuth(&'a str),
}

pub struct SnowflakeStatement<'a> {
    pub sql: &'a str,
    pub statement_count: usize,
    pub bindings: &'a [Vec<Option<String>>],
    op: Operation<'a>,
}

enum Operation<'a> {
    Setup,
    StageDdl(&'a str),
    Lookup(&'a str),
    Insert(&'a str),
    Commit {
        journal_key: &'a str,
        fingerprint: &'a str,
        stages: &'a [Stage<'a>],
        mode: WriteMode,
    },
    CompatView,
    Cleanup(&'a str),
}

impl<'a> SnowflakeStatement<'a> {
    fn new(sql: &'a str, op: Operation<'a>) -> Self {
        Self {
            sql,
            op,
            bindings: &[],
            statement_count: 1,
        }
    }
    pub fn is_lookup(&self) -> bool {
        matches!(self.op, Operation::Lookup(_))
    }
    pub fn is_commit(&self) -> bool {
        matches!(self.op, Operation::Commit { .. })
    }
    pub fn is_compat_view(&self) -> bool {
        matches!(self.op, Operation::CompatView)
    }
}

pub trait SnowflakeTransport: Send {
    fn connect(
        &mut self,
        config: &SnowflakeConfig,
        auth: SnowflakeAuth<'_>,
    ) -> Result<(), TransportError>;
    /// Only a journal lookup returns data, the committed request fingerprint.
    ///
    /// `AuthFailed` and `PermissionDenied` mean Snowflake refused the statement before
    /// executing it. After Snowflake accepts a statement, a failure to confirm its outcome,
    /// including a 401 or 403 while polling, must be `CommitUncertain`.
    fn execute(
        &mut self,
        statement: SnowflakeStatement<'_>,
    ) -> Result<Option<String>, TransportError>;
}

pub fn snowflake_type(duckdb_type: &str) -> Result<String> {
    let name = duckdb_type.to_ascii_uppercase();
    if let Some(precision) = name
        .strip_prefix("DECIMAL(")
        .and_then(|s| s.strip_suffix(')'))
    {
        let values = precision
            .split_once(',')
            .and_then(|(p, s)| Some((p.trim().parse::<u8>().ok()?, s.trim().parse::<u8>().ok()?)));
        if let Some((p, s)) = values
            && (1..=38).contains(&p)
            && s <= p
        {
            return Ok(format!("NUMBER({p},{s})"));
        }
        return Err(DestinationError::Unsupported(
            "invalid DECIMAL precision".into(),
        ));
    }
    Ok(match name.as_str() {
        "TINYINT" | "SMALLINT" | "INTEGER" | "BIGINT" | "HUGEINT" | "UTINYINT" | "USMALLINT"
        | "UINTEGER" | "UBIGINT" | "UHUGEINT" => "NUMBER(38,0)",
        "FLOAT" | "REAL" | "DOUBLE" => "FLOAT",
        "BOOLEAN" => "BOOLEAN",
        "DATE" => "DATE",
        "TIMESTAMP" | "TIMESTAMP_S" | "TIMESTAMP_MS" | "TIMESTAMP_NS" => "TIMESTAMP_NTZ",
        "TIMESTAMPTZ" | "TIMESTAMP WITH TIME ZONE" => "TIMESTAMP_TZ",
        _ => "VARCHAR",
    }
    .into())
}

/// Uppercase token scoping stage names to one connector and publish_id. Each stage also
/// gets a per-attempt suffix, so no publish can `CREATE OR REPLACE` a stage retained by an
/// earlier attempt, and the name stays a valid unquoted Snowflake identifier
/// (`[A-Z0-9_]`, well under 255 characters).
fn stage_run_token(connector: &str, publish_id: &str) -> String {
    publish_token(&format!("{connector}:{publish_id}")).to_ascii_uppercase()
}

struct Stage<'a> {
    table: &'a SourceTable,
    target: String,
    name: String,
    columns: String,
    ddl: String,
    checksum: String,
    bytes: u64,
}

fn for_each_insert(
    path: &std::path::Path,
    schema: &str,
    table: &SourceTable,
    name: &str,
    columns: &str,
    mut sink: impl FnMut(&str, &[TextRow]) -> Result<()>,
) -> Result<()> {
    let width = table.columns.len();
    let row = format!("({})", vec!["?"; width].join(","));
    let batch_size = BATCH_ROWS.min((16000 / width).max(1));
    let rows = for_each_text_batch(path, schema, table, batch_size, |batch| {
        let values = vec![row.as_str(); batch.len()].join(",");
        let sql = format!("INSERT INTO {name} ({columns}) VALUES {values}");
        sink(&sql, &batch)
    })?;
    if rows != table.row_count {
        return Err(DestinationError::Parity(
            "Snowflake stage row count mismatch".into(),
        ));
    }
    Ok(())
}

impl<'a> Stage<'a> {
    fn plan(
        table: &'a SourceTable,
        scope: &str,
        run: &str,
        path: &std::path::Path,
        schema: &str,
    ) -> Result<Self> {
        let upper = table.name.to_ascii_uppercase();
        if upper == JOURNAL || upper.starts_with(STAGE_PREFIX) {
            return Err(DestinationError::InvalidConfig(
                "reserved Snowflake table name".into(),
            ));
        }
        let mut names = Vec::new();
        let mut fields = Vec::new();
        for col in &table.columns {
            require_identifier("column name", &col.name)?;
            let name = quote_ident(&col.name);
            let ty = snowflake_type(&col.duckdb_type)?;
            let constraint = if col.nullable { "" } else { " NOT NULL" };
            fields.push(format!("{name} {ty}{constraint}"));
            names.push(name);
        }
        let id = publish_token(&derive_uuid(&table.name)).to_ascii_uppercase();
        let name = format!("{scope}.{STAGE_PREFIX}{run}_{id}");
        let columns = names.join(", ");
        let mut digest = Sha256::new();
        let mut bytes = 0;
        for_each_insert(path, schema, table, &name, &columns, |sql, batch| {
            bytes += sql.len() as u64;
            for row in batch {
                bytes += row.iter().flatten().map(|s| s.len() as u64).sum::<u64>();
                serde_json::to_writer(&mut digest, row)
                    .map_err(|_| DestinationError::Io("cannot hash Snowflake row".into()))?;
                digest.update(b"\n");
            }
            Ok(())
        })?;
        Ok(Self {
            table,
            target: format!("{scope}.{}", quote_ident(&table.name)),
            name,
            columns,
            ddl: fields.join(", "),
            checksum: format!("{:x}", digest.finalize()),
            bytes,
        })
    }

    fn prepare(&self, client: &mut dyn SnowflakeTransport) -> Result<()> {
        let ddl = format!("CREATE TABLE IF NOT EXISTS {} ({})", self.target, self.ddl);
        client
            .execute(SnowflakeStatement::new(&ddl, Operation::Setup))
            .map_err(transport("target_ddl"))?;
        let ddl = format!(
            "CREATE OR REPLACE TRANSIENT TABLE {} ({})",
            self.name, self.ddl
        );
        client
            .execute(SnowflakeStatement::new(
                &ddl,
                Operation::StageDdl(&self.name),
            ))
            .map_err(transport("stage_ddl"))?;
        Ok(())
    }

    fn load(
        &self,
        transport_client: &mut dyn SnowflakeTransport,
        path: &std::path::Path,
        schema: &str,
    ) -> Result<()> {
        for_each_insert(
            path,
            schema,
            self.table,
            &self.name,
            &self.columns,
            |sql, batch| {
                let mut request = SnowflakeStatement::new(sql, Operation::Insert(&self.name));
                request.bindings = batch;
                transport_client
                    .execute(request)
                    .map_err(transport("insert_batch"))?;
                Ok(())
            },
        )
    }
}

pub struct SnowflakeDestination {
    config: SnowflakeConfig,
    credentials: BTreeMap<String, String>,
    transport: Option<SharedTransport<dyn SnowflakeTransport>>,
    last_verification: Option<PostPublishVerification>,
}

impl SnowflakeDestination {
    pub fn new(
        config: SnowflakeConfig,
        env: &BTreeMap<String, String>,
        transport: Option<Box<dyn SnowflakeTransport>>,
    ) -> Result<Self> {
        Self::from_shared(config, env, transport.map(crate::share))
    }

    pub(crate) fn from_shared(
        config: SnowflakeConfig,
        env: &BTreeMap<String, String>,
        transport: Option<SharedTransport<dyn SnowflakeTransport>>,
    ) -> Result<Self> {
        config.validate()?;
        let credentials = config
            .secret_env_names()
            .into_iter()
            .flatten()
            .chain([&config.user_env])
            .filter_map(|name| env.get(name).map(|v| (name.clone(), v.clone())))
            .collect();
        Ok(Self {
            config,
            credentials,
            transport,
            last_verification: None,
        })
    }

    fn auth(&self) -> Result<SnowflakeAuth<'_>> {
        let user = require_env(&self.credentials, &self.config.user_env)?;
        require_identifier("Snowflake user", user)?;
        if let Some(name) = &self.config.private_key_pem_env {
            let pem = require_env(&self.credentials, name)?;
            if pem.len() > 256 * 1024
                || !["PRIVATE KEY", "RSA PRIVATE KEY"].iter().any(|label| {
                    pem.trim().starts_with(&format!("-----BEGIN {label}-----"))
                        && pem.trim().ends_with(&format!("-----END {label}-----"))
                })
            {
                return Err(DestinationError::InvalidConfig(
                    "expected an unencrypted RSA private key PEM".into(),
                ));
            }
            Ok(SnowflakeAuth::KeyPair { user, pem })
        } else {
            let name = self.config.oauth_token_env.as_deref().unwrap_or_default();
            let token = require_env(&self.credentials, name)?;
            if !token.bytes().all(|b| b.is_ascii_graphic()) {
                return Err(DestinationError::InvalidConfig(
                    "invalid OAuth bearer value".into(),
                ));
            }
            Ok(SnowflakeAuth::OAuth(token))
        }
    }

    fn publish_inner(
        &self,
        req: &DestinationPublishRequest,
        progress: &mut PublishProgress,
    ) -> Result<DestinationPublishReceipt> {
        let started = Instant::now();
        req.validate()?;
        let auth = self.auth()?;
        let client = self
            .transport
            .as_ref()
            .ok_or_else(|| DestinationError::TransportUnavailable(self.kind().into()))?;
        let pinned = req.pin_source()?;
        let tables = inspect_source(pinned.path(), &req.source_schema, req.tables.as_deref())?;
        let (database, schema) = target_schema(&self.config);
        let scope = format!("{}.{}", quote_ident(&database), quote_ident(&schema));
        let run = stage_run_token(&req.connector_name, &req.publish_id);
        let stages = tables
            .iter()
            .map(|t| Stage::plan(t, &scope, &run, pinned.path(), &req.source_schema))
            .collect::<Result<Vec<_>>>()?;
        progress.plan(stages.iter().map(|stage| stage.table.name.as_str()));
        progress.write_mode(req.write_mode);
        let fingerprint = request_fingerprint(
            req.write_mode,
            &stages
                .iter()
                .map(|stage| FingerprintTable {
                    name: &stage.table.name,
                    columns: &stage.table.columns,
                    row_count: stage.table.row_count,
                    content_sha256: &stage.checksum,
                })
                .collect::<Vec<_>>(),
        );
        let mut receipt = DestinationPublishReceipt::new(self.kind(), req, fingerprint.clone());
        let mut client = client
            .lock()
            .map_err(|_| DestinationError::Catalog("Snowflake transport unavailable".into()))?;
        client
            .connect(&self.config, auth)
            .map_err(transport("connect"))?;
        let journal = format!("{scope}.{JOURNAL}");
        let create = format!(
            "CREATE TABLE IF NOT EXISTS {journal} (PUBLISH_ID VARCHAR NOT NULL, CONNECTOR_NAME VARCHAR NOT NULL, REQUEST_FINGERPRINT VARCHAR NOT NULL, COMMITTED_AT TIMESTAMP_TZ NOT NULL)"
        );
        client
            .execute(SnowflakeStatement::new(&create, Operation::Setup))
            .map_err(transport("journal_ddl"))?;
        let predicate = format!(
            "PUBLISH_ID = '{}' AND CONNECTOR_NAME = '{}'",
            req.publish_id, req.connector_name
        );
        let lookup = format!("SELECT REQUEST_FINGERPRINT FROM {journal} WHERE {predicate}");
        let key = format!("{}:{lookup}", self.config.account);
        let existing = client
            .execute(SnowflakeStatement::new(&lookup, Operation::Lookup(&key)))
            .map_err(transport("journal_lookup"))?;
        if let Some(previous) = existing {
            if previous != fingerprint {
                return Err(DestinationError::InvalidConfig(
                    "publish_id already committed with a different Snowflake request".into(),
                ));
            }
            receipt.replayed = true;
            progress.all_visible();
        } else {
            let mut created = Vec::new();
            let mut commit_sent = false;
            let load = (|| -> Result<()> {
                for stage in &stages {
                    stage.prepare(client.as_mut())?;
                    created.push(stage);
                    stage.load(client.as_mut(), pinned.path(), &req.source_schema)?;
                }
                // SQL API transactions must fit one HTTP request. Bind variables
                // are exclusive to single statements, so values stay in stages.
                let mut statements = Vec::new();
                if req.write_mode == WriteMode::Replace {
                    for stage in &stages {
                        statements.push(format!(
                            "ALTER TABLE {} SWAP WITH {}",
                            stage.target, stage.name
                        ));
                    }
                }
                statements.push("BEGIN TRANSACTION".to_string());
                statements.push(lookup.clone());
                if req.write_mode == WriteMode::Append {
                    for stage in &stages {
                        statements.push(format!(
                            "INSERT INTO {} ({}) SELECT {} FROM {} WHERE NOT EXISTS ({lookup})",
                            stage.target, stage.columns, stage.columns, stage.name
                        ));
                    }
                }
                statements.push(format!(
                    "INSERT INTO {journal} SELECT '{}', '{}', '{fingerprint}', CURRENT_TIMESTAMP() \
                     WHERE NOT EXISTS ({lookup})",
                    req.publish_id, req.connector_name
                ));
                statements.push("COMMIT".to_string());
                let sql = statements.join("; ");
                let mut commit = SnowflakeStatement::new(
                    &sql,
                    Operation::Commit {
                        journal_key: &key,
                        fingerprint: &fingerprint,
                        stages: &stages,
                        mode: req.write_mode,
                    },
                );
                commit.statement_count = statements.len();
                commit_sent = true;
                let committed = client.execute(commit);
                if committed.is_err() && req.write_mode == WriteMode::Replace {
                    // Each SWAP commits on its own, so any of them may already be visible.
                    for stage in &stages {
                        progress.uncertain(&stage.table.name);
                    }
                }
                committed.map_err(|err| {
                    if err.code == TransportErrorCode::CommitUncertain {
                        DestinationError::CommitUncertain {
                            publish_id: req.publish_id.clone(),
                        }
                    } else {
                        transport("commit")(err)
                    }
                })?;
                Ok(())
            })();
            // Any SWAP in a failed commit request may have committed, leaving the previous
            // live table in its stage. Keep every stage until an operator reconciles them.
            if req.write_mode == WriteMode::Replace
                && commit_sent
                && let Err(error) = load
            {
                for stage in &created {
                    progress.stage_retained(&stage.table.name);
                }
                return Err(error);
            }
            for stage in created {
                let sql = format!("DROP TABLE IF EXISTS {}", stage.name);
                let Err(err) = client.execute(SnowflakeStatement::new(
                    &sql,
                    Operation::Cleanup(&stage.name),
                )) else {
                    continue;
                };
                receipt
                    .warnings
                    .push("Snowflake stage cleanup failed".into());
                // After a swap the leftover stage holds the previous table data.
                if req.write_mode == WriteMode::Replace && load.is_ok() {
                    if drop_rejected_before_execution(err.code) {
                        progress.stage_retained(&stage.table.name);
                    } else {
                        progress.stage_cleanup_uncertain(&stage.table.name);
                    }
                }
            }
            load?;
            progress.all_visible();
        }
        if let Some(plan) = req.compat_views_plan() {
            progress.views_pending();
            for sql in plan.statements() {
                client
                    .execute(SnowflakeStatement::new(sql, Operation::CompatView))
                    .map_err(transport("apply_compat_views"))?;
            }
            receipt.compat_views_applied = plan.view_count;
        }
        for stage in stages {
            let table = stage.table;
            receipt.checksums.insert(table.name.clone(), stage.checksum);
            receipt.tables_published.push(table.name.clone());
            receipt.rows_exported += table.row_count;
            receipt.bytes_written += stage.bytes;
            receipt.table_outcomes.insert(
                table.name.clone(),
                if receipt.replayed {
                    "already_committed"
                } else {
                    "committed"
                }
                .into(),
            );
        }
        receipt.wall_ms = started.elapsed().as_millis() as u64;
        Ok(receipt)
    }
}

/// True when Snowflake refused a statement before running it, so a failed `DROP TABLE`
/// left its stage in place. [`SnowflakeTransport::execute`] returns `AuthFailed` and
/// `PermissionDenied` only for that pre-execution rejection. Any other failure may have
/// arrived after the drop executed.
fn drop_rejected_before_execution(code: TransportErrorCode) -> bool {
    match code {
        TransportErrorCode::AuthFailed | TransportErrorCode::PermissionDenied => true,
        TransportErrorCode::ConnectionFailed
        | TransportErrorCode::ConstraintViolation
        | TransportErrorCode::TableNotFound
        | TransportErrorCode::CommitUncertain
        | TransportErrorCode::Timeout
        | TransportErrorCode::IoFailed
        | TransportErrorCode::InvalidResponse
        | TransportErrorCode::TransportFailed => false,
    }
}

impl DestinationBackend for SnowflakeDestination {
    fn kind(&self) -> &'static str {
        "snowflake"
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
        let verification = settle_verification("snowflake", &progress, &mut result);
        let secrets: Vec<&String> = self
            .config
            .secret_env_names()
            .into_iter()
            .flatten()
            .filter_map(|name| self.credentials.get(name))
            .collect();
        self.last_verification = Some(crate::util::scrub_verification(
            verification,
            secrets.iter().copied(),
        ));
        crate::util::scrub_publish(result, secrets.into_iter())
    }

    fn post_publish_verification(&self) -> Option<PostPublishVerification> {
        self.last_verification.clone()
    }
}

#[derive(Default)]
struct Memory {
    journal: BTreeMap<String, String>,
    stages: BTreeMap<String, u64>,
    tables: BTreeMap<String, u64>,
    compat_view_statements: Vec<String>,
    batches: usize,
    fail_next: Option<TransportError>,
}

#[derive(Default, Clone)]
pub struct InMemorySnowflakeTransport(Arc<Mutex<Memory>>);
impl InMemorySnowflakeTransport {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn tables(&self) -> BTreeMap<String, u64> {
        self.0.lock().unwrap().tables.clone()
    }
    /// Staging tables that still exist, with their loaded row counts.
    pub fn stages(&self) -> BTreeMap<String, u64> {
        self.0.lock().unwrap().stages.clone()
    }
    /// Schema and view DDL in execution order.
    pub fn compat_view_statements(&self) -> Vec<String> {
        self.0.lock().unwrap().compat_view_statements.clone()
    }
    pub fn batches(&self) -> usize {
        self.0.lock().unwrap().batches
    }
    pub fn fail_next_insert(&self, code: TransportErrorCode) {
        self.0.lock().unwrap().fail_next = Some(TransportError::new(code));
    }
}

impl SnowflakeTransport for InMemorySnowflakeTransport {
    fn connect(&mut self, _: &SnowflakeConfig, _: SnowflakeAuth<'_>) -> Result<(), TransportError> {
        Ok(())
    }
    fn execute(
        &mut self,
        statement: SnowflakeStatement<'_>,
    ) -> Result<Option<String>, TransportError> {
        let mut state = self.0.lock().unwrap();
        match statement.op {
            Operation::Setup => (),
            // CREATE OR REPLACE empties any stage that already has this name.
            Operation::StageDdl(name) => {
                state.stages.insert(name.into(), 0);
            }
            Operation::Lookup(key) => return Ok(state.journal.get(key).cloned()),
            Operation::Insert(name) => {
                if let Some(err) = state.fail_next.take() {
                    return Err(err);
                }
                state.batches += 1;
                *state.stages.entry(name.into()).or_default() += statement.bindings.len() as u64;
            }
            Operation::Commit {
                journal_key,
                fingerprint,
                stages,
                mode,
            } => {
                if !state.journal.contains_key(journal_key) {
                    for stage in stages {
                        let rows = state.stages.get(&stage.name).copied().unwrap_or_default();
                        let target = state.tables.entry(stage.target.clone()).or_default();
                        match mode {
                            WriteMode::Replace => *target = rows,
                            WriteMode::Append => *target += rows,
                        }
                    }
                    state.journal.insert(journal_key.into(), fingerprint.into());
                }
            }
            Operation::CompatView => state.compat_view_statements.push(statement.sql.into()),
            Operation::Cleanup(name) => {
                state.stages.remove(name);
            }
        }
        Ok(None)
    }
}
