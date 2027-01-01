//! Shopify delivery landing and single-writer micro-batches.
#![forbid(unsafe_code)]

use std::collections::{HashSet, VecDeque};
use std::fs::{self, File};
use std::net::SocketAddr;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use archway_data_core::{
    ConnectorLock, OperationLock, atomic_write_0600, fs_safe::protect_duckdb_files,
    is_valid_env_var_name, read_regular_file_bounded, refuse_symlink_components,
    validate_connector_lock_name,
};
use archway_data_manifest::{connector_db_path, load_manifest};
use axum::{
    Router,
    body::Bytes,
    extract::{DefaultBodyLimit, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    middleware,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use duckdb::{Config, Connection, OptionalExt, params, params_from_iter};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tokio::signal::unix::{SignalKind, signal};

const LIMIT: usize = 1024 * 1024;
const BATCH: usize = 128;
type Internal<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[derive(clap::Args)]
pub struct WebhookServeArgs {
    #[arg(long)]
    pub manifest: PathBuf,
    #[arg(long, default_value = "shopify")]
    pub connector: String,
    #[arg(long, default_value = "127.0.0.1:4122")]
    pub addr: SocketAddr,
    /// Only expose this listener behind a trusted TLS proxy.
    #[arg(long)]
    pub allow_non_loopback: bool,
    /// Name of the environment variable holding the Shopify signing secret.
    #[arg(long, default_value = "SHOPIFY_WEBHOOK_SECRET")]
    pub secret_env: String,
    #[arg(long, default_value_t = 2000, value_parser = clap::value_parser!(u64).range(1..))]
    pub flush_interval_ms: u64,
    /// Drain pending deliveries and exit without opening a listener.
    #[arg(long)]
    pub once: bool,
}

/// Erasure registry maintenance.
#[derive(clap::Subcommand)]
pub enum ErasureCommand {
    /// Verify the original Shopify webhook secret against a legacy erasure receipt and
    /// record its non-PII verifier, so REST syncs can migrate legacy receipts.
    VerifyLegacyKey(VerifyLegacyKeyArgs),
}

#[derive(clap::Args)]
pub struct VerifyLegacyKeyArgs {
    #[arg(long)]
    pub manifest: PathBuf,
    #[arg(long)]
    pub connector: String,
    /// A customer the legacy `customers/redact` webhook erased (numeric ID or GID).
    #[arg(long)]
    pub customer_id: String,
    /// Name of the environment variable holding the original Shopify signing secret.
    #[arg(long, default_value = "SHOPIFY_WEBHOOK_SECRET")]
    pub secret_env: String,
}

/// Refusal of `erasure verify-legacy-key` when the secret is not the legacy key (exit 1).
pub const LEGACY_KEY_MISMATCH: &str = "legacy key verification failed: the secret does not \
    reproduce the customer's legacy erasure receipt, or another key is already recorded";

/// `erasure verify-legacy-key`: under the connector lock and the raw database's exclusive
/// writer lock, record the legacy key verifier only when `secret` reproduces the legacy
/// receipt of the named customer. A secret that is already the recorded one succeeds
/// without writing, but only when it also reproduces that customer's receipt. Any refusal
/// leaves the database byte-for-byte unchanged. Errors are fixed texts: they never carry
/// the secret or the customer ID.
///
/// The verifier is written into a private staged copy, which is checkpointed, sealed and
/// installed like a native promotion: a durable `<stem>.promote-intent.json` (source
/// `erasure`, the staged digest and the inherited provenance) is written and fsynced with
/// its directory, the stage is renamed over the raw database, and the generation is
/// recorded before the intent is removed. A crash between the rename and the ledger write
/// is finished by the next `verify-legacy-key`, sync, backfill or standalone `publish`,
/// with the provenance the intent carries: a generation inherits `complete_sync_verified`
/// only from an exactly recorded verified generation, never from an unverified database.
pub fn run_verify_legacy_key(
    args: &VerifyLegacyKeyArgs,
    secret: Option<String>,
) -> Result<Value, String> {
    if !is_valid_env_var_name(&args.secret_env) {
        return Err("invalid webhook secret variable name".into());
    }
    let secret = webhook_secret(secret).ok_or("missing webhook secret")?;
    let key = archway_data_rest::LegacyErasureKey::new(&secret).ok_or("missing webhook secret")?;
    let customer = archway_data_rest::erasure_id(&Value::String(args.customer_id.clone()))
        .and_then(|id| id.parse::<i64>().ok())
        .filter(|id| *id > 0)
        .ok_or("invalid customer id")?
        .to_string();
    let bytes =
        read_regular_file_bounded(&args.manifest, archway_data_manifest::MAX_MANIFEST_BYTES)
            .map_err(|_| "cannot read manifest")?;
    let doc: Value = serde_json::from_slice(&bytes).map_err(|_| "invalid manifest")?;
    for field in ["state_root", "work_root"] {
        let path = doc[field].as_str().ok_or("missing manifest path")?;
        refuse_symlink_components(&archway_data_core::fs_safe::expand_user(path))
            .map_err(|_| "unsafe manifest path")?;
    }
    let manifest = load_manifest(&args.manifest).map_err(|_| "invalid manifest")?;
    validate_connector_lock_name(&args.connector).map_err(|_| "invalid connector name")?;
    let connector = manifest
        .connector(&args.connector)
        .filter(|c| c.kind == archway_data_manifest::ConnectorKind::RestSource)
        .ok_or("connector missing or not a rest_source")?;
    let t = Destination {
        dir: PathBuf::new(),
        db: connector_db_path(&manifest, connector).map_err(|_| "invalid raw database")?,
        connector: args.connector.clone(),
        dataset: connector.dataset_name.clone(),
        state_root: manifest.state_root.clone(),
    };
    refuse_symlink_components(&t.db).map_err(|_| "unsafe raw database path")?;
    if !t.db.is_file() {
        return Err("raw database missing".into());
    }
    let _connector = ConnectorLock::acquire(&t.state_root, &t.connector)
        .map_err(|_| "connector lock unavailable")?;
    let _writer = OperationLock::acquire_exclusive(&t.db, Duration::ZERO)
        .map_err(|_| "raw database lock unavailable")?;
    // Finish (or drop) a verification a crash interrupted before its ledger write.
    reconcile_erasure_intent(&t)?;
    let proof = legacy_key_proof(&t.db, &t.dataset, &key, &customer)
        .map_err(|_| "cannot read raw database")?;
    match proof {
        KeyProof::Recorded => {}
        KeyProof::Mismatch => {
            return Err(LEGACY_KEY_MISMATCH.into());
        }
        KeyProof::Proven => {
            let base = base_provenance(&t).map_err(|_| "generation check failed")?;
            let stage = beside(&t.db, "erasure-stage.duckdb")?;
            let sha = stage_legacy_key_check(&t, &stage, &key, &customer)?;
            let run_id = format!("erasure-{}", chrono::Utc::now().format("%Y%m%dT%H%M%SZ"));
            install_erasure(&t, &stage, &base, &run_id, &sha)?;
            #[cfg(test)]
            if CRASH_BEFORE_LEDGER.get() {
                return Err("simulated crash before the ledger write".into());
            }
            finish_erasure(&t, &base, &run_id, sha)?;
        }
    }
    Ok(json!({
        "command": "erasure verify-legacy-key",
        "status": "ok",
        "connector": args.connector,
        "verified": true,
    }))
}

enum KeyProof {
    /// This key is already the recorded verifier and reproduces the customer's legacy
    /// receipt: nothing to write.
    Recorded,
    /// No verifier yet and the key reproduces the customer's legacy receipt.
    Proven,
    /// Another verifier is recorded, or the key does not reproduce the customer's legacy
    /// receipt.
    Mismatch,
}

/// Decide the verification from a read-only open, so a refusal never writes a byte.
fn legacy_key_proof(
    db: &Path,
    dataset: &str,
    key: &archway_data_rest::LegacyErasureKey,
    customer: &str,
) -> Internal<KeyProof> {
    let config = Config::default()
        .access_mode(duckdb::AccessMode::ReadOnly)?
        .threads(1)?
        .enable_external_access(false)?
        .with("allow_persistent_secrets", "false")?
        .with("autoinstall_known_extensions", "false")?
        .with("autoload_known_extensions", "false")?;
    let conn = Connection::open_with_flags(db, config)?;
    let exists = |table: &str| -> duckdb::Result<bool> {
        conn.query_row(
            "SELECT count(*) > 0 FROM duckdb_tables() \
             WHERE database_name = current_database() AND schema_name = ? AND table_name = ?",
            params![dataset, table],
            |r| r.get(0),
        )
    };
    let schema = format!(r#""{}""#, dataset.replace('"', "\"\""));
    let recorded = if exists(archway_data_rest::ERASURE_META)? {
        conn.query_row(
            &format!(
                "SELECT value FROM {schema}.{} WHERE key = ?",
                archway_data_rest::ERASURE_META
            ),
            [archway_data_rest::LEGACY_KEY_CHECK],
            |r| r.get::<_, String>(0),
        )
        .optional()?
    } else {
        None
    };
    if recorded.as_ref().is_some_and(|r| *r != key.key_check()) {
        return Ok(KeyProof::Mismatch);
    }
    // Even an already recorded key must reproduce the named customer's legacy receipt:
    // a success always vouches for the customer the operator named.
    if !exists(archway_data_rest::LEGACY_ERASURE_LOG)? {
        return Ok(KeyProof::Mismatch);
    }
    let proven: i64 = conn.query_row(
        &format!(
            "SELECT count(*) FROM {schema}.{} WHERE customer_id_hash = ?",
            archway_data_rest::LEGACY_ERASURE_LOG
        ),
        [key.receipt(customer)],
        |r| r.get(0),
    )?;
    Ok(match (proven > 0, recorded.is_some()) {
        (false, _) => KeyProof::Mismatch,
        (true, true) => KeyProof::Recorded,
        (true, false) => KeyProof::Proven,
    })
}

/// RFC 2104 HMAC-SHA256.
fn hmac_sha256(key: &[u8], message: &[u8]) -> [u8; 32] {
    let mut block = [0u8; 64];
    if key.len() > block.len() {
        block[..32].copy_from_slice(&Sha256::digest(key));
    } else {
        block[..key.len()].copy_from_slice(key);
    }
    let inner = Sha256::new()
        .chain_update(block.map(|b| b ^ 0x36))
        .chain_update(message)
        .finalize();
    Sha256::new()
        .chain_update(block.map(|b| b ^ 0x5c))
        .chain_update(inner)
        .finalize()
        .into()
}

fn verify(key: &[u8], body: &[u8], signature: &str) -> bool {
    let Ok(tag) = STANDARD.decode(signature) else {
        return false;
    };
    !key.is_empty() && tag.len() == 32 && bool::from(hmac_sha256(key, body).ct_eq(&tag))
}

/// Keyed erasure receipt: the log cannot be reversed to a customer ID without the secret.
fn erasure_receipt(key: &[u8], customer: i64) -> String {
    hmac_sha256(key, customer.to_string().as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// Drops trailing line endings left by secret managers and `echo`; fails closed when empty.
fn webhook_secret(value: Option<String>) -> Option<Vec<u8>> {
    let value = value?;
    let value = value.trim_end_matches(['\r', '\n']);
    (!value.trim().is_empty()).then(|| value.as_bytes().to_vec())
}

fn hash(value: &str) -> String {
    format!("{:x}", Sha256::digest(value.as_bytes()))
}

fn private_dir(path: &Path) -> Internal<File> {
    refuse_symlink_components(path)?;
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(path)?;
    let dir = File::options()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(path)?;
    dir.set_permissions(fs::Permissions::from_mode(0o700))?;
    Ok(dir)
}

#[derive(Default)]
struct Queue {
    owner: Option<File>,
    pending: VecDeque<(u64, String)>,
    ids: HashSet<String>,
    processed: u64,
    duplicates: u64,
    consecutive_flush_failures: u64,
    last_flush_error: Option<&'static str>,
}

impl Queue {
    fn open(&mut self, dir: &Path) -> Internal<()> {
        refuse_symlink_components(&dir.join("seen"))?;
        if self.owner.is_some() {
            return Ok(());
        }
        let parent = dir.parent().ok_or("invalid spool")?;
        let root = private_dir(parent)?;
        let owner = private_dir(dir)?;
        fs2::FileExt::try_lock_exclusive(&owner)?;
        private_dir(&dir.join("seen"))?;
        let mut pending = Vec::new();
        for file in fs::read_dir(dir)? {
            let file = file?;
            let name = file.file_name();
            let name = name.to_str().ok_or("invalid spool name")?;
            if let Some(stem) = name.strip_suffix(".ndjson") {
                let (seq, id) = stem.split_once('-').ok_or("invalid spool entry")?;
                if !file.file_type()?.is_file()
                    || id.len() != 64
                    || !id.bytes().all(|b| b.is_ascii_hexdigit())
                {
                    return Err("unsafe spool entry".into());
                }
                pending.push((seq.parse::<u64>()?, id.to_owned()));
            } else if name.starts_with('.')
                && name.contains(".ndjson.tmp-")
                && file.file_type()?.is_file()
            {
                fs::remove_file(file.path())?;
            }
        }
        pending.sort_unstable();
        owner.sync_all()?;
        root.sync_all()?;
        File::open(parent.parent().ok_or("missing state root")?)?.sync_all()?;
        self.ids = pending.iter().map(|(_, id)| id.clone()).collect();
        self.pending = pending.into();
        self.owner = Some(owner);
        Ok(())
    }

    fn land(&mut self, dir: &Path, id: String, line: &[u8]) -> Internal<()> {
        self.open(dir)?;
        let marker = dir.join("seen").join(&id);
        refuse_symlink_components(&marker)?;
        if self.ids.contains(&id) || marker.try_exists()? {
            self.owner.as_ref().ok_or("missing spool")?.sync_all()?;
            self.duplicates += 1;
            return Ok(());
        }
        let seq = self
            .pending
            .back()
            .map_or(Some(1), |(n, _)| n.checked_add(1))
            .ok_or("queue full")?;
        atomic_write_0600(&dir.join(format!("{seq}-{id}.ndjson")), line)?;
        self.ids.insert(id.clone());
        self.pending.push_back((seq, id));
        self.owner.as_ref().ok_or("missing spool")?.sync_all()?;
        Ok(())
    }
}

struct Destination {
    state_root: PathBuf,
    dir: PathBuf,
    db: PathBuf,
    connector: String,
    dataset: String,
}

#[derive(Clone)]
pub(crate) struct Receiver {
    key: Arc<[u8]>,
    target: Arc<Destination>,
    queue: Arc<Mutex<Queue>>,
}

impl Receiver {
    pub(crate) fn new(args: &WebhookServeArgs, key: Vec<u8>) -> Result<Self, String> {
        if !args.addr.ip().is_loopback() && !args.allow_non_loopback {
            return Err("non-loopback address requires --allow-non-loopback".into());
        }
        if key.is_empty() || args.flush_interval_ms == 0 {
            return Err("missing webhook secret or invalid flush interval".into());
        }
        let bytes =
            read_regular_file_bounded(&args.manifest, archway_data_manifest::MAX_MANIFEST_BYTES)
                .map_err(|_| "cannot read webhook manifest")?;
        let doc: Value = serde_json::from_slice(&bytes).map_err(|_| "invalid webhook manifest")?;
        for field in ["state_root", "work_root"] {
            let path = doc[field].as_str().ok_or("missing webhook path")?;
            refuse_symlink_components(&archway_data_core::fs_safe::expand_user(path))
                .map_err(|_| "unsafe webhook path")?;
        }
        let manifest = load_manifest(&args.manifest).map_err(|_| "invalid webhook manifest")?;
        validate_connector_lock_name(&args.connector).map_err(|_| "invalid connector name")?;
        let connector = manifest
            .connector(&args.connector)
            .filter(|c| c.enabled)
            .ok_or("webhook connector missing or disabled")?;
        let db = connector_db_path(&manifest, connector).map_err(|_| "invalid raw database")?;
        let dir = manifest.state_root.join("webhooks").join(&args.connector);
        refuse_symlink_components(&dir).map_err(|_| "unsafe webhook spool")?;
        let mut queue = Queue::default();
        if dir
            .try_exists()
            .map_err(|_| "cannot inspect webhook spool")?
        {
            queue
                .open(&dir)
                .map_err(|_| "cannot recover or lock webhook spool")?;
        }
        let target = Destination {
            dir,
            db,
            connector: args.connector.clone(),
            dataset: connector.dataset_name.clone(),
            state_root: manifest.state_root,
        };
        Ok(Self {
            key: key.into(),
            target: Arc::new(target),
            queue: Arc::new(Mutex::new(queue)),
        })
    }

    pub(crate) fn router(&self) -> Router {
        Router::new()
            .route("/webhooks/shopify", post(receive))
            .route("/healthz", get(health))
            .layer(DefaultBodyLimit::max(1024 * 1024))
            .layer(middleware::map_response(
                |mut response: Response| async move {
                    let h = response.headers_mut();
                    h.insert(
                        header::X_CONTENT_TYPE_OPTIONS,
                        HeaderValue::from_static("nosniff"),
                    );
                    h.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
                    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
                    response
                },
            ))
            .with_state(self.clone())
    }

    pub(crate) fn flush(&self) -> Result<(), String> {
        let result = self.merge_pending();
        if let Ok(mut queue) = self.queue.lock() {
            match result {
                Ok(()) => {
                    queue.consecutive_flush_failures = 0;
                    queue.last_flush_error = None;
                }
                Err(code) => {
                    queue.consecutive_flush_failures =
                        queue.consecutive_flush_failures.saturating_add(1);
                    queue.last_flush_error = Some(code);
                }
            }
        }
        result.map_err(|_| "webhook flush failed; pending deliveries retained".into())
    }

    fn pending_count(&self) -> Internal<usize> {
        Ok(self
            .queue
            .lock()
            .map_err(|_| "queue unavailable")?
            .pending
            .len())
    }

    /// Returns a fixed diagnostic code on failure; never raw error text.
    fn merge_pending(&self) -> Result<(), &'static str> {
        let t = &self.target;
        if self.pending_count().map_err(|_| "queue_unavailable")? == 0 {
            return Ok(());
        }
        let _connector = ConnectorLock::acquire(&t.state_root, &t.connector)
            .map_err(|_| "connector_lock_unavailable")?;
        // Judge the generation these writes apply on top of before touching it.
        let base = base_provenance(t).map_err(|_| "generation_check_failed")?;
        let (_writer, mut db) = self.open_raw().map_err(|_| "raw_database_unavailable")?;
        let catalog: String = db
            .query_row("SELECT current_database()", [], |r| r.get(0))
            .map_err(|_| "raw_database_unavailable")?;
        let schema = format!(r#""{}"."{}""#, catalog.replace('"', "\"\""), t.dataset);
        let tx = db.transaction().map_err(|_| "raw_database_unavailable")?;
        let salt = setup(&tx, &schema, &t.dataset).map_err(|_| "schema_incompatible")?;
        tx.commit().map_err(|_| "schema_incompatible")?;
        let ctx = Ctx {
            schema: &schema,
            dataset: &t.dataset,
            key: &self.key,
            salt: &salt,
        };
        self.merge_batches(&mut db, &ctx)
            .map_err(|_| "merge_failed")?;
        // The recorded digest must cover the whole content: no WAL left behind.
        db.execute_batch("CHECKPOINT;")
            .map_err(|_| "merge_failed")?;
        db.close().map_err(|_| "merge_failed")?;
        record_generation(t, &base, "webhook").map_err(|_| "generation_record_failed")
    }

    fn open_raw(&self) -> Internal<(OperationLock, Connection)> {
        let t = &self.target;
        refuse_symlink_components(&t.db)?;
        private_dir(t.db.parent().ok_or("missing raw directory")?)?;
        let writer = OperationLock::acquire_exclusive(&t.db, Duration::ZERO)?;
        protect_duckdb_files(&t.db)?;
        let config = Config::default()
            .threads(1)?
            .enable_external_access(false)?
            .with("allow_persistent_secrets", "false")?
            .with("autoinstall_known_extensions", "false")?
            .with("autoload_known_extensions", "false")?
            .with("storage_compatibility_version", "v1.4.0")?;
        let db = Connection::open_with_flags(&t.db, config)?;
        protect_duckdb_files(&t.db)?;
        Ok((writer, db))
    }

    fn merge_batches(&self, db: &mut Connection, ctx: &Ctx) -> Internal<()> {
        let t = &self.target;
        let schema = ctx.schema;
        let mut remaining = self.pending_count()?;
        while remaining > 0 {
            let batch: Vec<_> = self
                .queue
                .lock()
                .map_err(|_| "queue unavailable")?
                .pending
                .iter()
                .take(remaining.min(BATCH))
                .cloned()
                .collect();
            let tx = db.transaction()?;
            let previously_committed = tx
                .prepare(&format!(
                    "SELECT delivery_hash FROM {schema}._archway_webhook_batch"
                ))?
                .query_map([], |r| r.get::<_, String>(0))?
                .collect::<duckdb::Result<HashSet<_>>>()?;
            tx.execute_batch(&format!("DELETE FROM {schema}._archway_webhook_batch"))?;
            refuse_symlink_components(&t.dir.join("seen"))?;
            for (seq, id) in &batch {
                let path = t.dir.join(format!("{seq}-{id}.ndjson"));
                let bytes = read_regular_file_bounded(&path, LIMIT * 2)?;
                let doc: Value = serde_json::from_slice(&bytes)?;
                let event =
                    Event::parse(doc["topic"].as_str().ok_or("missing topic")?, &doc["body"])
                        .ok_or("invalid pending event")?;
                if !previously_committed.contains(id) {
                    event.apply(&tx, ctx)?;
                }
                tx.execute(
                    &format!("INSERT INTO {schema}._archway_webhook_batch VALUES (?)"),
                    [id],
                )?;
            }
            tx.commit()?;
            db.execute_batch("CHECKPOINT")?;
            protect_duckdb_files(&t.db)?;
            let seen = t.dir.join("seen");
            refuse_symlink_components(&seen)?;
            for (_, id) in &batch {
                atomic_write_0600(&seen.join(id), b"")?;
            }
            File::open(seen)?.sync_all()?;
            let mut queue = self.queue.lock().map_err(|_| "queue unavailable")?;
            for (seq, id) in batch {
                fs::remove_file(t.dir.join(format!("{seq}-{id}.ndjson")))?;
                queue.pending.pop_front();
                queue.ids.remove(&id);
                queue.processed += 1;
                remaining -= 1;
            }
            queue.owner.as_ref().ok_or("missing spool")?.sync_all()?;
        }
        Ok(())
    }
}

fn single<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    let mut values = headers.get_all(name).iter();
    let value = values.next()?.to_str().ok()?;
    (values.next().is_none() && !value.trim().is_empty()).then_some(value)
}

async fn receive(State(receiver): State<Receiver>, headers: HeaderMap, body: Bytes) -> StatusCode {
    if !single(&headers, "x-shopify-hmac-sha256").is_some_and(|s| verify(&receiver.key, &body, s)) {
        return StatusCode::UNAUTHORIZED;
    }
    let (Some(topic), Some(id)) = (
        single(&headers, "x-shopify-topic"),
        single(&headers, "x-shopify-webhook-id"),
    ) else {
        return StatusCode::BAD_REQUEST;
    };
    let Ok(payload) = serde_json::from_slice::<Value>(&body) else {
        return StatusCode::BAD_REQUEST;
    };
    let payload = match Event::parse(topic, &payload) {
        Some(Event::Redact { customer, orders }) => {
            json!({"customer_id":customer,"orders_to_redact":orders})
        }
        Some(_) => payload,
        None => return StatusCode::BAD_REQUEST,
    };
    let id = hash(id);
    let line = format!("{}\n", json!({"topic":topic,"body":payload}));
    if line.len() > LIMIT * 2 {
        return StatusCode::BAD_REQUEST;
    }
    let landed = tokio::task::spawn_blocking(move || {
        receiver
            .queue
            .lock()
            .map_err(|_| "queue unavailable")?
            .land(&receiver.target.dir, id, line.as_bytes())
    })
    .await;
    match landed {
        Ok(Ok(())) => StatusCode::OK,
        _ => StatusCode::SERVICE_UNAVAILABLE,
    }
}

async fn health(State(receiver): State<Receiver>) -> Response {
    let Ok(queue) = receiver.queue.lock() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let oldest_pending_age_seconds = queue.pending.front().and_then(|(seq, id)| {
        let landed = fs::symlink_metadata(receiver.target.dir.join(format!("{seq}-{id}.ndjson")))
            .and_then(|m| m.modified())
            .ok()?;
        Some(
            SystemTime::now()
                .duration_since(landed)
                .unwrap_or_default()
                .as_secs(),
        )
    });
    let status = if queue.consecutive_flush_failures > 0 {
        "degraded"
    } else {
        "ok"
    };
    let doc = json!({"status":status,"spool_pending":queue.pending.len(),
        "events_processed":queue.processed,"duplicates_ignored":queue.duplicates,
        "consecutive_flush_failures":queue.consecutive_flush_failures,
        "last_flush_error":queue.last_flush_error,
        "oldest_pending_age_seconds":oldest_pending_age_seconds});
    (
        [(header::CONTENT_TYPE, "application/json")],
        doc.to_string(),
    )
        .into_response()
}

pub async fn run_webhook_serve(args: WebhookServeArgs) -> Result<(), String> {
    if !is_valid_env_var_name(&args.secret_env) {
        return Err("invalid webhook secret variable name".into());
    }
    let key =
        webhook_secret(std::env::var(&args.secret_env).ok()).ok_or("missing webhook secret")?;
    let receiver = Receiver::new(&args, key)?;
    let flush = |receiver: Receiver| async move {
        tokio::task::spawn_blocking(move || receiver.flush())
            .await
            .map_err(|_| "webhook worker failed")?
    };
    if args.once {
        return flush(receiver).await;
    }
    let listener = tokio::net::TcpListener::bind(args.addr)
        .await
        .map_err(|_| "cannot bind webhook listener")?;
    let mut terminate = signal(SignalKind::terminate()).map_err(|_| "cannot register SIGTERM")?;
    let mut interrupt = signal(SignalKind::interrupt()).map_err(|_| "cannot register SIGINT")?;
    let server = axum::serve(listener, receiver.router())
        .with_graceful_shutdown(async move {
            tokio::select! { _ = terminate.recv() => (), _ = interrupt.recv() => () }
        })
        .into_future();
    let mut server = tokio::spawn(server);
    let interval = Duration::from_millis(args.flush_interval_ms);
    let result = loop {
        tokio::select! {
            result = &mut server => break result.map_err(|_| "webhook listener failed")?,
            _ = tokio::time::sleep(interval) => {
                if flush(receiver.clone()).await.is_err() {
                    eprintln!("webhook flush deferred; pending deliveries retained");
                }
            }
        }
    };
    flush(receiver).await?;
    result.map_err(|_| "webhook listener failed".into())
}

const MONEY: &str = "DECIMAL(18,4)";
const COMMON: &[(&str, &str)] = &[
    ("id", "BIGINT"),
    ("_archway_pk", "VARCHAR"),
    ("_archway_raw_json", "VARCHAR"),
    ("_archway_cursor", "VARCHAR"),
    ("_archway_extracted_at", "VARCHAR"),
];
const ORDERS: &[(&str, &str)] = &[
    ("_archway_redacted", "BOOLEAN"),
    ("customer_id", "BIGINT"),
    ("email", "VARCHAR"),
    ("phone", "VARCHAR"),
    ("first_name", "VARCHAR"),
    ("last_name", "VARCHAR"),
    ("note", "VARCHAR"),
    ("financial_status", "VARCHAR"),
    ("currency", "VARCHAR"),
    ("created_at", "TIMESTAMPTZ"),
    ("updated_at", "TIMESTAMPTZ"),
    ("cancelled_at", "TIMESTAMPTZ"),
    ("total_price", MONEY),
    ("subtotal_price", MONEY),
    ("total_tax", MONEY),
    ("total_discounts", MONEY),
    ("total_shipping_price", MONEY),
    ("total_refunded", MONEY),
    ("current_total_price", MONEY),
    ("current_subtotal_price", MONEY),
    ("current_total_discounts", MONEY),
    ("current_total_tax", MONEY),
];
const REFUNDS: &[(&str, &str)] = &[
    ("order_id", "BIGINT"),
    ("note", "VARCHAR"),
    ("amount", MONEY),
    ("total_refunded", MONEY),
    ("created_at", "TIMESTAMPTZ"),
    ("processed_at", "TIMESTAMPTZ"),
    ("currency", "VARCHAR"),
];
const CUSTOMERS: &[(&str, &str)] = &[
    ("email", "VARCHAR"),
    ("phone", "VARCHAR"),
    ("first_name", "VARCHAR"),
    ("last_name", "VARCHAR"),
];

/// The provenance webhook writes inherit: verified only when the raw database is exactly
/// the last recorded generation and that generation descends from a complete sync. A
/// webhook never establishes a verified generation on its own.
fn base_provenance(t: &Destination) -> Internal<crate::generation::Provenance> {
    let ledger = archway_data_ledger::SyncLedger::open_read_only(&t.state_root)?;
    Ok(crate::generation::inherited_provenance(
        &ledger,
        &t.connector,
        &t.db,
        None,
    )?)
}

/// Record the raw database written in place by `source` (`webhook`) as the
/// connector's current generation, so a standalone `publish` still verifies it.
fn record_generation(
    t: &Destination,
    base: &crate::generation::Provenance,
    source: &str,
) -> Internal<()> {
    let ledger = archway_data_ledger::SyncLedger::open(&t.state_root)?;
    crate::generation::record_generation(
        &ledger,
        &t.connector,
        &format!("{source}-{}", chrono::Utc::now().format("%Y%m%dT%H%M%SZ")),
        source,
        &t.db,
        None,
        base,
    )?;
    Ok(())
}

// Test-only fault injection: stop right after the rename, before the ledger write, as a
// crash there would.
#[cfg(test)]
thread_local! {
    pub(crate) static CRASH_BEFORE_LEDGER: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

/// `<stem>.<suffix>` beside the raw database (the native loader's naming).
fn beside(db: &Path, suffix: &str) -> Result<PathBuf, String> {
    let name = db
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or("invalid raw database name")?;
    let stem = name.strip_suffix(".duckdb").unwrap_or(name);
    let path = db.with_file_name(format!("{stem}.{suffix}"));
    refuse_symlink_components(&path).map_err(|_| "unsafe raw database path")?;
    Ok(path)
}

fn wal_of(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".wal");
    PathBuf::from(name)
}

fn remove_db_files(path: &Path) {
    let _ = fs::remove_file(path);
    let _ = fs::remove_file(wal_of(path));
}

fn writable_config() -> Result<Config, String> {
    Config::default()
        .threads(1)
        .and_then(|c| c.enable_external_access(false))
        .and_then(|c| c.with("allow_persistent_secrets", "false"))
        .and_then(|c| c.with("autoinstall_known_extensions", "false"))
        .and_then(|c| c.with("autoload_known_extensions", "false"))
        .and_then(|c| c.with("storage_compatibility_version", "v1.4.0"))
        .map_err(|_| "raw database unavailable".into())
}

/// Merge committed frames of the raw database's own WAL into its file, so replacing the
/// file never orphans a committed write or leaves a WAL that belongs to another file.
fn flush_raw_wal(db: &Path) -> Result<(), String> {
    let wal = wal_of(db);
    match fs::symlink_metadata(&wal) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(_) => return Err("cannot inspect raw database".into()),
        Ok(meta) if !meta.file_type().is_file() => return Err("unsafe raw database path".into()),
        Ok(_) => {}
    }
    if crate::generation::has_wal(db) {
        let conn = Connection::open_with_flags(db, writable_config()?)
            .map_err(|_| "raw database unavailable")?;
        conn.execute_batch("FORCE CHECKPOINT;")
            .map_err(|_| "cannot checkpoint raw database")?;
        conn.close().map_err(|_| "cannot close raw database")?;
        if crate::generation::has_wal(db) {
            return Err("cannot checkpoint raw database".into());
        }
    }
    match fs::remove_file(&wal) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
            Err("cannot checkpoint raw database".into())
        }
        _ => Ok(()),
    }
}

/// Copy the raw database into a fresh private `stage`, record the verifier there,
/// checkpoint, close and flush it; returns the stage's SHA-256. Production is untouched
/// (apart from merging its own committed WAL frames into it).
fn stage_legacy_key_check(
    t: &Destination,
    stage: &Path,
    key: &archway_data_rest::LegacyErasureKey,
    customer: &str,
) -> Result<String, String> {
    flush_raw_wal(&t.db)?;
    remove_db_files(stage);
    let staged = (|| -> Result<String, String> {
        {
            let mut src = File::open(&t.db).map_err(|_| "cannot read raw database")?;
            let mut dst = File::options()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .custom_flags(libc::O_NOFOLLOW)
                .open(stage)
                .map_err(|_| "cannot stage raw database")?;
            std::io::copy(&mut src, &mut dst).map_err(|_| "cannot stage raw database")?;
            dst.sync_all().map_err(|_| "cannot stage raw database")?;
        }
        let db = Connection::open_with_flags(stage, writable_config()?)
            .map_err(|_| "raw database unavailable")?;
        protect_duckdb_files(stage).map_err(|_| "raw database unavailable")?;
        let recorded = archway_data_rest::record_legacy_key_check(&db, &t.dataset, key, customer)
            .map_err(|_| "cannot record legacy key check")?;
        if !recorded {
            return Err(LEGACY_KEY_MISMATCH.into());
        }
        // The recorded digest must cover the whole content: no WAL left behind.
        db.execute_batch("CHECKPOINT;")
            .map_err(|_| "cannot checkpoint raw database")?;
        db.close().map_err(|_| "cannot close raw database")?;
        if crate::generation::has_wal(stage) {
            return Err("cannot checkpoint raw database".into());
        }
        let _ = fs::remove_file(wal_of(stage));
        File::open(stage)
            .and_then(|f| f.sync_all())
            .map_err(|_| "cannot stage raw database")?;
        crate::generation::file_sha256(stage)
    })();
    if staged.is_err() {
        remove_db_files(stage);
    }
    staged
}

fn sync_dir_of(path: &Path) -> Result<(), String> {
    File::open(path.parent().ok_or("missing raw directory")?)
        .and_then(|d| d.sync_all())
        .map_err(|_| "cannot flush raw directory".into())
}

/// Durably write the promotion intent (fsynced, directory fsynced), then `rename(2)` the
/// stage over the raw database and fsync the directory. A failure before the rename
/// removes the stage and the intent, leaving the raw database as it was.
fn install_erasure(
    t: &Destination,
    stage: &Path,
    base: &crate::generation::Provenance,
    run_id: &str,
    sha: &str,
) -> Result<(), String> {
    let intent = beside(&t.db, "promote-intent.json")?;
    let doc = json!({
        "connector": t.connector,
        "source": "erasure",
        "run_id": run_id,
        "sha256": sha,
        "account_id": base.account_id,
        "spec_sha256": base.spec_sha256,
        "complete_sync_verified": base.verified,
    });
    let abort = |e: &str| {
        let _ = fs::remove_file(&intent);
        remove_db_files(stage);
        e.to_owned()
    };
    atomic_write_0600(&intent, doc.to_string().as_bytes())
        .map_err(|_| abort("cannot write the promotion intent"))?;
    sync_dir_of(&intent).map_err(|e| abort(&e))?;
    fs::rename(stage, &t.db).map_err(|_| abort("cannot install raw database"))?;
    sync_dir_of(&t.db)
}

/// Record the installed generation, then remove the intent (until the ledger write
/// succeeded, the intent is what lets a restart record it).
fn finish_erasure(
    t: &Destination,
    provenance: &crate::generation::Provenance,
    run_id: &str,
    sha: String,
) -> Result<(), String> {
    let ledger = archway_data_ledger::SyncLedger::open(&t.state_root)
        .map_err(|_| "generation record failed")?;
    crate::generation::record_generation(
        &ledger,
        &t.connector,
        run_id,
        "erasure",
        &t.db,
        Some(sha),
        provenance,
    )
    .map_err(|_| "generation record failed")?;
    let _ = fs::remove_file(beside(&t.db, "promote-intent.json")?);
    Ok(())
}

/// Finish a promotion a crash interrupted between its rename and its ledger write: when
/// the raw database is exactly the digest its intent names (and carries no WAL), record
/// that generation with the intent's provenance and drop the intent. An intent the raw
/// database does not match (a crash before the rename) is dropped, with any leftover
/// stage, without recording anything. An intent that cannot be read, is not a complete,
/// exactly typed intent, or names another connector or a non-erasure promotion is kept
/// untouched and fails the command: the native loader reconciles its own intents.
fn reconcile_erasure_intent(t: &Destination) -> Result<(), String> {
    const KEPT: &str = "the promotion intent is unreadable or malformed; it was kept for recovery";
    let path = beside(&t.db, "promote-intent.json")?;
    match fs::symlink_metadata(&path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            remove_db_files(&beside(&t.db, "erasure-stage.duckdb")?);
            return Ok(());
        }
        Err(_) => return Err(KEPT.into()),
        Ok(_) => {}
    }
    let bytes = read_regular_file_bounded(&path, 1 << 20).map_err(|_| KEPT)?;
    let doc = std::str::from_utf8(&bytes)
        .ok()
        .and_then(|text| archway_data_core::json_strict::parse_unique_json(text).ok())
        .ok_or(KEPT)?;
    let doc = doc.as_object().ok_or(KEPT)?;
    const KEYS: [&str; 7] = [
        "connector",
        "source",
        "run_id",
        "sha256",
        "account_id",
        "spec_sha256",
        "complete_sync_verified",
    ];
    let digest = |v: &Value| {
        v.as_str()
            .filter(|s| s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')))
            .map(str::to_owned)
    };
    let text = |v: &Value| v.as_str().filter(|s| !s.is_empty()).map(str::to_owned);
    let nullable = |v: &Value, parse: &dyn Fn(&Value) -> Option<String>| {
        if v.is_null() {
            Some(None)
        } else {
            parse(v).map(Some)
        }
    };
    if doc.len() != KEYS.len() || !KEYS.iter().all(|k| doc.contains_key(*k)) {
        return Err(KEPT.into());
    }
    let (
        Some(connector),
        Some(source),
        Some(run_id),
        Some(sha),
        Some(account_id),
        Some(spec),
        Some(verified),
    ) = (
        text(&doc["connector"]),
        text(&doc["source"]),
        text(&doc["run_id"]),
        digest(&doc["sha256"]),
        nullable(&doc["account_id"], &text),
        nullable(&doc["spec_sha256"], &digest),
        doc["complete_sync_verified"].as_bool(),
    )
    else {
        return Err(KEPT.into());
    };
    if connector != t.connector || source != "erasure" {
        return Err(
            "a pending promotion intent of another run must be reconciled by sync, backfill \
             or publish first; it was kept for recovery"
                .into(),
        );
    }
    let installed = crate::generation::fingerprint(&t.db)?.is_some()
        && !crate::generation::has_wal(&t.db)
        && crate::generation::file_sha256(&t.db)? == sha;
    if installed {
        let provenance = crate::generation::Provenance {
            verified,
            account_id,
            spec_sha256: spec,
        };
        return finish_erasure(t, &provenance, &run_id, sha);
    }
    // The raw database is not the generation the intent names: its rename never happened.
    fs::remove_file(&path).map_err(|_| "cannot clear the promotion intent")?;
    remove_db_files(&beside(&t.db, "erasure-stage.duckdb")?);
    Ok(())
}

/// Salted digest of an ID column, equal to `archway_data_rest::erasure_digest`.
fn digest_sql(salt: &str, kind: &str, column: &str) -> String {
    format!("sha256('{salt}:{kind}:' || CAST({column} AS VARCHAR))")
}

fn setup(db: &Connection, schema: &str, dataset: &str) -> Internal<String> {
    db.execute_batch(&format!(
        "CREATE SCHEMA IF NOT EXISTS {schema};
         CREATE TABLE IF NOT EXISTS {schema}._archway_webhook_batch(delivery_hash VARCHAR NOT NULL);
         CREATE TABLE IF NOT EXISTS {schema}._archway_erasure_log(
            customer_id_hash VARCHAR PRIMARY KEY, erased_at TIMESTAMPTZ NOT NULL);"
    ))?;
    // The salted registry REST loads consult, so a replayed snapshot stays erased.
    let salt = archway_data_rest::ensure_erasure_registry(db, dataset)
        .map_err(|_| "cannot prepare erasure registry")?;
    if !salt.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err("invalid erasure salt".into());
    }
    for (table, columns) in [
        ("orders", ORDERS),
        ("refunds", REFUNDS),
        ("customers", CUSTOMERS),
    ] {
        let target = format!("{schema}.{table}");
        let definitions = COMMON
            .iter()
            .chain(columns)
            .map(|&(name, ty)| format!("{name} {}", column_type(table == "refunds", name, ty)))
            .collect::<Vec<_>>()
            .join(", ");
        db.execute_batch(&format!(
            "CREATE TABLE IF NOT EXISTS {target} ({definitions})"
        ))?;
        let mut describe = db.prepare(&format!("DESCRIBE {target}"))?;
        let existing = describe
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
            .collect::<duckdb::Result<std::collections::HashMap<_, _>>>()?;
        for &(name, ty) in COMMON.iter().chain(columns) {
            let ty = column_type(table == "refunds", name, ty);
            match existing.get(name) {
                None => {
                    db.execute_batch(&format!("ALTER TABLE {target} ADD COLUMN {name} {ty}"))?
                }
                Some(actual) if ty == MONEY && actual != MONEY => {
                    return Err("incompatible money column".into());
                }
                _ => {}
            }
        }
        if table == "refunds" {
            migrate_refund_ids(db, &target, existing.get("id").map(String::as_str))?;
        }
    }
    Ok(salt)
}

/// Converts legacy numeric refund IDs (an integer column or bare digit strings) to GIDs.
fn migrate_refund_ids(db: &Connection, target: &str, actual: Option<&str>) -> Internal<()> {
    let integer = matches!(
        actual,
        Some(
            "TINYINT"
                | "SMALLINT"
                | "INTEGER"
                | "BIGINT"
                | "HUGEINT"
                | "UTINYINT"
                | "USMALLINT"
                | "UINTEGER"
                | "UBIGINT"
                | "UHUGEINT"
        )
    );
    if integer {
        db.execute_batch(&format!(
            "ALTER TABLE {target} ALTER COLUMN id SET DATA TYPE VARCHAR
             USING CASE WHEN id IS NULL THEN NULL ELSE '{REFUND_GID}' || CAST(id AS VARCHAR) END"
        ))?;
    } else if actual.is_none_or(|t| t == "VARCHAR") {
        db.execute_batch(&format!(
            "UPDATE {target} SET id = '{REFUND_GID}' || id WHERE regexp_full_match(id, '[0-9]+')"
        ))?;
    }
    Ok(())
}

/// Refund IDs are Shopify GraphQL GIDs, matching connector-loaded rows.
fn column_type<'a>(refund: bool, name: &str, ty: &'a str) -> &'a str {
    if refund && name == "id" {
        "VARCHAR"
    } else {
        ty
    }
}

const REFUND_GID: &str = "gid://shopify/Refund/";

fn integer(value: &Value) -> Option<i64> {
    value
        .as_i64()
        .or_else(|| value.as_str()?.parse().ok())
        .filter(|v| *v > 0)
}

fn money_ten_thousandths(value: &Value) -> Option<i64> {
    let number = match value {
        Value::Number(n) => n.to_string(),
        Value::String(s) => s.clone(),
        _ => return None,
    };
    let unsigned = number.strip_prefix('-').unwrap_or(&number);
    if unsigned.ends_with('.') {
        return None;
    }
    let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    if whole.is_empty()
        || !whole.bytes().all(|b| b.is_ascii_digit())
        || fraction.len() > 4
        || !fraction.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let scaled: i64 = format!("{whole}{fraction:0<4}").parse().ok()?;
    (scaled < 1_000_000_000_000_000_000).then_some(if number.starts_with('-') {
        -scaled
    } else {
        scaled
    })
}

fn amount_string(scaled: i64) -> String {
    let sign = if scaled < 0 { "-" } else { "" };
    format!(
        "{sign}{}.{:04}",
        scaled.unsigned_abs() / 10000,
        scaled.unsigned_abs() % 10000
    )
}

fn refund_amount(body: &Value) -> Option<i64> {
    if let Some(value) = body.get("amount").or_else(|| body.get("total_refunded")) {
        return money_ten_thousandths(value);
    }
    let mut sum = 0i64;
    for txn in body.get("transactions")?.as_array()? {
        if txn.get("kind").is_none_or(|v| v == "refund")
            && txn.get("status").is_none_or(|v| v == "success")
        {
            sum = sum.checked_add(money_ten_thousandths(&txn["amount"])?)?;
        }
    }
    (sum.unsigned_abs() < 1_000_000_000_000_000_000).then_some(sum)
}

enum Event {
    Order(Value),
    Refund(Value),
    Redact { customer: i64, orders: Vec<i64> },
}

impl Event {
    fn parse(topic: &str, body: &Value) -> Option<Self> {
        let columns = match topic {
            "customers/redact" => {
                if body.get("id").is_some() {
                    return None;
                }
                let customer =
                    integer(&body["customer"]["id"]).or_else(|| integer(&body["customer_id"]))?;
                // Required so a replayed customers/data_request body cannot pass as a redaction.
                let orders = body
                    .get("orders_to_redact")?
                    .as_array()?
                    .iter()
                    .map(integer)
                    .collect::<Option<Vec<_>>>()?;
                return Some(Self::Redact { customer, orders });
            }
            "orders/updated" | "orders/cancelled" => ORDERS,
            "refunds/create" => REFUNDS,
            _ => return None,
        };
        let mut row = json!({});
        let id = integer(&body["id"])?;
        let refund = topic == "refunds/create";
        let pk = if refund {
            let order = integer(&body["order_id"])?;
            let amount = amount_string(refund_amount(body)?);
            row["amount"] = json!(amount);
            row["total_refunded"] = json!(amount);
            row["id"] = json!(format!("{REFUND_GID}{id}"));
            json!([order.to_string(), format!("{REFUND_GID}{id}")])
        } else {
            row["id"] = json!(id);
            json!([id.to_string()])
        };
        row["_archway_pk"] = json!(pk.to_string());
        row["_archway_raw_json"] = json!(body.to_string());
        for &(name, ty) in columns {
            if name.starts_with("_archway_") {
                continue;
            }
            let value = body.get(name).or_else(|| match name {
                "customer_id" => body["customer"].get("id"),
                "email" | "phone" | "first_name" | "last_name" => body["customer"].get(name),
                "total_shipping_price" => {
                    body.pointer("/total_shipping_price_set/shop_money/amount")
                }
                _ => None,
            });
            let Some(value) = value else { continue };
            row[name] = match (ty, value) {
                (_, Value::Null) => Value::Null,
                ("BIGINT", _) => json!(integer(value)?),
                (MONEY, _) => json!(amount_string(money_ten_thousandths(value)?)),
                ("TIMESTAMPTZ", _) => json!(
                    chrono::DateTime::parse_from_rfc3339(value.as_str()?)
                        .ok()?
                        .to_rfc3339()
                ),
                _ => json!(value.as_str()?),
            };
        }
        Some(if refund {
            Self::Refund(row)
        } else {
            Self::Order(row)
        })
    }

    fn apply(&self, db: &Connection, ctx: &Ctx) -> Internal<()> {
        let schema = ctx.schema;
        match self {
            Self::Redact { customer, orders } => {
                db.execute(
                    &format!(
                        "DELETE FROM {schema}.customers WHERE id = ? OR _archway_pk IN (?, ?, ?)"
                    ),
                    params![
                        customer,
                        customer.to_string(),
                        json!([customer]).to_string(),
                        json!([customer.to_string()]).to_string()
                    ],
                )?;
                db.execute(
                    &format!(
                        "INSERT INTO {schema}._archway_erasure_log VALUES (?, current_timestamp)
                    ON CONFLICT (customer_id_hash) DO UPDATE SET erased_at=excluded.erased_at"
                    ),
                    [erasure_receipt(ctx.key, *customer)],
                )?;
                // The salted registry below covers this customer: the receipt is resolved,
                // so REST loads never need the secret on its account.
                archway_data_rest::resolve_legacy_receipts(
                    db,
                    ctx.dataset,
                    &[erasure_receipt(ctx.key, *customer)],
                )
                .map_err(|_| "cannot record erasure")?;
                let (owned, binds) = customer_match(db, ctx, "orders", *customer)?;
                let mut linked: Vec<String> = db
                    .prepare(&format!(
                        "SELECT DISTINCT CAST(id AS VARCHAR) FROM {schema}.orders
                        WHERE ({owned}) AND id IS NOT NULL"
                    ))?
                    .query_map(duckdb::params_from_iter(&binds), |r| r.get::<_, String>(0))?
                    .collect::<duckdb::Result<_>>()?;
                linked.extend(orders.iter().map(i64::to_string));
                archway_data_rest::record_erasure(
                    db,
                    ctx.dataset,
                    &[customer.to_string()],
                    &linked,
                )
                .map_err(|_| "cannot record erasure")?;
                let scrub = scrub_set(db, ctx, "orders", SCRUB)?;
                db.execute(
                    &format!(
                        "UPDATE {schema}.orders SET {scrub} WHERE ({owned})
                        OR {} IN (SELECT order_id_hmac FROM {schema}.{REDACTED_ORDERS})",
                        digest_sql(ctx.salt, "order", "id")
                    ),
                    duckdb::params_from_iter(&binds),
                )?;
                scrub_order_children(db, ctx, None)?;
                scrub_checkouts(db, ctx, *customer)?;
            }
            Self::Order(row) => {
                upsert(db, &format!("{schema}.orders"), row, ORDERS)?;
                // A delayed Shopify event must not restore a redacted customer's details.
                let id = row["id"].as_i64().ok_or("missing order id")?;
                if order_redacted(db, ctx, id)? {
                    let scrub = scrub_set(db, ctx, "orders", SCRUB)?;
                    db.execute(
                        &format!("UPDATE {schema}.orders SET {scrub} WHERE id=?"),
                        [id],
                    )?;
                    scrub_order_children(db, ctx, Some(id))?;
                }
            }
            Self::Refund(row) => {
                upsert(db, &format!("{schema}.refunds"), row, REFUNDS)?;
                let order = row["order_id"].as_i64().ok_or("missing refund order")?;
                if order_redacted(db, ctx, order)? {
                    scrub_order_children(db, ctx, Some(order))?;
                }
            }
        }
        Ok(())
    }
}

struct Ctx<'a> {
    schema: &'a str,
    dataset: &'a str,
    key: &'a [u8],
    /// Hex salt of the erasure registry digests.
    salt: &'a str,
}

const REDACTED_ORDERS: &str = "_archway_redacted_orders";

/// Nullable PII columns REST loads may add to orders and checkouts beyond [`SCRUB`].
const EXTRA_PII: &[&str] = &[
    "shipping_address",
    "billing_address",
    "customer_email",
    "contact_email",
];

fn columns_of(db: &Connection, ctx: &Ctx, table: &str) -> Internal<HashSet<String>> {
    Ok(db
        .prepare(
            "SELECT column_name FROM information_schema.columns
            WHERE table_catalog = current_database() AND table_schema = ? AND table_name = ?",
        )?
        .query_map([ctx.dataset, table], |r| r.get::<_, String>(0))?
        .collect::<duckdb::Result<HashSet<_>>>()?)
}

/// `base` plus `col=NULL` for every extra PII column `table` has.
fn scrub_set(db: &Connection, ctx: &Ctx, table: &str, base: &str) -> Internal<String> {
    let columns = columns_of(db, ctx, table)?;
    let mut set = base.to_owned();
    for column in EXTRA_PII.iter().filter(|c| columns.contains(**c)) {
        set.push_str(&format!(", {column}=NULL"));
    }
    Ok(set)
}

/// Clears PII on abandoned checkouts of an erased customer, when that table exists.
/// A predicate (with its bind values) matching rows of `table` owned by `customer`, by a
/// `customer_id` column or by the customer nested in the REST raw JSON (numeric id or GID).
fn customer_match(
    db: &Connection,
    ctx: &Ctx,
    table: &str,
    customer: i64,
) -> Internal<(String, Vec<String>)> {
    let columns = columns_of(db, ctx, table)?;
    let mut predicates = Vec::new();
    if columns.contains("customer_id") {
        predicates.push("CAST(customer_id AS VARCHAR) = ?");
    }
    if columns.contains("_archway_raw_json") {
        predicates.push(
            "regexp_extract(coalesce(json_extract_string(_archway_raw_json, '$.customer.id'), \
             json_extract_string(_archway_raw_json, '$.customer.legacyResourceId'), \
             json_extract_string(_archway_raw_json, '$.customer_id'), ''), '([0-9]+)$', 1) = ?",
        );
    }
    if predicates.is_empty() {
        return Ok(("false".into(), Vec::new()));
    }
    let binds = vec![customer.to_string(); predicates.len()];
    Ok((predicates.join(" OR "), binds))
}

fn scrub_checkouts(db: &Connection, ctx: &Ctx, customer: i64) -> Internal<()> {
    let columns = columns_of(db, ctx, "abandoned_checkouts")?;
    let (owned, binds) = customer_match(db, ctx, "abandoned_checkouts", customer)?;
    if binds.is_empty() {
        return Ok(());
    }
    let set = [
        "email",
        "phone",
        "note",
        "first_name",
        "last_name",
        "_archway_raw_json",
    ]
    .iter()
    .chain(EXTRA_PII)
    .filter(|c| columns.contains(**c))
    .map(|c| format!("{c}=NULL"))
    .collect::<Vec<_>>();
    if set.is_empty() {
        return Ok(());
    }
    db.execute(
        &format!(
            "UPDATE {}.abandoned_checkouts SET {} WHERE {owned}",
            ctx.schema,
            set.join(", ")
        ),
        duckdb::params_from_iter(&binds),
    )?;
    Ok(())
}

/// True when the order was redacted or belongs to an erased customer. Records the order so
/// later child events are scrubbed even if the order row is reloaded.
fn order_redacted(db: &Connection, ctx: &Ctx, order: i64) -> Internal<bool> {
    let schema = ctx.schema;
    let digest = archway_data_rest::erasure_digest(ctx.salt, "order", &order.to_string());
    let known: i64 = db.query_row(
        &format!("SELECT count(*) FROM {schema}.{REDACTED_ORDERS} WHERE order_id_hmac=?"),
        [&digest],
        |r| r.get(0),
    )?;
    if known > 0 {
        return Ok(true);
    }
    let rows = db
        .prepare(&format!(
            "SELECT customer_id, coalesce(_archway_redacted, false) FROM {schema}.orders WHERE id=?"
        ))?
        .query_map([order], |r| {
            Ok((r.get::<_, Option<i64>>(0)?, r.get::<_, bool>(1)?))
        })?
        .collect::<duckdb::Result<Vec<_>>>()?;
    let mut redacted = false;
    for (customer, flagged) in rows {
        redacted = redacted
            || flagged
            || match customer {
                Some(customer) => {
                    db.query_row(
                        &format!(
                            "SELECT (SELECT count(*) FROM {schema}._archway_erasure_log
                                WHERE customer_id_hash=?)
                              + (SELECT count(*) FROM {schema}._archway_redacted_customers
                                WHERE customer_id_hmac=?)"
                        ),
                        params![
                            erasure_receipt(ctx.key, customer),
                            archway_data_rest::erasure_digest(
                                ctx.salt,
                                "customer",
                                &customer.to_string()
                            )
                        ],
                        |r| r.get::<_, i64>(0),
                    )? > 0
                }
                None => false,
            };
    }
    if redacted {
        archway_data_rest::record_erasure(db, ctx.dataset, &[], &[order.to_string()])
            .map_err(|_| "cannot record erasure")?;
    }
    Ok(redacted)
}

/// Columns holding customer-entered or shipment PII on tables keyed by `order_id`; every
/// such table also clears `_archway_raw_json`. Fulfillments share the REST loader's list.
const CHILD_PII: &[(&str, &[&str])] = &[
    ("refunds", &["note"]),
    ("fulfillments", archway_data_rest::FULFILLMENT_PII),
];

/// Clears PII on refunds and fulfillments of redacted orders (or only `order`).
fn scrub_order_children(db: &Connection, ctx: &Ctx, order: Option<i64>) -> Internal<()> {
    let schema = ctx.schema;
    for &(table, pii) in CHILD_PII {
        let columns = columns_of(db, ctx, table)?;
        let set = pii
            .iter()
            .chain(&["_archway_raw_json"])
            .filter(|c| columns.contains(**c))
            .map(|c| format!("{c}=NULL"))
            .collect::<Vec<_>>();
        if set.is_empty() || !columns.contains("order_id") {
            continue;
        }
        db.execute(
            &format!(
                "UPDATE {schema}.{table} SET {} WHERE
                {} IN (SELECT order_id_hmac FROM {schema}.{REDACTED_ORDERS})
                AND (CAST(? AS BIGINT) IS NULL OR order_id = CAST(? AS BIGINT))",
                set.join(", "),
                digest_sql(ctx.salt, "order", "order_id")
            ),
            params![order, order],
        )?;
    }
    Ok(())
}

const SCRUB: &str = "_archway_redacted=true, email=NULL, phone=NULL, first_name=NULL, last_name=NULL, note=NULL, _archway_raw_json=NULL";

fn upsert(db: &Connection, target: &str, row: &Value, columns: &[(&str, &str)]) -> Internal<()> {
    let mut projection = Vec::new();
    let mut values = Vec::new();
    let mut updates = Vec::new();
    let mut names = Vec::new();
    let refund = row.get("order_id").is_some();
    for &(name, ty) in COMMON.iter().chain(columns) {
        let Some(value) = row.get(name) else { continue };
        let ty = column_type(refund, name, ty);
        projection.push(format!("CAST(? AS {ty}) AS {name}"));
        names.push(name);
        values.push(match value {
            Value::Null => None,
            Value::String(s) => Some(s.clone()),
            _ => Some(value.to_string()),
        });
        updates.push(match name {
            // Normalize legacy numeric refund IDs to the GraphQL GID.
            "id" if refund => "id=src.id".to_owned(),
            "id" => "id=coalesce(CAST(dst.id AS VARCHAR), CAST(src.id AS VARCHAR))".to_owned(),
            _ => format!("{name}=src.{name}"),
        });
    }
    let condition = if row["updated_at"].is_string() {
        "AND (dst.updated_at IS NULL OR src.updated_at >= dst.updated_at)"
    } else {
        ""
    };
    let id_match = if refund {
        "CAST(dst.id AS VARCHAR) IN (src.id, replace(src.id, 'gid://shopify/Refund/', ''))"
    } else {
        "dst.id = src.id"
    };
    let sql = format!(
        "MERGE INTO {target} AS dst USING (SELECT {}) AS src
         ON {id_match} OR dst._archway_pk IN (
            src._archway_pk, CAST(src.id AS VARCHAR), '[' || src.id || ']', '[\"' || src.id || '\"]')
         WHEN MATCHED {condition} THEN UPDATE SET {}
         WHEN NOT MATCHED THEN INSERT ({}) VALUES ({})",
        projection.join(", "),
        updates.join(", "),
        names.join(", "),
        names
            .iter()
            .map(|name| format!("src.{name}"))
            .collect::<Vec<_>>()
            .join(", ")
    );
    db.execute(&sql, params_from_iter(values))?;
    Ok(())
}

#[test]
fn secret_drops_only_trailing_line_endings() {
    assert_eq!(
        webhook_secret(Some("s3cret\r\n\n".into())),
        Some(b"s3cret".to_vec())
    );
    assert_eq!(
        webhook_secret(Some(" s3cret \n".into())),
        Some(b" s3cret ".to_vec())
    );
    for empty in ["", "\n", "\r\n", "  \n"] {
        assert_eq!(webhook_secret(Some(empty.into())), None);
    }
    assert_eq!(webhook_secret(None), None);
}

#[test]
fn erasure_receipt_is_keyed() {
    assert_ne!(erasure_receipt(b"a", 301), erasure_receipt(b"b", 301));
    assert_ne!(
        erasure_receipt(b"a", 301),
        format!("{:x}", Sha256::digest(b"301"))
    );
    assert_eq!(erasure_receipt(b"a", 301).len(), 64);
}

#[test]
fn rest_loader_recomputes_legacy_erasure_receipts() {
    for secret in [&b"s3cret"[..], &[0xaa; 131][..]] {
        let key = archway_data_rest::LegacyErasureKey::new(secret).unwrap();
        assert_eq!(key.receipt("301"), erasure_receipt(secret, 301));
    }
    assert!(archway_data_rest::LegacyErasureKey::new(b"").is_none());
}

#[test]
fn rfc_4231_short_and_long_keys() {
    assert!(verify(
        &[0x0b; 20],
        b"Hi There",
        "sDRMYdjbOFNcqK/OrwvxK4gdwgDJgz2nJuk3bC4yz/c="
    ));
    assert!(verify(
        &[0xaa; 131],
        b"Test Using Larger Than Block-Size Key - Hash Key First",
        "YOQxWR7gtn8Niiaqy/W3f44LxiE3KMUUBUYEDw7jf1Q="
    ));
}
