//! One-command MCP client configuration (`archway-data mcp install`).
//!
//! Registers `archway-data mcp --manifest <abs>` as a stdio MCP server with Claude Code
//! (`~/.claude.json`), Claude Desktop (`claude_desktop_config.json`), Cursor
//! (`~/.cursor/mcp.json`) or Codex (`~/.codex/config.toml`, `[mcp_servers.<name>]`).
//!
//! * Dry run by default: nothing on disk changes; the report carries the exact entry and a
//!   line diff.
//! * `write`: refuses symlinked path components, copies the previous file to a `0600`
//!   `<file>.<UTC timestamp>.bak` (never overwriting an existing backup), then replaces the
//!   file atomically with mode `0600`.
//! * Idempotent merge: only this server's `command` / `args` (and `type` for Claude Code)
//!   are managed. Other servers, other top-level settings and extra keys of this server's
//!   entry (for example `env`) are preserved. A second run reports `unchanged` and writes
//!   nothing.
//! * Codex TOML is parsed with `toml_edit` (sections, dotted keys, inline tables and
//!   multi-line strings) and edited in place from parsed spans, so comments and formatting
//!   survive; the result is re-parsed and checked before anything is written.
//! * Reports echo only installer-managed fields, never other keys such as `env`.
//!
//! No credential is ever written: the server reads credentials from the environment the
//! client launches it with.

use std::fs::{DirBuilder, OpenOptions};
use std::io::Write;
use std::ops::Range;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::str::FromStr;

use archway_data_core::{atomic_write_0600, read_regular_file_bounded, refuse_symlink_components};
use chrono::Utc;
use serde_json::{Map, Value, json};
use toml_edit::{Document, DocumentMut, InlineTable, Item, Table, Value as TomlValue};

/// Default MCP server name.
pub const DEFAULT_SERVER_NAME: &str = "archway-data";
/// Largest client configuration file read (`~/.claude.json` can grow large).
const MAX_CONFIG_BYTES: usize = 64 * 1024 * 1024;
/// Longest accepted server name.
const MAX_SERVER_NAME: usize = 64;

/// MCP client whose configuration is edited.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InstallClient {
    /// Claude Code (`~/.claude.json`) or, with `desktop`, Claude Desktop.
    Claude,
    /// Cursor (`~/.cursor/mcp.json`).
    Cursor,
    /// OpenAI Codex CLI (`~/.codex/config.toml`).
    Codex,
}

impl InstallClient {
    /// Parse `claude`, `cursor` or `codex`.
    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "claude" => Some(Self::Claude),
            "cursor" => Some(Self::Cursor),
            "codex" => Some(Self::Codex),
            _ => None,
        }
    }

    /// Stable lowercase name.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Claude => "claude",
            Self::Cursor => "cursor",
            Self::Codex => "codex",
        }
    }
}

/// Installer failure. Messages carry paths but never file contents.
#[derive(Debug, thiserror::Error)]
pub enum InstallError {
    /// Invalid options.
    #[error("invalid install options: {0}")]
    Invalid(String),
    /// The target path is unsafe (symlink component, not a regular file).
    #[error("refusing unsafe config path: {0}")]
    Unsafe(String),
    /// The existing configuration cannot be merged safely.
    #[error("cannot merge existing config: {0}")]
    Merge(String),
    /// I/O failure.
    #[error("{context}: {source}")]
    Io {
        /// What was being attempted.
        context: String,
        /// Underlying error.
        #[source]
        source: std::io::Error,
    },
}

fn io(context: impl Into<String>) -> impl FnOnce(std::io::Error) -> InstallError {
    let context = context.into();
    move |source| InstallError::Io { context, source }
}

/// What to install and where.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstallOptions {
    /// Target client.
    pub client: InstallClient,
    /// Absolute manifest path the server is pinned to.
    pub manifest_path: PathBuf,
    /// Server name (`[A-Za-z0-9_-]{1,64}`).
    pub server_name: String,
    /// Claude Desktop instead of Claude Code (only with [`InstallClient::Claude`]).
    pub desktop: bool,
    /// Explicit configuration file (overrides the client default).
    pub config_path: Option<PathBuf>,
    /// Write the file; `false` is a dry run.
    pub write: bool,
    /// Absolute path of the `archway-data` executable.
    pub command: PathBuf,
    /// Home directory used to resolve default configuration paths.
    pub home: PathBuf,
}

/// Outcome of [`install`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstallReport {
    /// Target client.
    pub client: InstallClient,
    /// Configuration file.
    pub config_path: PathBuf,
    /// `json` or `toml`.
    pub format: &'static str,
    /// Server name.
    pub server_name: String,
    /// Whether the file was (or would be) changed.
    pub changed: bool,
    /// Whether the file was written.
    pub written: bool,
    /// Whether the caller asked for a dry run (`!write`), whatever the outcome.
    pub dry_run: bool,
    /// `added`, `updated` or `unchanged` (prefixed `would_` on a dry run).
    pub status: String,
    /// Backup of the previous file, when one was written.
    pub backup_path: Option<PathBuf>,
    /// The installer-managed fields of this server's entry after the merge. Other keys of
    /// the entry (for example `env`) are preserved in the file but never echoed here.
    pub snippet: String,
    /// The installer-managed fields of this server's entry before the merge, if any.
    pub previous: Option<String>,
    /// `-`/`+` line diff of the installer-managed fields.
    pub diff: String,
    /// Other MCP servers found in the file (all preserved).
    pub other_servers: Vec<String>,
}

impl InstallReport {
    /// JSON form printed by the CLI.
    pub fn to_value(&self) -> Value {
        json!({
            "command": "mcp install",
            "client": self.client.as_str(),
            "config_path": self.config_path,
            "format": self.format,
            "server_name": self.server_name,
            "status": self.status,
            "changed": self.changed,
            "written": self.written,
            "dry_run": self.dry_run,
            "backup_path": self.backup_path,
            "snippet": self.snippet,
            "previous": self.previous,
            "diff": self.diff,
            "other_servers": self.other_servers,
            "next_step": if self.written {
                "Restart the MCP client to load the server."
            } else if self.changed {
                "Dry run: re-run with --write to apply."
            } else {
                "Already configured."
            },
        })
    }
}

/// Default configuration file of `client` under `home`.
pub fn default_config_path(
    client: InstallClient,
    desktop: bool,
    home: &Path,
) -> Result<PathBuf, InstallError> {
    if desktop && client != InstallClient::Claude {
        return Err(InstallError::Invalid(
            "--desktop applies only to --client claude".into(),
        ));
    }
    Ok(match (client, desktop) {
        (InstallClient::Claude, false) => home.join(".claude.json"),
        (InstallClient::Claude, true) if cfg!(target_os = "macos") => {
            home.join("Library/Application Support/Claude/claude_desktop_config.json")
        }
        (InstallClient::Claude, true) => home.join(".config/Claude/claude_desktop_config.json"),
        (InstallClient::Cursor, _) => home.join(".cursor/mcp.json"),
        (InstallClient::Codex, _) => home.join(".codex/config.toml"),
    })
}

fn valid_server_name(name: &str) -> bool {
    (1..=MAX_SERVER_NAME).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn utf8_path<'a>(path: &'a Path, what: &str) -> Result<&'a str, InstallError> {
    path.to_str()
        .ok_or_else(|| InstallError::Invalid(format!("{what} must be valid UTF-8")))
}

fn server_args(manifest: &str) -> Vec<String> {
    vec!["mcp".into(), "--manifest".into(), manifest.into()]
}

/// Plan the change and, when `opts.write`, apply it.
pub fn install(opts: &InstallOptions) -> Result<InstallReport, InstallError> {
    if !valid_server_name(&opts.server_name) {
        return Err(InstallError::Invalid(format!(
            "server name must match [A-Za-z0-9_-]{{1,{MAX_SERVER_NAME}}}"
        )));
    }
    for (path, what) in [
        (&opts.manifest_path, "manifest path"),
        (&opts.command, "command"),
    ] {
        if !path.is_absolute() {
            return Err(InstallError::Invalid(format!("{what} must be absolute")));
        }
    }
    let manifest = utf8_path(&opts.manifest_path, "manifest path")?;
    let command = utf8_path(&opts.command, "command")?;
    let default = default_config_path(opts.client, opts.desktop, &opts.home)?;
    let path = opts.config_path.clone().unwrap_or(default);
    if !path.is_absolute() {
        return Err(InstallError::Invalid("config path must be absolute".into()));
    }
    let unsafe_path = |_| {
        InstallError::Unsafe(format!(
            "{} must not be or traverse a symlink",
            path.display()
        ))
    };
    refuse_symlink_components(&path).map_err(unsafe_path)?;
    let existing = match std::fs::symlink_metadata(&path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(io(format!("cannot inspect {}", path.display()))(e)),
        Ok(m) if !m.is_file() => {
            return Err(InstallError::Unsafe(format!(
                "{} is not a regular file",
                path.display()
            )));
        }
        Ok(_) => Some(
            read_regular_file_bounded(&path, MAX_CONFIG_BYTES).map_err(|e| {
                InstallError::Unsafe(format!("cannot read {}: {e}", path.display()))
            })?,
        ),
    };
    let old_text = match &existing {
        None => String::new(),
        Some(bytes) => String::from_utf8(bytes.clone())
            .map_err(|_| InstallError::Merge(format!("{} is not UTF-8", path.display())))?,
    };
    let args = server_args(manifest);
    let plan = match opts.client {
        InstallClient::Codex => plan_toml(&old_text, &opts.server_name, command, &args)?,
        client => plan_json(
            &old_text,
            &opts.server_name,
            command,
            &args,
            client == InstallClient::Claude && !opts.desktop,
        )?,
    };
    let changed = plan.new_text != old_text;
    let mut backup_path = None;
    if opts.write && changed {
        if let Some(bytes) = &existing {
            backup_path = Some(write_backup(&path, bytes)?);
        }
        if let Some(parent) = path.parent() {
            DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(parent)
                .map_err(io(format!("cannot create {}", parent.display())))?;
        }
        refuse_symlink_components(&path).map_err(unsafe_path)?;
        atomic_write_0600(&path, plan.new_text.as_bytes())
            .map_err(|e| InstallError::Unsafe(format!("cannot write {}: {e}", path.display())))?;
    }
    let verb = match (&plan.previous, changed) {
        (_, false) => "unchanged",
        (None, true) => "added",
        (Some(_), true) => "updated",
    };
    let written = opts.write && changed;
    let status = if changed && !opts.write {
        format!("would_{verb}")
    } else {
        verb.to_string()
    };
    let diff = if changed {
        line_diff(plan.previous.as_deref().unwrap_or(""), &plan.snippet)
    } else {
        String::new()
    };
    Ok(InstallReport {
        client: opts.client,
        config_path: path,
        format: if opts.client == InstallClient::Codex {
            "toml"
        } else {
            "json"
        },
        server_name: opts.server_name.clone(),
        changed,
        written,
        dry_run: !opts.write,
        status,
        backup_path,
        snippet: plan.snippet,
        previous: plan.previous,
        diff,
        other_servers: plan.other_servers,
    })
}

fn line_diff(before: &str, after: &str) -> String {
    let mut out = String::new();
    for line in before.lines() {
        out.push_str("- ");
        out.push_str(line);
        out.push('\n');
    }
    for line in after.lines() {
        out.push_str("+ ");
        out.push_str(line);
        out.push('\n');
    }
    out
}

/// Copy `bytes` to a fresh `0600` `<file>.<timestamp>[-n].bak` beside `path`.
fn write_backup(path: &Path, bytes: &[u8]) -> Result<PathBuf, InstallError> {
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| InstallError::Invalid("config path has no file name".into()))?;
    let stamp = Utc::now().format("%Y%m%dT%H%M%SZ");
    for n in 0..100u32 {
        let suffix = if n == 0 {
            String::new()
        } else {
            format!("-{n}")
        };
        let backup = path.with_file_name(format!("{name}.{stamp}{suffix}.bak"));
        let opened = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&backup);
        match opened {
            Ok(mut file) => {
                file.write_all(bytes)
                    .and_then(|()| file.sync_all())
                    .map_err(io(format!("cannot write backup {}", backup.display())))?;
                return Ok(backup);
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(io(format!("cannot create backup {}", backup.display()))(e)),
        }
    }
    Err(InstallError::Unsafe(
        "too many backups with the same timestamp".into(),
    ))
}

struct Plan {
    new_text: String,
    snippet: String,
    previous: Option<String>,
    other_servers: Vec<String>,
}

fn plan_json(
    old_text: &str,
    name: &str,
    command: &str,
    args: &[String],
    claude_code: bool,
) -> Result<Plan, InstallError> {
    let mut doc: Value = if old_text.trim().is_empty() {
        Value::Object(Map::new())
    } else {
        serde_json::from_str(old_text)
            .map_err(|_| InstallError::Merge("existing file is not valid JSON".into()))?
    };
    let root = doc
        .as_object_mut()
        .ok_or_else(|| InstallError::Merge("top-level JSON value must be an object".into()))?;
    let servers = root
        .entry("mcpServers")
        .or_insert_with(|| Value::Object(Map::new()))
        .as_object_mut()
        .ok_or_else(|| InstallError::Merge("mcpServers must be an object".into()))?;
    let other_servers = servers.keys().filter(|k| *k != name).cloned().collect();
    let previous_value = servers.get(name).cloned();
    let mut entry = match &previous_value {
        None => Map::new(),
        Some(Value::Object(existing)) => existing.clone(),
        Some(_) => {
            return Err(InstallError::Merge(format!(
                "mcpServers.{name} must be an object"
            )));
        }
    };
    if claude_code {
        entry.insert("type".into(), json!("stdio"));
    }
    entry.insert("command".into(), json!(command));
    entry.insert("args".into(), json!(args));
    let entry = Value::Object(entry);
    let pretty = |v: &Value| serde_json::to_string_pretty(v).unwrap_or_default();
    // Report only installer-managed fields: other keys may hold user tokens.
    let managed = |v: &Value| -> Value {
        let mut out = Map::new();
        for key in ["type", "command", "args"] {
            if let Some(field) = v.get(key) {
                out.insert(key.into(), field.clone());
            }
        }
        Value::Object(out)
    };
    let snippet = pretty(&json!({"mcpServers": {name: managed(&entry)}}));
    let previous = previous_value
        .as_ref()
        .map(|v| pretty(&json!({"mcpServers": {name: managed(v)}})));
    if previous_value.as_ref() == Some(&entry) {
        return Ok(Plan {
            new_text: old_text.to_string(),
            snippet,
            previous,
            other_servers,
        });
    }
    servers.insert(name.to_string(), entry);
    Ok(Plan {
        new_text: pretty(&doc) + "\n",
        snippet,
        previous,
        other_servers,
    })
}

/// TOML basic string.
fn toml_str(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\t' => out.push_str("\\t"),
            '\r' => out.push_str("\\r"),
            c if c.is_control() => out.push_str(&format!("\\u{:04X}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn toml_args(args: &[String]) -> String {
    let items: Vec<String> = args.iter().map(|a| toml_str(a)).collect();
    format!("[{}]", items.join(", "))
}

/// Replace `at` in the original text with `text` (an empty range inserts).
struct Splice {
    at: Range<usize>,
    text: String,
}

fn merge_err(message: impl Into<String>) -> InstallError {
    InstallError::Merge(message.into())
}

/// Semantic JSON view of a TOML table, used to prove a merge touched nothing else.
fn table_json(table: &Table) -> Value {
    Value::Object(
        table
            .iter()
            .map(|(k, item)| (k.to_string(), item_json(item)))
            .collect(),
    )
}

fn item_json(item: &Item) -> Value {
    match item {
        Item::None => Value::Null,
        Item::Value(v) => value_json(v),
        Item::Table(t) => table_json(t),
        Item::ArrayOfTables(a) => Value::Array(a.iter().map(table_json).collect()),
    }
}

fn value_json(value: &TomlValue) -> Value {
    match value {
        TomlValue::String(s) => json!(s.value()),
        TomlValue::Integer(i) => json!(i.value()),
        TomlValue::Float(f) => json!({"float": f.value().to_string()}),
        TomlValue::Boolean(b) => json!(b.value()),
        TomlValue::Datetime(d) => json!({"datetime": d.value().to_string()}),
        TomlValue::Array(a) => Value::Array(a.iter().map(value_json).collect()),
        TomlValue::InlineTable(t) => Value::Object(
            t.iter()
                .map(|(k, v)| (k.to_string(), value_json(v)))
                .collect(),
        ),
    }
}

/// End offset of the last value written inside an inline table.
fn inline_last_end(table: &InlineTable) -> Option<usize> {
    table
        .iter()
        .filter_map(|(_, v)| match v {
            TomlValue::InlineTable(t) if t.is_dotted() => inline_last_end(t),
            v => v.span().map(|s| s.end),
        })
        .max()
}

/// Insert `text` (one or more `key = value` pairs) into an inline table.
fn inline_insert(old_text: &str, table: &InlineTable, text: &str) -> Result<Splice, InstallError> {
    if let Some(end) = inline_last_end(table) {
        return Ok(Splice {
            at: end..end,
            text: format!(", {text}"),
        });
    }
    let span = table
        .span()
        .filter(|s| table.is_empty() && old_text.get(s.clone()).is_some_and(|t| t.starts_with('{')))
        .ok_or_else(|| merge_err("cannot locate an inline table in the existing file"))?;
    let at = span.start + 1;
    Ok(Splice {
        at: at..at,
        text: format!(" {text} "),
    })
}

/// Start of the first line holding one of this dotted table's own keys (same scope).
fn dotted_line_start(old_text: &str, table: &Table) -> Option<usize> {
    fn first_key(table: &Table) -> Option<usize> {
        table
            .iter()
            .filter_map(|(k, item)| match item {
                Item::Value(_) => table.key(k).and_then(|k| k.span()).map(|s| s.start),
                Item::Table(t) if t.is_dotted() => table
                    .key(k)
                    .and_then(|k| k.span())
                    .map(|s| s.start)
                    .or_else(|| first_key(t)),
                _ => None,
            })
            .min()
    }
    let pos = first_key(table)?;
    Some(old_text[..pos].rfind('\n').map_or(0, |i| i + 1))
}

/// Append `block` at the end of the file, separated by a blank line.
fn append_block(old_text: &str, block: &str) -> Splice {
    let mut text = String::new();
    if !old_text.is_empty() {
        if !old_text.ends_with('\n') {
            text.push('\n');
        }
        text.push('\n');
    }
    text.push_str(block);
    Splice {
        at: old_text.len()..old_text.len(),
        text,
    }
}

fn server_names(servers: &Item) -> Result<Vec<String>, InstallError> {
    match servers {
        Item::Table(t) => Ok(t.iter().map(|(k, _)| k.to_string()).collect()),
        Item::Value(TomlValue::InlineTable(t)) => {
            Ok(t.iter().map(|(k, _)| k.to_string()).collect())
        }
        _ => Err(merge_err("mcp_servers must be a table")),
    }
}

/// Merge this server's `command` / `args` into a Codex `config.toml`.
///
/// The file is parsed with `toml_edit`, so every valid representation of the entry works:
/// `[mcp_servers.<name>]` sections, dotted keys (`mcp_servers.<name>.command = ...`) and
/// inline tables (`mcp_servers = { ... }`). Only the managed values are rewritten, in
/// place, from their parsed spans; comments, formatting, multi-line strings, other servers
/// and other keys keep their exact bytes. The result is re-parsed with
/// [`DocumentMut`] and must equal the old document plus the managed values, or nothing
/// is written.
fn plan_toml(
    old_text: &str,
    name: &str,
    command: &str,
    args: &[String],
) -> Result<Plan, InstallError> {
    let doc =
        Document::parse(old_text).map_err(|_| merge_err("existing file is not valid TOML"))?;
    let wanted = [
        ("command", toml_str(command), json!(command)),
        ("args", toml_args(args), json!(args)),
    ];
    let snippet = format!(
        "[mcp_servers.{name}]\ncommand = {}\nargs = {}\n",
        wanted[0].1, wanted[1].1
    );
    let servers = doc.get("mcp_servers");
    let other_servers = match servers {
        None => Vec::new(),
        Some(item) => server_names(item)?
            .into_iter()
            .filter(|k| k != name)
            .collect(),
    };
    let entry = servers.and_then(|s| s.get(name));
    let mut splices: Vec<Splice> = Vec::new();
    let mut previous = None;
    match entry {
        None => match servers {
            Some(Item::Value(TomlValue::InlineTable(t))) => {
                let pairs = format!(
                    "{name} = {{ command = {}, args = {} }}",
                    wanted[0].1, wanted[1].1
                );
                splices.push(inline_insert(old_text, t, &pairs)?);
            }
            _ => splices.push(append_block(old_text, &snippet)),
        },
        Some(entry) => {
            if !matches!(
                entry,
                Item::Table(_) | Item::Value(TomlValue::InlineTable(_))
            ) {
                return Err(merge_err(format!("mcp_servers.{name} must be a table")));
            }
            let mut before = format!("[mcp_servers.{name}]\n");
            let mut missing = Vec::new();
            for (key, rendered, value) in &wanted {
                match entry.get(key) {
                    None => missing.push((*key, rendered.as_str())),
                    Some(Item::Value(current)) => {
                        let span = current.span().ok_or_else(|| {
                            merge_err(format!("cannot locate mcp_servers.{name}.{key}"))
                        })?;
                        before.push_str(&format!("{key} = {}\n", &old_text[span.clone()]));
                        if value_json(current) != *value {
                            splices.push(Splice {
                                at: span,
                                text: rendered.clone(),
                            });
                        }
                    }
                    Some(_) => {
                        return Err(merge_err(format!(
                            "mcp_servers.{name}.{key} must be a plain value"
                        )));
                    }
                }
            }
            previous = Some(before);
            if !missing.is_empty() {
                splices.push(insert_missing(old_text, servers, entry, name, &missing)?);
            }
        }
    }
    if splices.is_empty() {
        return Ok(Plan {
            new_text: old_text.to_string(),
            snippet,
            previous,
            other_servers,
        });
    }
    splices.sort_by_key(|s| std::cmp::Reverse(s.at.start));
    let mut new_text = old_text.to_string();
    for splice in splices {
        new_text.replace_range(splice.at, &splice.text);
    }
    // Round-trip proof before anything is written.
    let merged = DocumentMut::from_str(&new_text)
        .map_err(|_| merge_err("merged file would not be valid TOML; nothing written"))?;
    let mut expected = table_json(doc.as_table());
    let slot = expected
        .as_object_mut()
        .map(|root| root.entry("mcp_servers").or_insert_with(|| json!({})))
        .and_then(Value::as_object_mut)
        .map(|s| s.entry(name).or_insert_with(|| json!({})))
        .and_then(Value::as_object_mut)
        .ok_or_else(|| merge_err("mcp_servers must be a table"))?;
    for (key, _, value) in wanted {
        slot.insert(key.to_string(), value);
    }
    if table_json(merged.as_table()) != expected {
        return Err(merge_err(
            "merge would change more than this server's command/args; nothing written",
        ));
    }
    Ok(Plan {
        new_text,
        snippet,
        previous,
        other_servers,
    })
}

/// One splice adding the `missing` managed keys to an existing entry.
fn insert_missing(
    old_text: &str,
    servers: Option<&Item>,
    entry: &Item,
    name: &str,
    missing: &[(&str, &str)],
) -> Result<Splice, InstallError> {
    let lines = |prefix: &str| -> String {
        missing
            .iter()
            .map(|(k, v)| format!("{prefix}{k} = {v}\n"))
            .collect()
    };
    match entry {
        // `mcp_servers = { archway-data.command = "..." }`: the entry has no braces of its
        // own, so qualify the new keys and insert them into the enclosing inline table.
        Item::Value(TomlValue::InlineTable(t)) if t.is_dotted() => {
            let Some(Item::Value(TomlValue::InlineTable(parent))) = servers else {
                return Err(merge_err(format!("cannot locate mcp_servers.{name}")));
            };
            let pairs: Vec<String> = missing
                .iter()
                .map(|(k, v)| format!("{name}.{k} = {v}"))
                .collect();
            inline_insert(old_text, parent, &pairs.join(", "))
        }
        Item::Value(TomlValue::InlineTable(t)) => {
            let pairs: Vec<String> = missing.iter().map(|(k, v)| format!("{k} = {v}")).collect();
            inline_insert(old_text, t, &pairs.join(", "))
        }
        Item::Table(t) if t.is_dotted() => {
            let at = dotted_line_start(old_text, t)
                .ok_or_else(|| merge_err(format!("cannot locate mcp_servers.{name}")))?;
            let in_root = matches!(servers, Some(Item::Table(s)) if s.is_dotted());
            let prefix = if in_root {
                format!("mcp_servers.{name}.")
            } else {
                format!("{name}.")
            };
            Ok(Splice {
                at: at..at,
                text: lines(&prefix),
            })
        }
        Item::Table(t) if t.is_implicit() => Ok(append_block(
            old_text,
            &format!("[mcp_servers.{name}]\n{}", lines("")),
        )),
        Item::Table(t) => {
            let header = t
                .span()
                .ok_or_else(|| merge_err(format!("cannot locate [mcp_servers.{name}]")))?;
            match old_text[header.end..].find('\n') {
                Some(i) => {
                    let at = header.end + i + 1;
                    Ok(Splice {
                        at: at..at,
                        text: lines(""),
                    })
                }
                None => Ok(Splice {
                    at: old_text.len()..old_text.len(),
                    text: format!("\n{}", lines("")),
                }),
            }
        }
        _ => Err(merge_err(format!("mcp_servers.{name} must be a table"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ARGS: [&str; 3] = ["mcp", "--manifest", "/srv/store/manifest.json"];

    fn args() -> Vec<String> {
        ARGS.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn toml_upsert_appends_then_is_idempotent() {
        let old = "model = \"o4\"\n\n[mcp_servers.other]\ncommand = \"x\"\n";
        let first = plan_toml(old, "archway-data", "/usr/bin/archway-data", &args()).unwrap();
        assert!(first.previous.is_none());
        assert_eq!(first.other_servers, vec!["other"]);
        assert!(first.new_text.starts_with(old));
        assert!(first.new_text.ends_with(
            "\n[mcp_servers.archway-data]\ncommand = \"/usr/bin/archway-data\"\nargs = [\"mcp\", \"--manifest\", \"/srv/store/manifest.json\"]\n"
        ));
        let second = plan_toml(
            &first.new_text,
            "archway-data",
            "/usr/bin/archway-data",
            &args(),
        )
        .unwrap();
        assert_eq!(second.new_text, first.new_text);
    }

    const NAME: &str = "archway-data";

    /// Parse `text` with `toml_edit::DocumentMut` (panics when it is not valid TOML).
    fn parsed(text: &str) -> Value {
        table_json(DocumentMut::from_str(text).expect("valid TOML").as_table())
    }

    /// Merge, then assert: valid TOML, managed values set, `keep` preserved, idempotent.
    fn merge_ok(old: &str, keep: &[(&str, Value)]) -> Plan {
        let plan = plan_toml(old, NAME, "/new/archway-data", &args()).unwrap();
        let doc = parsed(&plan.new_text);
        let entry = &doc["mcp_servers"][NAME];
        assert_eq!(entry["command"], "/new/archway-data", "{}", plan.new_text);
        assert_eq!(entry["args"], json!(ARGS), "{}", plan.new_text);
        for (pointer, value) in keep {
            assert_eq!(
                doc.pointer(pointer),
                Some(value),
                "{pointer}: {}",
                plan.new_text
            );
        }
        let again = plan_toml(&plan.new_text, NAME, "/new/archway-data", &args()).unwrap();
        assert_eq!(again.new_text, plan.new_text, "second run must be a no-op");
        plan
    }

    #[test]
    fn toml_ordinary_section_updates_in_place_keeping_comments() {
        let old = "# user settings\nmodel = \"o4\"\n\n[mcp_servers.other]\ncommand = \"o\"\nenv = { TOKEN = \"keep-me\" }\n\n[mcp_servers.archway-data]\n# pinned by hand\nargs = [\n  \"old\", # trailing\n]\ncommand = \"/old\"\nstartup_timeout_sec = 20\n\n[mcp_servers.archway-data.env]\nX = \"1\"\n[profile]\nname = \"a\"\n";
        let plan = merge_ok(
            old,
            &[
                ("/model", json!("o4")),
                ("/mcp_servers/other/env/TOKEN", json!("keep-me")),
                ("/mcp_servers/archway-data/startup_timeout_sec", json!(20)),
                ("/mcp_servers/archway-data/env/X", json!("1")),
                ("/profile/name", json!("a")),
            ],
        );
        assert_eq!(
            plan.new_text,
            "# user settings\nmodel = \"o4\"\n\n[mcp_servers.other]\ncommand = \"o\"\nenv = { TOKEN = \"keep-me\" }\n\n[mcp_servers.archway-data]\n# pinned by hand\nargs = [\"mcp\", \"--manifest\", \"/srv/store/manifest.json\"]\ncommand = \"/new/archway-data\"\nstartup_timeout_sec = 20\n\n[mcp_servers.archway-data.env]\nX = \"1\"\n[profile]\nname = \"a\"\n"
        );
        assert_eq!(plan.other_servers, vec!["other"]);
        // A section missing `args` gets it right under its header.
        let plan = merge_ok(
            "[mcp_servers.archway-data] # mine\ncommand = \"/old\"\n",
            &[],
        );
        assert!(
            plan.new_text.starts_with(
                "[mcp_servers.archway-data] # mine\nargs = [\"mcp\", \"--manifest\", \"/srv/store/manifest.json\"]\ncommand = \"/new/archway-data\"\n"
            ),
            "{}",
            plan.new_text
        );
    }

    #[test]
    fn toml_implicit_entry_gets_its_own_section() {
        let plan = merge_ok(
            "[mcp_servers.archway-data.env]\nTOKEN = \"t\"\n",
            &[("/mcp_servers/archway-data/env/TOKEN", json!("t"))],
        );
        assert!(plan.new_text.starts_with(
            "[mcp_servers.archway-data.env]\nTOKEN = \"t\"\n\n[mcp_servers.archway-data]\n"
        ));
    }

    #[test]
    fn toml_top_level_dotted_keys_are_updated_as_dotted_keys() {
        let old = "mcp_servers.other.command = \"o\"\nmcp_servers.archway-data.command = \"/old\" # c\nmcp_servers.archway-data.env.TOKEN = \"t\"\n\n[profile]\nname = \"a\"\n";
        let plan = merge_ok(
            old,
            &[
                ("/mcp_servers/other/command", json!("o")),
                ("/mcp_servers/archway-data/env/TOKEN", json!("t")),
                ("/profile/name", json!("a")),
            ],
        );
        assert!(
            plan.new_text.starts_with(
                "mcp_servers.other.command = \"o\"\nmcp_servers.archway-data.args = [\"mcp\", \"--manifest\", \"/srv/store/manifest.json\"]\nmcp_servers.archway-data.command = \"/new/archway-data\" # c\n"
            ),
            "{}",
            plan.new_text
        );
        // Dotted keys inside an explicit [mcp_servers] table.
        merge_ok(
            "[mcp_servers]\nother.command = \"o\"\narchway-data.env.A = \"1\"\n",
            &[
                ("/mcp_servers/other/command", json!("o")),
                ("/mcp_servers/archway-data/env/A", json!("1")),
            ],
        );
        // A new server next to dotted-only servers.
        let plan = merge_ok(
            "mcp_servers.other.command = \"o\"\n",
            &[("/mcp_servers/other/command", json!("o"))],
        );
        assert!(plan.previous.is_none());
    }

    #[test]
    fn toml_inline_tables_are_edited_inside_their_braces() {
        let old = "mcp_servers = { other = { command = \"o\", env = { TOKEN = \"t\" } }, archway-data = { command = \"/old\", env = { A = \"1\" } } }\n";
        let plan = merge_ok(
            old,
            &[
                ("/mcp_servers/other/env/TOKEN", json!("t")),
                ("/mcp_servers/archway-data/env/A", json!("1")),
            ],
        );
        assert_eq!(plan.other_servers, vec!["other"]);
        // New server in an inline mcp_servers table (non-empty and empty).
        merge_ok(
            "mcp_servers = { other = { command = \"o\" } }\n",
            &[("/mcp_servers/other/command", json!("o"))],
        );
        merge_ok(
            "mcp_servers = {}\nmodel = \"o4\"\n",
            &[("/model", json!("o4"))],
        );
        // An inline entry under an [mcp_servers] section, including an empty one.
        merge_ok(
            "[mcp_servers]\narchway-data = { command = \"x\", env.A = \"1\" }\nother = { command = \"o\" }\n",
            &[
                ("/mcp_servers/other/command", json!("o")),
                ("/mcp_servers/archway-data/env/A", json!("1")),
            ],
        );
        merge_ok("[mcp_servers]\narchway-data = {}\n", &[]);
    }

    #[test]
    fn toml_dotted_entry_inside_inline_mcp_servers_gets_qualified_keys() {
        let plan = merge_ok("mcp_servers = { archway-data.command = \"/old\" }\n", &[]);
        assert_eq!(
            plan.new_text,
            "mcp_servers = { archway-data.command = \"/new/archway-data\", archway-data.args = [\"mcp\", \"--manifest\", \"/srv/store/manifest.json\"] }\n"
        );
        assert!(plan.previous.as_deref().unwrap().contains("/old"));
        // Alongside another server and a nested dotted key of the same entry.
        merge_ok(
            "mcp_servers = { other = { command = \"o\" }, archway-data.env.A = \"1\", archway-data.command = \"/old\" }\n",
            &[
                ("/mcp_servers/other/command", json!("o")),
                ("/mcp_servers/archway-data/env/A", json!("1")),
            ],
        );
    }

    #[test]
    fn toml_multiline_strings_are_neither_headers_nor_mangled() {
        let old = "note = \"\"\"\n[mcp_servers.archway-data]\ncommand = \"fake\"\n\"\"\"\nraw = '''\n[mcp_servers.other]\n'''\n\n[mcp_servers.other]\ncommand = \"o\"\n\n[mcp_servers.archway-data]\ncommand = '''\n/old\n'''\nargs = [\n  \"old\",\n]\n";
        let plan = merge_ok(
            old,
            &[
                (
                    "/note",
                    json!("[mcp_servers.archway-data]\ncommand = \"fake\"\n"),
                ),
                ("/raw", json!("[mcp_servers.other]\n")),
                ("/mcp_servers/other/command", json!("o")),
            ],
        );
        assert!(plan.new_text.starts_with(
            "note = \"\"\"\n[mcp_servers.archway-data]\ncommand = \"fake\"\n\"\"\"\nraw = '''\n[mcp_servers.other]\n'''\n"
        ));
        assert!(plan.previous.as_deref().unwrap().contains("/old"));
        // A header-looking line inside a multi-line string alone is not an entry.
        let plan = merge_ok("note = \"\"\"\n[mcp_servers.archway-data]\n\"\"\"\n", &[]);
        assert!(plan.previous.is_none());
    }

    #[test]
    fn toml_refuses_invalid_and_conflicting_documents() {
        for bad in [
            "[mcp_servers.archway-data]\ncommand = \"a\"\n[mcp_servers.archway-data]\n",
            "not toml = = 1\n",
            "mcp_servers = 3\n",
            "mcp_servers.archway-data = \"x\"\n",
            "[[mcp_servers.archway-data]]\ncommand = \"a\"\n",
            "[mcp_servers.archway-data.command]\nx = 1\n",
        ] {
            assert!(
                matches!(
                    plan_toml(bad, NAME, "/c", &args()),
                    Err(InstallError::Merge(_))
                ),
                "{bad:?}"
            );
        }
    }

    #[test]
    fn toml_report_shows_only_managed_fields() {
        let old = "[mcp_servers.archway-data]\ncommand = \"/old\"\nenv = { API_TOKEN = \"sk-live-secret\" }\n";
        let plan = plan_toml(old, NAME, "/new", &args()).unwrap();
        assert!(plan.new_text.contains("sk-live-secret"));
        for shown in [&plan.snippet, plan.previous.as_ref().unwrap()] {
            assert!(!shown.contains("sk-live-secret"), "{shown}");
            assert!(!shown.contains("API_TOKEN"), "{shown}");
        }
    }

    fn opts(dir: &Path, write: bool) -> InstallOptions {
        InstallOptions {
            client: InstallClient::Codex,
            manifest_path: PathBuf::from("/srv/store/manifest.json"),
            server_name: NAME.into(),
            desktop: false,
            config_path: Some(dir.join("config.toml")),
            write,
            command: PathBuf::from("/usr/bin/archway-data"),
            home: dir.to_path_buf(),
        }
    }

    #[test]
    fn dry_run_is_reported_from_the_requested_mode() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let dry = install(&opts(&root, false)).unwrap();
        assert!(dry.dry_run && dry.changed && !dry.written);
        let wrote = install(&opts(&root, true)).unwrap();
        assert!(!wrote.dry_run && wrote.written);
        let unchanged_dry = install(&opts(&root, false)).unwrap();
        assert!(!unchanged_dry.changed);
        assert_eq!(unchanged_dry.to_value()["dry_run"], true);
        let unchanged_write = install(&opts(&root, true)).unwrap();
        assert_eq!(unchanged_write.to_value()["dry_run"], false);
    }

    #[test]
    fn toml_strings_are_escaped() {
        assert_eq!(toml_str("a\"b\\c\n"), "\"a\\\"b\\\\c\\n\"");
    }

    #[test]
    fn json_merge_keeps_extra_keys_and_other_servers() {
        let old = r#"{"theme":"dark","mcpServers":{"other":{"command":"o"},"archway-data":{"command":"/old","args":[],"env":{"A":"1"}}}}"#;
        let plan = plan_json(old, "archway-data", "/new", &args(), true).unwrap();
        let doc: Value = serde_json::from_str(&plan.new_text).unwrap();
        assert_eq!(doc["theme"], "dark");
        assert_eq!(doc["mcpServers"]["other"], json!({"command": "o"}));
        assert_eq!(
            doc["mcpServers"]["archway-data"],
            json!({"command": "/new", "args": ARGS, "env": {"A": "1"}, "type": "stdio"})
        );
        assert!(!plan.snippet.contains("env"), "{}", plan.snippet);
        assert!(!plan.previous.as_deref().unwrap().contains("env"));
        let again = plan_json(&plan.new_text, "archway-data", "/new", &args(), true).unwrap();
        assert_eq!(again.new_text, plan.new_text);
        assert!(plan_json("[]", "archway-data", "/new", &args(), false).is_err());
        assert!(plan_json("{\"mcpServers\":3}", "archway-data", "/new", &args(), false).is_err());
    }

    #[test]
    fn server_names_are_bare_toml_keys() {
        assert!(valid_server_name("archway-data"));
        assert!(valid_server_name("store_2"));
        for bad in ["", "a.b", "a b", "a]", "ä", &"x".repeat(65)] {
            assert!(!valid_server_name(bad), "{bad:?}");
        }
    }
}
