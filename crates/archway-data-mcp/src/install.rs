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
//!
//! No credential is ever written: the server reads credentials from the environment the
//! client launches it with.

use std::fs::{DirBuilder, OpenOptions};
use std::io::Write;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

use archway_data_core::{atomic_write_0600, read_regular_file_bounded, refuse_symlink_components};
use chrono::Utc;
use serde_json::{Map, Value, json};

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
    /// `added`, `updated` or `unchanged` (prefixed `would_` on a dry run).
    pub status: String,
    /// Backup of the previous file, when one was written.
    pub backup_path: Option<PathBuf>,
    /// This server's entry as it appears after the merge.
    pub snippet: String,
    /// This server's entry before the merge, if any.
    pub previous: Option<String>,
    /// `-`/`+` line diff of this server's entry.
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
            "dry_run": !self.written && self.status.starts_with("would_"),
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
    let snippet = pretty(&json!({"mcpServers": {name: &entry}}));
    let previous = previous_value
        .as_ref()
        .map(|v| pretty(&json!({"mcpServers": {name: v}})));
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

fn unquote(part: &str) -> String {
    let t = part.trim();
    for q in ['"', '\''] {
        if t.len() >= 2 && t.starts_with(q) && t.ends_with(q) {
            return t[1..t.len() - 1].to_string();
        }
    }
    t.to_string()
}

/// Dotted key parts of a `[table]` / `[[array]]` header line, or `None`.
fn header_parts(line: &str) -> Option<Vec<String>> {
    let t = line.trim();
    let (inner, rest) = if let Some(body) = t.strip_prefix("[[") {
        let end = body.find("]]")?;
        (&body[..end], &body[end + 2..])
    } else {
        let body = t.strip_prefix('[')?;
        let end = body.find(']')?;
        (&body[..end], &body[end + 1..])
    };
    let rest = rest.trim();
    if !(rest.is_empty() || rest.starts_with('#')) || inner.trim().is_empty() {
        return None;
    }
    if inner.contains(',') {
        return None; // an array value, not a header
    }
    Some(inner.split('.').map(unquote).collect())
}

/// Key of a `key = value` line (bare or quoted, first dotted part only).
fn line_key(line: &str) -> Option<(String, bool)> {
    let t = line.trim_start();
    if t.is_empty() || t.starts_with('#') || t.starts_with('[') {
        return None;
    }
    let eq = t.find('=')?;
    let key = t[..eq].trim();
    let dotted = key.contains('.');
    Some((unquote(key.split('.').next().unwrap_or(key)), dotted))
}

/// Net `[` minus `]` outside strings and comments in `s`.
fn bracket_delta(s: &str) -> i64 {
    let mut depth = 0i64;
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        match c {
            '#' => break,
            '"' => {
                while let Some(d) = chars.next() {
                    match d {
                        '\\' => {
                            chars.next();
                        }
                        '"' => break,
                        _ => {}
                    }
                }
            }
            '\'' => {
                for d in chars.by_ref() {
                    if d == '\'' {
                        break;
                    }
                }
            }
            '[' => depth += 1,
            ']' => depth -= 1,
            _ => {}
        }
    }
    depth
}

fn toggles_multiline(line: &str) -> bool {
    (line.matches("\"\"\"").count() + line.matches("'''").count()) % 2 == 1
}

fn plan_toml(
    old_text: &str,
    name: &str,
    command: &str,
    args: &[String],
) -> Result<Plan, InstallError> {
    let command_line = format!("command = {}\n", toml_str(command));
    let args_line = format!(
        "args = [{}]\n",
        args.iter()
            .map(|a| toml_str(a))
            .collect::<Vec<_>>()
            .join(", ")
    );
    let header = format!("[mcp_servers.{name}]\n");
    let lines: Vec<&str> = old_text.split_inclusive('\n').collect();
    // Classify header lines, skipping the inside of multi-line strings.
    let mut headers: Vec<(usize, Vec<String>)> = Vec::new();
    let mut in_multiline = false;
    for (i, line) in lines.iter().enumerate() {
        if !in_multiline && let Some(parts) = header_parts(line) {
            headers.push((i, parts));
        }
        if toggles_multiline(line) {
            in_multiline = !in_multiline;
        }
    }
    let section_end = |start: usize| {
        headers
            .iter()
            .map(|(i, _)| *i)
            .find(|i| *i > start)
            .unwrap_or(lines.len())
    };
    let mut other_servers: Vec<String> = Vec::new();
    let mut target: Option<usize> = None;
    for (i, parts) in &headers {
        match parts.as_slice() {
            [root] if root == "mcp_servers" => {
                for line in &lines[i + 1..section_end(*i)] {
                    if let Some((key, _)) = line_key(line) {
                        if key == name {
                            return Err(InstallError::Merge(format!(
                                "server {name} is defined inline under [mcp_servers]; edit it by hand or remove it first"
                            )));
                        }
                        if !other_servers.contains(&key) {
                            other_servers.push(key);
                        }
                    }
                }
            }
            [root, server] if root == "mcp_servers" => {
                if server == name {
                    if target.is_some() {
                        return Err(InstallError::Merge(format!(
                            "[mcp_servers.{name}] is declared more than once"
                        )));
                    }
                    target = Some(*i);
                } else if !other_servers.contains(server) {
                    other_servers.push(server.clone());
                }
            }
            _ => {}
        }
    }
    let Some(start) = target else {
        let snippet = format!("{header}{command_line}{args_line}");
        let mut new_text = old_text.to_string();
        if !new_text.is_empty() {
            if !new_text.ends_with('\n') {
                new_text.push('\n');
            }
            new_text.push('\n');
        }
        new_text.push_str(&snippet);
        return Ok(Plan {
            new_text,
            snippet,
            previous: None,
            other_servers,
        });
    };
    let end = section_end(start);
    // Trailing blank lines stay where they are, outside the managed block.
    let mut body_end = end;
    while body_end > start + 1 && lines[body_end - 1].trim().is_empty() {
        body_end -= 1;
    }
    let mut kept = String::new();
    let mut depth = 0i64;
    for line in &lines[start + 1..body_end] {
        if depth > 0 {
            depth += bracket_delta(line);
            continue;
        }
        match line_key(line) {
            Some((key, false)) if key == "command" || key == "args" => {
                let value = &line[line.find('=').map_or(0, |i| i + 1)..];
                depth = bracket_delta(value).max(0);
            }
            _ => kept.push_str(line),
        }
    }
    if !kept.is_empty() && !kept.ends_with('\n') {
        kept.push('\n');
    }
    let block = format!(
        "{}\n{command_line}{args_line}{kept}",
        lines[start].trim_end()
    );
    let previous: String = lines[start..body_end].concat();
    let mut new_text: String = lines[..start].concat();
    new_text.push_str(&block);
    new_text.push_str(&lines[body_end..].concat());
    // An unchanged section keeps the file byte-identical.
    let previous_norm = if previous.ends_with('\n') {
        previous.clone()
    } else {
        format!("{previous}\n")
    };
    if previous_norm == block {
        return Ok(Plan {
            new_text: old_text.to_string(),
            snippet: block,
            previous: Some(previous),
            other_servers,
        });
    }
    Ok(Plan {
        new_text,
        snippet: block,
        previous: Some(previous),
        other_servers,
    })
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

    #[test]
    fn toml_upsert_replaces_managed_keys_and_keeps_the_rest() {
        let old = "[mcp_servers.archway-data]\nargs = [\n  \"old\",\n]\ncommand = \"/old\"\nstartup_timeout_sec = 20\n\n[mcp_servers.archway-data.env]\nX = \"1\"\n[profile]\nname = \"a\"\n";
        let plan = plan_toml(old, "archway-data", "/new", &args()).unwrap();
        assert_eq!(
            plan.new_text,
            "[mcp_servers.archway-data]\ncommand = \"/new\"\nargs = [\"mcp\", \"--manifest\", \"/srv/store/manifest.json\"]\nstartup_timeout_sec = 20\n\n[mcp_servers.archway-data.env]\nX = \"1\"\n[profile]\nname = \"a\"\n"
        );
        let again = plan_toml(&plan.new_text, "archway-data", "/new", &args()).unwrap();
        assert_eq!(again.new_text, plan.new_text);
    }

    #[test]
    fn toml_refuses_inline_and_duplicate_definitions() {
        let inline = "[mcp_servers]\narchway-data = { command = \"x\" }\n";
        assert!(matches!(
            plan_toml(inline, "archway-data", "/c", &args()),
            Err(InstallError::Merge(_))
        ));
        let dup = "[mcp_servers.archway-data]\ncommand = \"a\"\n[mcp_servers.archway-data]\n";
        assert!(matches!(
            plan_toml(dup, "archway-data", "/c", &args()),
            Err(InstallError::Merge(_))
        ));
        // A header-looking line inside a multi-line string is not a header.
        let ml = "note = \"\"\"\n[mcp_servers.archway-data]\n\"\"\"\n";
        let plan = plan_toml(ml, "archway-data", "/c", &args()).unwrap();
        assert!(plan.previous.is_none());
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
