//! End-to-end tests for `archway-data mcp install`, run against the compiled binary with a
//! synthetic tenant: the install is a dry run by default, `--write` produces a valid `0600`
//! Codex TOML entry, and the registered command still serves MCP over stdio.

use std::fs;
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

use serde_json::{Value, json};

const BIN: &str = env!("CARGO_BIN_EXE_archway-data");
const SOURCE_TOKEN: &str = "mcp-install-fake-source-token-3e8b";
const EXISTING: &str =
    "# operator config\nmodel = \"o3\"\n\n[mcp_servers.other]\ncommand = \"/usr/bin/other\"\n";

struct Tenant {
    _tmp: tempfile::TempDir,
    root: PathBuf,
    manifest: PathBuf,
}

impl Tenant {
    fn new() -> Tenant {
        let tmp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(tmp.path()).unwrap();
        let python = root.join("stub-python");
        fs::write(&python, "#!/bin/sh\nexit 9\n").unwrap();
        fs::set_permissions(&python, fs::Permissions::from_mode(0o755)).unwrap();
        fs::create_dir_all(root.join("sources")).unwrap();
        fs::write(root.join("sources/source.py"), "raise SystemExit(9)\n").unwrap();
        let doc = json!({
            "schema": "archway.sync-manifest/2", "merchant_id": "mcp-install", "store_timezone": "UTC",
            "work_root": root.join("work"), "state_root": root.join("state"), "receipt_dir": root.join("receipts"),
            "default_venv_python": python, "max_parallel_connectors": 1,
            "destination": {"kind": "duckdb", "raw_subdir": "duckdb", "analytics_subdir": "analytics"},
            "connectors": [{
                "name": "shop", "kind": "dlt_source", "provider": "dlt_source", "consumer_id": "mcp-install",
                "account_id": "shop-1", "pipeline_name": "p_shop", "dataset_name": "src_shop",
                "database_filename": "shop.duckdb", "required_env": ["MCP_INSTALL_SOURCE_TOKEN"],
                "schedule": {"interval_seconds": 900}, "timeout_seconds": 60,
                "source": {"entrypoint": {"mode": "script", "path": root.join("sources/source.py")},
                           "args_template": ["--db", "{database_path}", "--result", "{result_path}"],
                           "probe_args": ["--probe"], "readonly_asserted": true},
            }],
        });
        let manifest = root.join("manifest.json");
        fs::write(&manifest, serde_json::to_vec_pretty(&doc).unwrap()).unwrap();
        fs::set_permissions(&manifest, fs::Permissions::from_mode(0o600)).unwrap();
        Tenant {
            _tmp: tmp,
            root,
            manifest,
        }
    }

    fn command(&self, program: &Path, args: &[&str]) -> Command {
        let mut cmd = Command::new(program);
        cmd.args(args)
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .env("HOME", &self.root)
            .env("MCP_INSTALL_SOURCE_TOKEN", SOURCE_TOKEN);
        cmd
    }

    fn install(&self, config: &Path, extra: &[&str]) -> Output {
        let mut args = vec![
            "mcp",
            "install",
            "--client",
            "codex",
            "--manifest",
            self.manifest.to_str().unwrap(),
            "--config-path",
            config.to_str().unwrap(),
        ];
        args.extend_from_slice(extra);
        self.command(Path::new(BIN), &args)
            .stdin(Stdio::null())
            .output()
            .unwrap()
    }
}

fn report(out: &Output) -> Value {
    assert_eq!(
        out.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let text = String::from_utf8(out.stdout.clone()).unwrap();
    assert!(!text.contains(SOURCE_TOKEN), "secret leaked: {text}");
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), 1, "one JSON report line: {text}");
    serde_json::from_str(lines[0]).unwrap()
}

fn mode(path: &Path) -> u32 {
    fs::metadata(path).unwrap().permissions().mode() & 0o777
}

#[test]
fn default_is_a_dry_run_that_leaves_config_untouched() {
    let t = Tenant::new();
    let missing = t.root.join("home/.codex/config.toml");
    let r = report(&t.install(&missing, &[]));
    assert_eq!(r["command"], "mcp install");
    assert_eq!(r["client"], "codex");
    assert_eq!(r["dry_run"], true);
    assert_eq!(r["written"], false);
    assert_eq!(r["changed"], true);
    assert!(!missing.exists(), "dry run created {}", missing.display());
    assert!(!missing.parent().unwrap().exists());

    let existing = t.root.join("existing.toml");
    fs::write(&existing, EXISTING).unwrap();
    fs::set_permissions(&existing, fs::Permissions::from_mode(0o644)).unwrap();
    for extra in [&[][..], &["--dry-run"][..]] {
        let r = report(&t.install(&existing, extra));
        assert_eq!(r["written"], false, "{extra:?}");
        assert_eq!(
            fs::read_to_string(&existing).unwrap(),
            EXISTING,
            "{extra:?}"
        );
        assert_eq!(mode(&existing), 0o644, "{extra:?}");
    }
    let names: Vec<String> = fs::read_dir(&t.root)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert!(
        !names.iter().any(|n| n.starts_with("existing.toml.")),
        "dry run wrote a backup: {names:?}"
    );
}

#[test]
fn write_creates_valid_0600_toml_that_serves_mcp() {
    let t = Tenant::new();
    let config = t.root.join("home/.codex/config.toml");
    let r = report(&t.install(&config, &["--write"]));
    assert_eq!(r["written"], true);
    assert_eq!(r["dry_run"], false);
    assert_eq!(mode(&config), 0o600);

    let text = fs::read_to_string(&config).unwrap();
    let doc: toml_edit::DocumentMut = text.parse().unwrap_or_else(|e| panic!("{e}: {text}"));
    let entry = &doc["mcp_servers"]["archway-data"];
    let command = PathBuf::from(entry["command"].as_str().unwrap());
    assert_eq!(command, fs::canonicalize(BIN).unwrap());
    let args: Vec<String> = entry["args"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_owned())
        .collect();
    assert_eq!(args[0], "mcp");
    let i = args.iter().position(|a| a == "--manifest").unwrap();
    assert_eq!(Path::new(&args[i + 1]), t.manifest);

    // A second --write is idempotent and leaves the file byte-identical.
    let again = report(&t.install(&config, &["--write"]));
    assert_eq!(again["changed"], false);
    assert_eq!(fs::read_to_string(&config).unwrap(), text);

    // The registered command line serves MCP cleanly over stdio.
    let arg_refs: Vec<&str> = args.iter().map(String::as_str).collect();
    let mut child = t
        .command(&command, &arg_refs)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    {
        let mut stdin = child.stdin.take().unwrap();
        for frame in [
            json!({"jsonrpc": "2.0", "id": 1, "method": "initialize",
                   "params": {"protocolVersion": "2024-11-05", "capabilities": {}, "clientInfo": {"name": "mcp-install", "version": "0"}}}),
            json!({"jsonrpc": "2.0", "method": "notifications/initialized"}),
            json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}}),
        ] {
            writeln!(stdin, "{frame}").unwrap();
        }
    }
    let out = child.wait_with_output().unwrap();
    assert_eq!(
        out.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        out.stderr.is_empty(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let responses: Vec<Value> = String::from_utf8(out.stdout)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap_or_else(|e| panic!("non-JSON line {l:?}: {e}")))
        .collect();
    assert_eq!(responses.len(), 2, "{responses:?}");
    assert_eq!(responses[0]["result"]["protocolVersion"], "2024-11-05");
    let tools = responses[1]["result"]["tools"].as_array().unwrap();
    assert!(
        tools.iter().any(|t| t["name"] == "data_status"),
        "{tools:?}"
    );
}

#[test]
fn mcp_serve_form_stays_backwards_compatible() {
    let t = Tenant::new();
    let m = t.manifest.to_str().unwrap();
    let bin = Path::new(BIN);
    // `install` and the serve flags are mutually exclusive, and serving still needs --manifest.
    for args in [
        vec!["mcp"],
        vec!["mcp", "--manifest", m, "install", "--client", "codex"],
        vec![
            "mcp",
            "install",
            "--client",
            "codex",
            "--manifest",
            m,
            "--stdio",
        ],
        vec!["mcp", "install", "--client", "vim", "--manifest", m],
        vec!["mcp", "install", "--manifest", m],
        vec![
            "mcp",
            "install",
            "--client",
            "codex",
            "--manifest",
            m,
            "--dry-run",
            "--write",
        ],
    ] {
        let out = t.command(bin, &args).stdin(Stdio::null()).output().unwrap();
        assert_eq!(
            out.status.code(),
            Some(2),
            "{args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(out.stdout.is_empty(), "{args:?} wrote to stdout");
    }
    // A manifest that fails validation is never registered.
    let bad = t.root.join("bad.json");
    fs::write(&bad, "{}").unwrap();
    let config = t.root.join("c.toml");
    let out = t
        .command(
            bin,
            &[
                "mcp",
                "install",
                "--client",
                "codex",
                "--manifest",
                bad.to_str().unwrap(),
                "--config-path",
                config.to_str().unwrap(),
                "--write",
            ],
        )
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert_ne!(out.status.code(), Some(0));
    assert!(!config.exists());
}
