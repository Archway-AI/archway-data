//! `new-source`: an agent-first starter kit for a generic `dlt_source` connector.
//!
//! Generates `<output_dir>/<name>/` containing:
//! * `source.py` — a `dlt` resource, an atomic `0600` `archway.worker-result/1` writer and
//!   a `--probe` read-only pre-flight handler (stdlib only until a real run imports `dlt`);
//! * `test_source.py` — an offline `unittest` contract test (no network, no `dlt`);
//! * `manifest-snippet.json` — a valid `archway.sync-manifest/2` `kind: "dlt_source"`
//!   connector block pointing at the generated script.

use std::path::{Path, PathBuf};
use std::sync::LazyLock;

use archway_data_core::secrets::validate_env_var_name;
use archway_data_core::{atomic_write_0600, refuse_symlink};
use regex::Regex;
use serde_json::{Value, json};

use crate::error::OpsError;
use crate::pyjson::dumps_pretty_sorted;

static NAME_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[a-z][a-z0-9_]{1,48}$").expect("static regex"));

/// The `args_template` every scaffolded connector receives.
pub const SCAFFOLD_ARGS_TEMPLATE: &[&str] = &[
    "--mode={mode}",
    "--from",
    "{chunk_start}",
    "--to",
    "{chunk_end}",
    "--lb",
    "{lookback_days}",
    "--ds",
    "{dataset_name}",
    "--db",
    "{database_path}",
    "--out",
    "{result_path}",
];

/// What was generated.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct ScaffoldReport {
    /// Connector name.
    pub name: String,
    /// Generated directory (canonical).
    pub dir: PathBuf,
    /// Generated files.
    pub files: Vec<PathBuf>,
    /// Credential env var the starter reads.
    pub api_key_env: String,
    /// The connector block written to `manifest-snippet.json`.
    pub manifest_snippet: Value,
}

/// Derive the credential env var name: `{UPPER}_API_KEY`, prefixed with `SOURCE_` when the
/// plain name would hit a forbidden prefix (`PYTHON*`, `UV_*`, `PIP_*`, `LD_*`, `DYLD_*`,
/// `DOPPLER_*`). Fails when neither form passes manifest validation.
fn derive_api_key_env(name: &str) -> Result<String, OpsError> {
    let plain = format!("{}_API_KEY", name.to_ascii_uppercase());
    if validate_env_var_name(&plain).is_ok() {
        return Ok(plain);
    }
    let prefixed = format!("SOURCE_{plain}");
    validate_env_var_name(&prefixed).map_err(|_| {
        OpsError::Scaffold(format!(
            "cannot derive a valid credential env var name for connector {name:?}"
        ))
    })?;
    Ok(prefixed)
}

/// Scaffold `<output_dir>/<name>/`, refusing to touch an existing directory.
pub fn scaffold_new_source(name: &str, output_dir: &Path) -> Result<ScaffoldReport, OpsError> {
    scaffold_new_source_with(name, output_dir, false)
}

/// Scaffold with explicit overwrite control: `force` rewrites the three generated files
/// in an existing real directory (symlinks are refused regardless).
pub fn scaffold_new_source_with(
    name: &str,
    output_dir: &Path,
    force: bool,
) -> Result<ScaffoldReport, OpsError> {
    if !NAME_RE.is_match(name) {
        return Err(OpsError::Scaffold(format!(
            "connector name must match ^[a-z][a-z0-9_]{{1,48}}$ (safe snake_case), got {name:?}"
        )));
    }
    let api_key_env = derive_api_key_env(name)?;
    refuse_symlink(output_dir)
        .map_err(|_| OpsError::Scaffold("output directory must not be a symlink".into()))?;
    std::fs::create_dir_all(output_dir)
        .map_err(|e| OpsError::io("cannot create output directory", e))?;
    let base = std::fs::canonicalize(output_dir)
        .map_err(|e| OpsError::io("cannot resolve output directory", e))?;
    let dir = base.join(name);
    match std::fs::symlink_metadata(&dir) {
        Ok(m) if m.file_type().is_symlink() => {
            return Err(OpsError::Scaffold(format!(
                "refusing symlinked target {}",
                dir.display()
            )));
        }
        Ok(m) if !m.is_dir() => {
            return Err(OpsError::Scaffold(format!(
                "target exists and is not a directory: {}",
                dir.display()
            )));
        }
        Ok(_) if !force => {
            return Err(OpsError::Scaffold(format!(
                "target directory already exists: {} (pass force to overwrite)",
                dir.display()
            )));
        }
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            use std::os::unix::fs::DirBuilderExt;
            std::fs::DirBuilder::new()
                .mode(0o700)
                .create(&dir)
                .map_err(|e| OpsError::io("cannot create connector directory", e))?;
        }
        Err(e) => return Err(OpsError::io("cannot inspect target directory", e)),
    }

    let source_path = dir.join("source.py");
    let snippet = json!({
        "name": name,
        "provider": "dlt_source",
        "kind": "dlt_source",
        "enabled": true,
        "consumer_id": "example-store",
        "account_id": name,
        "pipeline_name": name,
        "dataset_name": format!("src_{name}"),
        "database_filename": format!("{name}_raw.duckdb"),
        "required_env": [api_key_env],
        "schedule": {"interval_seconds": 3600},
        "incremental": {"lookback_days": 3},
        "timeout_seconds": 900,
        "source": {
            "entrypoint": {"mode": "script", "path": source_path.to_string_lossy()},
            "args_template": SCAFFOLD_ARGS_TEMPLATE,
            "probe_args": ["--probe"],
            "readonly_asserted": false,
        },
    });
    let render = |template: &str| {
        template
            .replace("__NAME__", name)
            .replace("__ENV__", &api_key_env)
    };
    let files = [
        (source_path.clone(), render(SOURCE_PY)),
        (dir.join("test_source.py"), render(TEST_SOURCE_PY)),
        (
            dir.join("manifest-snippet.json"),
            dumps_pretty_sorted(&snippet) + "\n",
        ),
    ];
    let mut written = Vec::new();
    for (path, body) in files {
        refuse_symlink(&path).map_err(|_| {
            OpsError::Scaffold(format!("refusing symlinked file {}", path.display()))
        })?;
        atomic_write_0600(&path, body.as_bytes())?;
        written.push(path);
    }
    Ok(ScaffoldReport {
        name: name.into(),
        dir,
        files: written,
        api_key_env,
        manifest_snippet: snippet,
    })
}

const SOURCE_PY: &str = r#"#!/usr/bin/env python3
"""__NAME__: archway-data `dlt_source` connector (scaffolded by `archway-data new-source`).

archway-data runs this script inside an isolated worker (`python -I -B`) with a scrubbed
environment that carries only the variables listed in the manifest's `required_env`:

    source.py --mode=<mode> --from <chunk_start> --to <chunk_end> --lb <lookback_days> \
              --ds <dataset_name> --db <database_path> --out <result_path>
    source.py --probe          # read-only pre-flight used by `archway-data connect --live-probe`

Contract:
  * Every run writes exactly one `archway.worker-result/1` JSON document to `--out`
    (atomic, 0600) and exits 0 on success, non-zero on failure.
  * `--probe` prints one JSON line `{"ok": bool, "readonly_verified": bool}` and must never
    write to the upstream system.
  * Never print, log or persist credential values.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
from typing import Any, Iterator

PROVIDER = "dlt_source"
WORKER_RESULT_SCHEMA = "archway.worker-result/1"
API_KEY_ENV = "__ENV__"
RESOURCE_NAME = "__NAME___records"


def fetch_records(chunk_start: str, chunk_end: str, api_key: str) -> Iterator[dict[str, Any]]:
    """Yield records for [chunk_start, chunk_end]. Replace with read-only API calls."""
    del api_key  # use it in an Authorization header; never log it
    yield {"id": f"{chunk_start}:{chunk_end}", "window_start": chunk_start, "window_end": chunk_end}


def build_resource(chunk_start: str, chunk_end: str, api_key: str):
    import dlt  # imported lazily so --probe and the offline tests need no dlt install

    @dlt.resource(name=RESOURCE_NAME, write_disposition="merge", primary_key="id")
    def records() -> Iterator[dict[str, Any]]:
        yield from fetch_records(chunk_start, chunk_end, api_key)

    return records


def write_worker_result(path: str, payload: dict[str, Any]) -> None:
    """Atomically write an owner-only (0600) worker result."""
    doc = {"schema": WORKER_RESULT_SCHEMA, "provider": PROVIDER, **payload}
    directory = os.path.dirname(os.path.abspath(path)) or "."
    fd, tmp = tempfile.mkstemp(prefix=".worker-result.", dir=directory)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(doc, stream, sort_keys=True)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except FileNotFoundError:
            pass
        raise


def probe() -> int:
    """Read-only pre-flight. Replace with one metadata request; only report
    readonly_verified=True once the credential is proven unable to write."""
    ok = bool(os.environ.get(API_KEY_ENV, "").strip())
    print(json.dumps({"ok": ok, "readonly_verified": False}, sort_keys=True))
    return 0 if ok else 2


def run(args: argparse.Namespace) -> int:
    api_key = os.environ.get(API_KEY_ENV, "")
    try:
        import dlt

        pipeline = dlt.pipeline(
            pipeline_name="__NAME__",
            destination=dlt.destinations.duckdb(args.db),
            dataset_name=args.ds,
        )
        info = pipeline.run(build_resource(args.chunk_start, args.chunk_end, api_key))
        counts: dict[str, int] = {}
        try:
            counts = dict(pipeline.last_trace.last_normalize_info.row_counts)
        except Exception:  # noqa: BLE001 - row counts are best effort
            counts = {}
        tables = sorted(t for t in counts if not t.startswith("_dlt"))
        load_ids = [str(i) for i in (getattr(info, "loads_ids", None) or [])]
        write_worker_result(args.out, {
            "status": "native_loaded" if load_ids else "native_no_new_load",
            "native_load_ids": load_ids,
            "rows_loaded": sum(counts[t] for t in tables),
            "tables_touched": tables,
        })
        return 0
    except Exception as exc:  # noqa: BLE001 - report a stable code, never the message
        write_worker_result(args.out, {"status": "failed", "diagnostic_code": type(exc).__name__.lower()})
        return 1


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="__NAME__ dlt_source connector")
    parser.add_argument("--probe", action="store_true")
    parser.add_argument("--mode", default="sync")
    parser.add_argument("--from", dest="chunk_start", default="")
    parser.add_argument("--to", dest="chunk_end", default="")
    parser.add_argument("--lb", dest="lookback_days", type=int, default=0)
    parser.add_argument("--ds", default="")
    parser.add_argument("--db", default="")
    parser.add_argument("--out", default="")
    args = parser.parse_args(argv)
    if not args.probe and not (args.ds and args.db and args.out):
        parser.error("--ds, --db and --out are required unless --probe")
    return args


def main(argv: list[str] | None = None) -> int:
    args = parse_args(sys.argv[1:] if argv is None else argv)
    return probe() if args.probe else run(args)


if __name__ == "__main__":
    raise SystemExit(main())
"#;

const TEST_SOURCE_PY: &str = r#"#!/usr/bin/env python3
"""Offline contract tests for the __NAME__ connector (no network, no dlt).

Run: python -I -B -m unittest discover -s <this directory> -p 'test_*.py'
"""

from __future__ import annotations

import contextlib
import importlib.util
import io
import json
import os
from pathlib import Path
import stat
import tempfile
import unittest
from unittest import mock

HERE = Path(__file__).resolve().parent


def load_source():
    spec = importlib.util.spec_from_file_location("__NAME___source", HERE / "source.py")
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


class ContractTest(unittest.TestCase):
    def setUp(self) -> None:
        self.src = load_source()

    def test_fixture_records_have_primary_key(self) -> None:
        rows = list(self.src.fetch_records("2026-01-01", "2026-01-07", "fixture-key"))
        self.assertTrue(rows)
        for row in rows:
            self.assertIn("id", row)
            self.assertNotIn("fixture-key", json.dumps(row))

    def test_worker_result_is_atomic_0600(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out = os.path.join(tmp, "result.json")
            self.src.write_worker_result(out, {"status": "native_no_new_load", "native_load_ids": []})
            self.assertEqual(stat.S_IMODE(os.stat(out).st_mode), 0o600)
            with open(out, encoding="utf-8") as fh:
                doc = json.load(fh)
            self.assertEqual(doc["schema"], "archway.worker-result/1")
            self.assertEqual(doc["provider"], "dlt_source")
            self.assertEqual(sorted(os.listdir(tmp)), ["result.json"])

    def test_probe_is_read_only_and_reports_missing_credentials(self) -> None:
        for value, ok in (("", False), ("fixture-key", True)):
            buf = io.StringIO()
            with mock.patch.dict(os.environ, {self.src.API_KEY_ENV: value}), contextlib.redirect_stdout(buf):
                code = self.src.main(["--probe"])
            doc = json.loads(buf.getvalue().strip().splitlines()[-1])
            self.assertIs(doc["ok"], ok)
            self.assertIs(doc["readonly_verified"], False)
            self.assertEqual(code, 0 if ok else 2)
            self.assertNotIn("fixture-key", buf.getvalue())

    def test_manifest_snippet_matches_contract(self) -> None:
        snippet = json.loads((HERE / "manifest-snippet.json").read_text(encoding="utf-8"))
        self.assertEqual(snippet["kind"], "dlt_source")
        self.assertEqual(snippet["provider"], "dlt_source")
        self.assertEqual(snippet["required_env"], [self.src.API_KEY_ENV])
        self.assertEqual(snippet["source"]["probe_args"], ["--probe"])
        self.assertEqual(Path(snippet["source"]["entrypoint"]["path"]), HERE / "source.py")


if __name__ == "__main__":
    unittest.main()
"#;
