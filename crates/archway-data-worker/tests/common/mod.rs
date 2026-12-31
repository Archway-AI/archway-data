//! Shared fixtures: a throwaway `python3 -m venv --without-pip` with fake, zero-network
//! connector modules installed into its site-packages. No private packages, no real
//! credentials (every "secret" below is an obviously fake test literal).
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use archway_data_worker::{JobKind, JobOp, WorkerJobRequest};

/// Simulated heavy import (stands in for `dlt` + `duckdb` + provider import cost).
pub const SIMULATED_IMPORT_SECONDS: f64 = 0.25;

pub const FAKE_RUNTIME_CLI: &str = r#"
import json, os, sys, time

time.sleep(float(os.environ.get("FAKE_IMPORT_SECONDS", "__SIMULATED_IMPORT_SECONDS__")))
IMPORT_COUNT = globals().get("IMPORT_COUNT", 0) + 1


def _append(path, line):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
    try:
        os.write(fd, (line + "\n").encode())
    finally:
        os.close(fd)


# SP1 sp1-merged-main archway_runtime_cli.py subcommands; anything else is refused
# exactly like SP1 (`argument_invalid`, exit 2).
SP1_COMMANDS = ("status", "validate", "cleanup-plan", "run", "transform", "resume", "reconcile", "backfill")


def _refused(command):
    print(json.dumps({"command": command, "diagnostic_code": "argument_invalid", "status": "refused"}))
    return 2


def main(argv):
    args = list(argv)
    if not args or args[0] not in SP1_COMMANDS:
        return _refused("unknown")
    opts = {}
    i = 1
    while i < len(args):
        if args[i].startswith("--") and i + 1 < len(args):
            opts[args[i][2:]] = args[i + 1]
            i += 2
        else:
            i += 1
    if args[0] == "validate":
        if len(args) != 3 or not opts.get("config"):
            return _refused("validate")
        print(json.dumps({"command": "validate", "diagnostic_code": "ok", "status": "shape_valid"}))
        return 0
    behavior = opts.get("behavior", "ok")
    print("noisy connector log line on stdout")
    sys.stderr.write("noisy connector stderr line\n")
    os.write(1, b"raw fd1 write from a C-level library\n")
    ledger = opts.get("ledger")
    key = opts.get("attempt-key", "")
    if ledger:
        _append(ledger, "attempt " + key)
    if behavior == "sleep" or behavior == "hang_after_accept":
        time.sleep(float(opts.get("seconds", "30")))
    if behavior == "crash_after_accept":
        os._exit(3)
    if behavior == "fail":
        sys.stderr.write("provider failed using token %s\n" % os.environ.get("SECRET_A", ""))
        return 2
    if behavior == "raise":
        raise RuntimeError("boom with %s" % os.environ.get("SECRET_A", "<absent>"))
    if behavior == "alloc":
        blob = bytearray(int(opts.get("bytes", "0")))
        blob[0:1] = b"x"
    if behavior == "no_result":
        return 0
    if behavior == "invalid_result":
        print(json.dumps({"schema": "archway.worker-result/1", "provider": "someone_else", "status": "loaded"}))
        return 0
    if ledger:
        with open(ledger) as fh:
            lines = fh.read().splitlines()
        if ("commit " + key) not in lines:
            _append(ledger, "commit " + key)
    secret_a = os.environ.get("SECRET_A")
    preflight = {
        "pid": os.getpid(),
        "secret_a_present": secret_a is not None,
        "doppler_present": any(k.startswith("DOPPLER_") for k in os.environ),
        "env_keys": sorted(os.environ),
        "import_count": IMPORT_COUNT,
    }
    if behavior == "echo_secret":
        preflight["echo"] = "value=%s" % secret_a
    status, diag = "native_loaded", None
    if behavior == "detail_diag":
        diag = "detail_%s" % secret_a
        preflight["echo"] = secret_a
    if behavior == "custom_status":
        status, diag = "custom_%s" % secret_a, "ok"
    print(json.dumps({
        "schema": "archway.worker-result/1",
        "provider": opts.get("provider", "stripe"),
        "status": status,
        "diagnostic_code": diag,
        "native_load_ids": ["load-1"],
        "rows_loaded": 3,
        "tables_touched": ["orders"],
        "preflight": preflight,
    }))
    return 0
"#;

pub const FAKE_DLT_SOURCE: &str = r#"
import json, os, sys


def main(argv):
    opts = {}
    i = 0
    while i < len(argv):
        if argv[i].startswith("--") and i + 1 < len(argv):
            opts[argv[i][2:]] = argv[i + 1]
            i += 2
        else:
            i += 1
    sys.stderr.write("source debug token=%s\n" % os.environ.get("SOURCE_API_KEY", ""))
    print("noisy dlt source stdout")
    path = opts["result"]
    payload = json.dumps({
        "schema": "archway.worker-result/1",
        "provider": "dlt_source",
        "status": "loaded",
        "rows_loaded": 7,
        "tables_touched": ["events"],
        "preflight": {
            "doppler_present": any(k.startswith("DOPPLER_") for k in os.environ),
            "key_present": "SOURCE_API_KEY" in os.environ,
            "pid": os.getpid(),
            "argv_mode": opts.get("mode", ""),
        },
    }).encode()
    style = opts.get("style", "ok")
    raw = {
        "no_schema": b'{"provider":"dlt_source","status":"loaded","rows_loaded":7}',
        "wrong_schema": b'{"schema":"archway.worker-result/2","provider":"dlt_source","status":"loaded"}',
        "null_schema": b'{"schema":null,"provider":"dlt_source","status":"loaded"}',
        "dup_keys": b'{"schema":"archway.worker-result/1","status":"failed","status":"loaded"}',
        "nan": b'{"schema":"archway.worker-result/1","status":"loaded","rows_loaded":NaN}',
        "infinity": b'{"schema":"archway.worker-result/1","status":"loaded","rows_loaded":-Infinity}',
    }.get(style)
    if raw is not None:
        payload = raw
        style = "ok"
    if style == "symlink":
        target = path + ".target"
        fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        os.write(fd, payload)
        os.close(fd)
        os.symlink(target, path)
        return 0
    if style == "missing":
        return 0
    if style == "fail":
        return 4
    mode = 0o644 if style == "loose" else 0o600
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, mode)
    os.fchmod(fd, mode)
    os.write(fd, payload)
    os.close(fd)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
"#;

pub struct PyEnv {
    _tmp: tempfile::TempDir,
    /// Canonical (symlink-free) temp root.
    pub root: PathBuf,
    pub venv_python: PathBuf,
    pub site: PathBuf,
    pub script: PathBuf,
}

pub fn setup() -> PyEnv {
    let tmp = tempfile::tempdir().expect("tempdir");
    let root = fs::canonicalize(tmp.path()).expect("canonicalize");
    let venv = root.join("venv");
    let status = Command::new("python3")
        .args(["-m", "venv", "--without-pip"])
        .arg(&venv)
        .env_remove("PYTHONPATH")
        .status()
        .expect("python3 must be installed");
    assert!(status.success(), "python3 -m venv failed");
    let venv_python = venv.join("bin").join("python");
    let out = Command::new(&venv_python)
        .args([
            "-I",
            "-c",
            "import sysconfig; print(sysconfig.get_paths()['purelib'])",
        ])
        .output()
        .expect("venv python");
    let site = PathBuf::from(String::from_utf8(out.stdout).unwrap().trim());
    fs::create_dir_all(site.join("archway_runtime_cli")).unwrap();
    fs::write(
        site.join("archway_runtime_cli").join("__init__.py"),
        FAKE_RUNTIME_CLI.replace(
            "__SIMULATED_IMPORT_SECONDS__",
            &SIMULATED_IMPORT_SECONDS.to_string(),
        ),
    )
    .unwrap();
    fs::write(
        site.join("archway_runtime_cli").join("__main__.py"),
        "import sys\nfrom archway_runtime_cli import main\nsys.exit(main(sys.argv[1:]))\n",
    )
    .unwrap();
    fs::write(site.join("fake_dlt_mod.py"), FAKE_DLT_SOURCE).unwrap();
    let script = root.join("fake_dlt_source.py");
    fs::write(&script, FAKE_DLT_SOURCE).unwrap();
    PyEnv {
        _tmp: tmp,
        root,
        venv_python,
        site,
        script,
    }
}

impl PyEnv {
    pub fn package_job(
        &self,
        tenant: &str,
        extra: &[&str],
        env: &[(&str, &str)],
        timeout: Duration,
    ) -> WorkerJobRequest {
        let mut args = vec![
            "run".to_string(),
            "--config".to_string(),
            self.root.join("runtime.json").display().to_string(),
        ];
        args.extend(extra.iter().map(|s| s.to_string()));
        WorkerJobRequest {
            op: JobOp::Run,
            provider: "stripe".into(),
            kind: JobKind::ArchwayPackage,
            venv_python: self.venv_python.clone(),
            tenant_isolation_key: tenant.into(),
            args,
            scoped_env: env_map(env),
            result_dir: None,
            timeout,
        }
    }
}

pub fn env_map(env: &[(&str, &str)]) -> BTreeMap<String, String> {
    env.iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

pub fn pid_alive(pid: u32) -> bool {
    rustix::process::Pid::from_raw(pid as i32)
        .is_some_and(|p| rustix::process::test_kill_process(p).is_ok())
}

pub fn median(values: &mut [u64]) -> u64 {
    values.sort_unstable();
    values[values.len() / 2]
}

pub fn read_lines(path: &Path) -> Vec<String> {
    fs::read_to_string(path)
        .map(|s| s.lines().map(str::to_string).collect())
        .unwrap_or_default()
}
