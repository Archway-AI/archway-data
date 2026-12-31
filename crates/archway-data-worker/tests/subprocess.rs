//! Legacy subprocess engine integration tests against a real local `python3`.

mod common;

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use archway_data_manifest::{DltEntrypoint, InvocationParams, parse_manifest_bytes};
use archway_data_worker::{
    EngineUsed, JobKind, JobOp, ResultDir, WorkerError, WorkerJobRequest, run_subprocess_job,
    run_subprocess_worker,
};
use common::{env_map, setup};

const T: Duration = Duration::from_secs(30);
const SECRET: &str = "src_fake_key_24680";
const DOPPLER: &str = "dp.st.fake-test-token";

fn dlt_job(py: &common::PyEnv, kind: JobKind, style: &str) -> WorkerJobRequest {
    let rd = ResultDir::create_in(&py.root.join("ops")).unwrap();
    WorkerJobRequest {
        op: JobOp::Run,
        provider: "dlt_source".into(),
        kind,
        venv_python: py.venv_python.clone(),
        tenant_isolation_key: "t".into(),
        args: vec![
            "--result".into(),
            rd.result_path().display().to_string(),
            "--style".into(),
            style.into(),
        ],
        scoped_env: env_map(&[("SOURCE_API_KEY", SECRET), ("DOPPLER_TOKEN", DOPPLER)]),
        result_dir: Some(rd),
        timeout: T,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dlt_source_script_and_module_results_are_validated() {
    let py = setup();
    let script = JobKind::DltSource(DltEntrypoint::Script {
        path: py.script.clone(),
    });
    let module = JobKind::DltSource(DltEntrypoint::Module {
        module: "fake_dlt_mod".into(),
    });
    for kind in [script.clone(), module.clone()] {
        let out = run_subprocess_job(&dlt_job(&py, kind, "ok")).await.unwrap();
        assert!(out.success, "{:?}", out.error);
        assert_eq!(out.engine_used, EngineUsed::Subprocess);
        assert!(out.cold_spawn && !out.worker_reused);
        let r = out.result.as_ref().unwrap();
        assert_eq!(r.status, "loaded");
        assert_eq!(r.tables_touched, vec!["events".to_string()]);
        let pf = r.preflight.as_ref().unwrap();
        assert_eq!(pf["key_present"], true);
        assert_eq!(pf["doppler_present"], false, "DOPPLER_* must be stripped");
        // The source printed its credential to stderr; it is scrubbed.
        assert!(
            out.stderr_tail.contains("source debug token=[REDACTED]"),
            "{}",
            out.stderr_tail
        );
        assert!(!format!("{out:?}").contains(SECRET));
    }

    let loose = run_subprocess_job(&dlt_job(&py, script.clone(), "loose"))
        .await
        .unwrap();
    assert!(!loose.success);
    assert!(loose.error.as_ref().unwrap().contains("0600"));

    let link = run_subprocess_job(&dlt_job(&py, script.clone(), "symlink"))
        .await
        .unwrap();
    assert!(!link.success);
    assert!(link.error.as_ref().unwrap().contains("symlink"));
    assert!(link.result.is_none());

    let missing = run_subprocess_job(&dlt_job(&py, module.clone(), "missing"))
        .await
        .unwrap();
    assert!(!missing.success);
    assert!(missing.error.unwrap().contains("did not write"));

    let failed = run_subprocess_job(&dlt_job(&py, module, "fail"))
        .await
        .unwrap();
    assert!(!failed.success);
    assert_eq!(failed.returncode, Some(4));
    let err = failed.error.unwrap();
    assert!(err.contains("[REDACTED]") && !err.contains(SECRET), "{err}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn archway_package_subprocess_parses_last_json_line_and_scrubs() {
    let py = setup();
    let job = py.package_job(
        "t",
        &[],
        &[("SECRET_A", "alpha_secret_123"), ("DOPPLER_TOKEN", DOPPLER)],
        T,
    );
    let out = run_subprocess_job(&job).await.unwrap();
    assert!(out.success, "{:?}", out.error);
    let pf = out.result.unwrap().preflight.unwrap();
    assert_eq!(pf["secret_a_present"], true);
    assert_eq!(pf["doppler_present"], false);
    let keys: Vec<String> = serde_json::from_value(pf["env_keys"].clone()).unwrap();
    for key in &keys {
        assert!(
            [
                "PATH",
                "HOME",
                "LANG",
                "LC_ALL",
                "TMPDIR",
                "TZ",
                "SSL_CERT_FILE",
                "SSL_CERT_DIR",
                "REQUESTS_CA_BUNDLE",
                "UV_CACHE_DIR",
                "SECRET_A",
                "DO_NOT_TRACK",
                "PYTHONDONTWRITEBYTECODE",
                "ENABLE_RUNTIME_TRACE",
                "RUNTIME__DLTHUB_TELEMETRY",
                "DLT_PIPELINE__RUNTIME__DLTHUB_TELEMETRY",
                "__CF_USER_TEXT_ENCODING",
                "LC_CTYPE"
            ]
            .contains(&key.as_str()),
            "unexpected env var leaked into the worker: {key}"
        );
    }

    let failing = py.package_job(
        "t",
        &["--behavior", "fail"],
        &[("SECRET_A", "alpha_secret_123")],
        T,
    );
    let out = run_subprocess_job(&failing).await.unwrap();
    assert!(!out.success);
    assert_eq!(out.returncode, Some(2));
    assert!(out.stderr_tail.contains("[REDACTED]"));
    assert!(!format!("{out:?}").contains("alpha_secret_123"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn subprocess_timeout_kills_child() {
    let py = setup();
    let started = Instant::now();
    let job = py.package_job(
        "t",
        &["--behavior", "sleep", "--seconds", "30"],
        &[],
        Duration::from_secs(1),
    );
    let err = run_subprocess_job(&job).await.unwrap_err();
    assert!(matches!(err, WorkerError::Timeout { .. }), "{err}");
    assert!(started.elapsed() < Duration::from_secs(10));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manifest_connector_runs_through_subprocess_worker() {
    let py = setup();
    for d in ["work", "state", "receipts"] {
        std::fs::create_dir_all(py.root.join(d)).unwrap();
    }
    let manifest = serde_json::json!({
        "schema": "archway.sync-manifest/2",
        "merchant_id": "test-merchant",
        "work_root": py.root.join("work"),
        "state_root": py.root.join("state"),
        "receipt_dir": py.root.join("receipts"),
        "connectors": [{
            "name": "events_src",
            "provider": "dlt_source",
            "kind": "dlt_source",
            "consumer_id": "test-consumer",
            "account_id": "acct-test",
            "pipeline_name": "events_pipeline",
            "dataset_name": "src_events",
            "database_filename": "events_raw.duckdb",
            "venv_python": py.venv_python,
            "required_env": ["SOURCE_API_KEY"],
            "schedule": {"interval_seconds": 3600},
            "timeout_seconds": 60,
            "source": {
                "entrypoint": {"mode": "script", "path": py.script},
                "args_template": ["--result", "{result_path}", "--mode", "{mode}", "--db", "{database_path}"],
                "probe_args": ["--probe"],
                "readonly_asserted": true
            }
        }]
    });
    let manifest =
        parse_manifest_bytes(manifest.to_string().as_bytes()).expect("valid test manifest");
    let connector = manifest.connector("events_src").unwrap();
    let params = InvocationParams::incremental(None);
    let cfg = py.root.join("runtime.json");

    let mut env = BTreeMap::new();
    env.insert("SOURCE_API_KEY".to_string(), SECRET.to_string());
    env.insert("DOPPLER_TOKEN".to_string(), DOPPLER.to_string());
    let job = WorkerJobRequest::for_connector(
        &manifest,
        connector,
        &params,
        env.clone(),
        &cfg,
        JobOp::Run,
    )
    .unwrap();
    assert_eq!(job.tenant_isolation_key, "test-merchant:test-consumer");
    assert_eq!(job.timeout, Duration::from_secs(60));
    let rp = job.result_path().unwrap();
    assert!(rp.starts_with(py.root.join("state/connectors/events_src/ops")));
    assert_eq!(job.args[1], rp.display().to_string());
    assert_eq!(job.args[3], "incremental");
    assert!(job.args[5].ends_with("work/duckdb/events_raw.duckdb"));
    drop(job);

    let out = run_subprocess_worker(&manifest, connector, &params, env, &cfg, T)
        .await
        .unwrap();
    assert!(out.success, "{:?}", out.error);
    let pf = out.result.unwrap().preflight.unwrap();
    assert_eq!(pf["argv_mode"], "incremental");
    assert_eq!(pf["doppler_present"], false);
    assert!(!format!("{:?}", out.stderr_tail).contains(SECRET));
    // The private result directory is cleaned up after the run.
    let ops = py.root.join("state/connectors/events_src/ops");
    assert_eq!(std::fs::read_dir(&ops).unwrap().count(), 0);

    let probe = WorkerJobRequest::for_connector(
        &manifest,
        connector,
        &params,
        BTreeMap::new(),
        &cfg,
        JobOp::Probe,
    )
    .unwrap();
    assert_eq!(probe.args, vec!["--probe".to_string()]);
    assert!(probe.result_dir.is_none());
}

/// Codex reproducer on the subprocess engine: unknown `status` / `diagnostic_code` text is
/// scrubbed while known literals (`native_loaded`, `ok`) survive colliding secrets.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn subprocess_scrubs_unknown_status_and_diagnostic_literals() {
    let py = setup();
    for secret in ["native", "status", "unique_marker_999"] {
        let job = py.package_job(
            "t",
            &["--behavior", "detail_diag"],
            &[("SECRET_A", secret)],
            T,
        );
        let out = run_subprocess_job(&job).await.unwrap();
        assert!(out.success, "{:?}", out.error);
        let result = out.result.as_ref().unwrap();
        assert_eq!(result.status, "native_loaded", "{secret}");
        assert_eq!(
            result.diagnostic_code.as_deref(),
            Some("detail_[REDACTED]"),
            "{secret}"
        );
        assert_eq!(
            result.preflight.as_ref().unwrap()["echo"],
            "[REDACTED]",
            "{secret}"
        );
        assert!(!format!("{out:?}").contains("unique_marker_999"));

        let job = py.package_job(
            "t",
            &["--behavior", "custom_status"],
            &[("SECRET_A", secret)],
            T,
        );
        let out = run_subprocess_job(&job).await.unwrap();
        let result = out.result.as_ref().unwrap();
        assert_eq!(result.status, "custom_[REDACTED]", "{secret}");
        assert_eq!(result.diagnostic_code.as_deref(), Some("ok"), "{secret}");
        assert!(!format!("{out:?}").contains("unique_marker_999"));
    }
}
