//! Runs the stdlib unit tests for the bundled warm worker server under `python3 -I -B`.

use std::path::Path;
use std::process::Command;

#[test]
fn server_py_unittests_pass() {
    let script = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../python/archway_data_worker/test_server.py");
    let out = Command::new("python3")
        .args(["-I", "-B"])
        .arg(&script)
        .env_remove("PYTHONPATH")
        .output()
        .expect("python3 must be installed");
    assert!(
        out.status.success(),
        "server.py unittests failed:\n{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}
