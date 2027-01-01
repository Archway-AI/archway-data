#![forbid(unsafe_code)]

use std::process::Command;

use serde_json::Value;

#[test]
fn generated_klaviyo_pack_replays_both_campaign_relationships_offline() {
    let dir = tempfile::tempdir().unwrap();
    let result = Command::new(env!("CARGO_BIN_EXE_archway-data"))
        .current_dir(dir.path())
        .env_clear()
        .args([
            "generate-source",
            "--provider",
            "klaviyo",
            "--output-dir",
            "pack",
            "--verify",
        ])
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let report: Value = serde_json::from_slice(&result.stdout).unwrap();
    let verified = &report["verification"];
    assert_eq!(verified["offline"]["passed"], true);
    for name in ["campaign_message", "campaign_audience"] {
        assert_eq!(verified["view_rows"][name], 1);
        assert_eq!(verified["table_rows"][format!("{name}s")], 1);
    }
}
