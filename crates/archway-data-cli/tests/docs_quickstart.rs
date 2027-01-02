#![forbid(unsafe_code)]

//! Runs the commands from the README and docs/quickstart.md against the built binary.

use std::path::Path;
use std::process::Command;

use serde_json::{Value, json};

const TOKEN_PREFIXES: [&str; 17] = [
    "sk_live_",
    "sk_test_",
    "rk_live_",
    "shpat_",
    "shpca_",
    "shppa_",
    "shpss_",
    "xoxb-",
    "xoxp-",
    "ghp_",
    "github_pat_",
    "glpat-",
    "AKIA",
    "ASIA",
    "ya29.",
    "AIza",
    "eyJ",
];
const MARKERS: [&str; 6] = [
    "-----BEGIN",
    "private key",
    "bearer ",
    "authorization:",
    "password=",
    "api_key=",
];

/// Synthetic secret-shaped values placed in every command's environment.
fn canaries() -> [(&'static str, String); 3] {
    [
        (
            "SHOPIFY_ACCESS_TOKEN",
            format!("{}SyntheticDocsCanary0123", "shpat_"),
        ),
        (
            "STRIPE_API_KEY",
            format!("{}SyntheticDocsCanary0123", "sk_test_"),
        ),
        ("AWS_ACCESS_KEY_ID", format!("{}SYNTHETICDOCS000", "AKIA")),
    ]
}

fn secret_shapes(text: &str) -> Vec<String> {
    let token = |c: &char| c.is_ascii_alphanumeric() || matches!(*c, '_' | '-' | '.' | '/' | '+');
    let mut found = Vec::new();
    for prefix in TOKEN_PREFIXES {
        for (at, _) in text.match_indices(prefix) {
            let run = text[at + prefix.len()..].chars().take_while(token).count();
            if run >= 12 {
                found.push(format!("{prefix} followed by {run} token characters"));
            }
        }
    }
    let lower = text.to_ascii_lowercase();
    found.extend(
        MARKERS
            .iter()
            .filter(|m| lower.contains(&m.to_ascii_lowercase()))
            .map(|m| m.to_string()),
    );
    for (at, _) in text.match_indices("://") {
        let authority: String = text[at + 3..]
            .chars()
            .take_while(|c| !matches!(*c, '/' | '"' | ' ' | '?' | '#' | '\n'))
            .collect();
        if authority.contains('@') {
            found.push("URL with user info".into());
        }
    }
    found
}

fn archway(root: &Path, args: &[&str]) -> Value {
    let canaries = canaries();
    let out = Command::new(env!("CARGO_BIN_EXE_archway-data"))
        .current_dir(root)
        .env_clear()
        .envs(canaries.clone())
        .args(args)
        .output()
        .unwrap();
    let stdout = String::from_utf8(out.stdout).unwrap();
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert_eq!(out.status.code(), Some(0), "{args:?}: {stderr}");
    for text in [&stdout, &stderr] {
        assert_eq!(secret_shapes(text), Vec::<String>::new(), "{args:?}");
        for (_, value) in &canaries {
            assert!(
                !text.contains(value.as_str()),
                "{args:?} echoed the environment"
            );
        }
    }
    assert_eq!(stdout.lines().count(), 1, "{args:?}: {stdout}");
    serde_json::from_str(&stdout).unwrap()
}

fn with_manifest(command: &str) -> [&str; 3] {
    [command, "--manifest", "store-manifest.json"]
}

fn names(items: &Value, key: &str) -> Vec<String> {
    items
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c[key].as_str().unwrap().to_string())
        .collect()
}

#[test]
fn secret_scan_flags_each_shape_and_ignores_plain_output() {
    let dsn = "postgresql://loader:pw@db.example.invalid/analytics".to_string();
    let header = "Authorization: token".to_string();
    for (_, text) in canaries()
        .into_iter()
        .chain([("dsn", dsn), ("header", header)])
    {
        assert_eq!(secret_shapes(&format!("x={text} ")).len(), 1, "{text}");
    }
    assert!(secret_shapes("sk_live_ short, Asia/Tokyo, file:///tmp/a@b").is_empty());
}

#[test]
fn documented_quickstart_commands_run_offline_with_stable_json() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let connectors = ["shopify", "klaviyo", "meta_ads", "google_ads", "stripe"];

    let demo = archway(&root, &["demo", "--dir", "."]);
    assert_eq!(demo["command"], "demo");
    assert_eq!(demo["status"], "ok");
    assert_eq!(
        demo["manifest_path"],
        root.join("store-manifest.json").to_str().unwrap()
    );
    assert_eq!(demo["kpis"]["connectors_ok"], 5);
    assert_eq!(demo["kpis"]["reconcile_checks_passed"], 4);
    assert_eq!(
        demo["doctor"]["summary"],
        json!({"ok": 14, "warn": 0, "fail": 0})
    );

    let validate = archway(&root, &with_manifest("validate"));
    assert_eq!(validate["schema"], "archway.sync-manifest/2");
    assert_eq!(validate["status"], "ok");
    assert_eq!(validate["enabled_connectors"], json!(connectors));

    let plan = archway(&root, &with_manifest("plan"));
    assert_eq!(plan["command"], "plan");
    assert_eq!(names(&plan["connectors"], "name"), connectors);

    let status = archway(&root, &with_manifest("status"));
    assert_eq!(status["command"], "status");
    assert_eq!(names(&status["connectors"], "name"), connectors);
    for connector in status["connectors"].as_array().unwrap() {
        assert_eq!(connector["consecutive_failures"], 0, "{connector}");
    }

    let doctor = archway(&root, &with_manifest("doctor"));
    assert_eq!(doctor["schema"], "archway.doctor/1");
    assert_eq!(doctor["status"], "ok");
    assert_eq!(doctor["summary"], json!({"ok": 14, "warn": 0, "fail": 0}));

    let reconcile = archway(&root, &with_manifest("reconcile"));
    assert_eq!(reconcile["schema"], "archway.reconcile-receipt/1");
    assert_eq!(reconcile["status"], "ok");
    assert_eq!(names(&reconcile["checks"], "status"), ["ok"; 4]);

    let savings = archway(&root, &["estimate-savings", "--mar", "5000000"]);
    assert_eq!(savings["schema"], "archway.savings/1");
    assert_eq!(savings["mode"], "what_if");
    assert_eq!(savings["total_mar"], 5_000_000);
    let monthly = |vendor: &str| savings["costs"][vendor]["monthly_usd"].as_f64().unwrap();
    assert_eq!(monthly("fivetran"), 5.0 * 500.0);
    assert_eq!(monthly("airbyte"), 5.0 * 15.0);
    assert_eq!(monthly("archway_self_hosted"), 12.0);

    let packs = archway(&root, &["generate-source", "--list"]);
    assert_eq!(packs["command"], "generate-source");
    assert_eq!(packs["status"], "ok");
    let certifications = names(&packs["providers"], "certification");
    assert_eq!(certifications.len(), 26);
    assert_eq!(
        certifications
            .iter()
            .filter(|c| *c == "offline_raw")
            .count(),
        5
    );
}

fn files_under(dir: &Path, found: &mut Vec<std::path::PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            files_under(&path, found);
        } else {
            found.push(path);
        }
    }
}

#[test]
fn documented_init_bundle_validates_and_plans_offline() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let connectors = ["shopify", "klaviyo", "meta_ads", "google_ads", "stripe"];

    // The README and docs/quickstart.md command, run from the parent of `shop`.
    let init = archway(
        &root,
        &["init", "--dir", "shop", "--bundle", "shopify-growth"],
    );
    assert_eq!(init["directory"], "shop");
    assert_eq!(init["manifest_path"], "shop/store-manifest.json");
    let created = names_of(&init["files"]);
    for connector in connectors {
        for file in ["source.rest.json", "erd-audit.json", "compat_views.sql"] {
            let path = format!("shop/sources/{connector}/{file}");
            assert!(created.contains(&path), "init did not report {path}");
        }
    }
    assert_eq!(created.len(), connectors.len() * 3 + 3, "{created:?}");

    let shop = root.join("shop");
    let manifest = shop.join("store-manifest.json");
    let manifest = manifest.to_str().unwrap();

    let validate = archway(&root, &["validate", "--manifest", manifest]);
    assert_eq!(validate["schema"], "archway.sync-manifest/2");
    assert_eq!(validate["status"], "ok");
    assert_eq!(validate["connectors"], 5);
    assert_eq!(validate["enabled_connectors"], json!(connectors));

    let plan = archway(&root, &["plan", "--manifest", manifest]);
    assert_eq!(plan["command"], "plan");
    assert_eq!(names(&plan["connectors"], "name"), connectors);
    assert_eq!(names(&plan["connectors"], "kind"), ["rest_source"; 5]);
    for connector in plan["connectors"].as_array().unwrap() {
        assert_eq!(connector["enabled"], true, "{connector}");
    }

    // Nothing the commands wrote, the ledger included, holds a value from the
    // environment.
    let mut files = Vec::new();
    files_under(&shop, &mut files);
    assert!(files.len() >= created.len(), "{files:?}");
    for file in &files {
        let bytes = std::fs::read(file).unwrap();
        let text = String::from_utf8_lossy(&bytes);
        for (_, value) in canaries() {
            assert!(
                !text.contains(value.as_str()),
                "{} holds a secret",
                file.display()
            );
        }
    }
    // Every template line is a variable name with no value.
    let template = std::fs::read_to_string(shop.join(".env.example")).unwrap();
    assert!(template.contains("SHOPIFY_ACCESS_TOKEN=\n"), "{template}");
    for line in template.lines() {
        let (name, value) = line.split_once('=').unwrap();
        assert!(
            !name.is_empty()
                && name
                    .bytes()
                    .all(|b| b.is_ascii_uppercase() || b == b'_' || b.is_ascii_digit()),
            "{line}"
        );
        assert!(matches!(value, "" | " # optional"), "{line}");
    }
}

fn names_of(items: &Value) -> Vec<String> {
    items
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item.as_str().unwrap().to_string())
        .collect()
}
