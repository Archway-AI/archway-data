//! Walk the exact receipt_dir/run_id/summary.json layout relative to pinned directory
//! descriptors. No client path is accepted and no entry is reopened after validation.
use archway_data_core::{RECONCILE_RECEIPT_SCHEMA, SYNC_RECEIPT_SCHEMA};
use archway_data_manifest::StoreManifest;
use rustix::fs::{Dir, Mode, OFlags, open, openat};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs::File,
    io::{self, Read},
    os::unix::fs::MetadataExt,
    path::{Component, Path},
};

const LIMIT: u64 = 256 * 1024;
const PUBLISH_SCHEMA: &str = "archway.destination-publish/1";

fn valid_id(s: &str) -> bool {
    s.len() <= 128
        && s.as_bytes().first().is_some_and(u8::is_ascii_alphanumeric)
        && !s.contains("..")
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_-.".contains(&b))
}

// Receipts can contain arbitrary diagnostics, source paths and customer table names.
// Project counts and fixed literals only. Resolve display names through the manifest.
fn publish(receipt: &Value) -> Value {
    let kind = receipt["destination_kind"].as_str().filter(|kind| {
        matches!(
            *kind,
            "duckdb"
                | "clickhouse"
                | "snowflake"
                | "parquet_lake"
                | "bigquery"
                | "postgres"
                | "ducklake"
                | "iceberg"
        )
    });
    json!({
        "destination_kind": kind,
        "rows_exported": receipt["rows_exported"].as_u64(),
        "bytes_written": receipt["bytes_written"].as_u64(),
        "wall_ms": receipt["wall_ms"].as_u64(),
        "table_count": receipt["tables_published"].as_array().map(Vec::len),
        "replayed": receipt["replayed"].as_bool()
    })
}

fn auto_publishes(doc: &Value, manifest: &StoreManifest) -> Vec<Value> {
    let mut publishes = Vec::new();
    for row in doc["connectors"].as_array().into_iter().flatten() {
        let connector = row["name"]
            .as_str()
            .and_then(|name| manifest.connector(name));
        let report = &row["auto_publish"];
        if report["schema"] != "archway.auto-publish/1" || report["run_id"] != doc["run_id"] {
            continue;
        }
        for result in report["results"].as_array().into_iter().flatten() {
            let target =
                connector.and_then(|c| c.publish_targets.iter().find(|t| result["name"] == t.name));
            let mut item = match result["ok"].as_bool() {
                Some(true) if result["receipt"]["schema"] == PUBLISH_SCHEMA => {
                    let mut item = publish(&result["receipt"]);
                    item["status"] = json!("ok");
                    item
                }
                Some(false) => json!({"status": "failed"}),
                _ => continue,
            };
            item["ok"] = json!(result["ok"].as_bool());
            item["connector_name"] = json!(connector.map(|c| &c.name));
            item["target_name"] = json!(target.map(|t| &t.name));
            publishes.push(item);
        }
    }
    publishes
}

pub(super) fn list(manifest: &StoreManifest, secrets: &[String]) -> io::Result<Vec<Value>> {
    let path = manifest.receipt_dir.as_path();
    if !path.is_absolute() || path == Path::new("/") {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK;
    let dir_flags = flags | OFlags::DIRECTORY;
    let mut root = open("/", dir_flags, Mode::empty())?;
    for part in path.components() {
        match part {
            Component::RootDir => continue,
            Component::Normal(name) => {
                root = match openat(&root, name, dir_flags, Mode::empty()) {
                    Ok(dir) => dir,
                    Err(rustix::io::Errno::NOENT) => return Ok(vec![]),
                    Err(err) => return Err(err.into()),
                };
            }
            _ => return Err(io::ErrorKind::InvalidInput.into()),
        }
    }
    let mut newest = BTreeMap::new();
    for entry in Dir::read_from(&root)? {
        let entry = entry?;
        let Ok(id) = entry.file_name().to_str() else {
            continue;
        };
        if !valid_id(id) {
            continue;
        }
        let Ok(dir) = openat(&root, id, dir_flags, Mode::empty()) else {
            continue;
        };
        let Ok(fd) = openat(dir, "summary.json", flags, Mode::empty()) else {
            continue;
        };
        let file = File::from(fd);
        let meta = file.metadata()?;
        if !meta.is_file() || meta.nlink() != 1 || meta.len() > LIMIT {
            continue;
        }
        newest.insert((meta.modified()?, id.to_owned()), file);
        if newest.len() > 20 {
            newest.pop_first();
        }
    }
    let mut result = Vec::new();
    for ((_, id), file) in newest.into_iter().rev() {
        let mut bytes = Vec::new();
        file.take(LIMIT + 1).read_to_end(&mut bytes)?;
        if bytes.len() as u64 > LIMIT {
            continue;
        }
        let Ok(doc) = serde_json::from_slice::<Value>(&bytes) else {
            continue;
        };
        // A standalone CLI publish receipt can be saved under its publish ID.
        if doc["schema"] == PUBLISH_SCHEMA && doc["publish_id"] == id {
            let mut item = publish(&doc);
            let connector = doc["connector_name"]
                .as_str()
                .and_then(|name| manifest.connector(name));
            item["connector_name"] = json!(connector.map(|c| &c.name));
            item["status"] = json!("ok");
            let mut summary = json!({"schema":PUBLISH_SCHEMA, "publish_id":id,
                "status":"ok", "publishes":[item]});
            super::scrub(&mut summary, secrets);
            result.push(summary);
            continue;
        }
        if !matches!(
            doc["schema"].as_str(),
            Some(SYNC_RECEIPT_SCHEMA | RECONCILE_RECEIPT_SCHEMA)
        ) || doc["run_id"] != id
        {
            continue;
        }
        // Never serialize arbitrary nested connector payloads, diagnostic text or paths.
        let mut summary =
            json!({"schema":doc["schema"],"run_id":id,"status":super::status(&doc["status"])});
        if doc["schema"] == SYNC_RECEIPT_SCHEMA {
            summary["publishes"] = json!(auto_publishes(&doc, manifest));
        }
        if let Some(mode) = doc["mode"].as_str() {
            summary["mode"] = super::mode(mode);
        }
        for key in ["started_at_utc", "finished_at_utc"] {
            if let Some(s) = doc[key].as_str() {
                summary[key] = super::timestamp(s);
            }
        }
        for key in [
            "connectors_ok",
            "connectors_failed",
            "connectors_skipped",
            "total_wall_seconds",
        ] {
            if doc[key].is_number() {
                summary[key] = doc[key].clone();
            }
        }
        super::scrub(&mut summary, secrets);
        result.push(summary);
    }
    Ok(result)
}
