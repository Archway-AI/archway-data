use std::{collections::BTreeMap, path::Path};

use archway_data_core::fs_safe::protect_duckdb_files;
use chrono::Utc;
use duckdb::{Config, Connection, OptionalExt, params, types::Value as SqlValue};
use serde_json::Value;
use tokio::sync::mpsc::Receiver;

use crate::{
    RestError, RestStreamSpec, Result, WriteDisposition, private_dir,
    spec::{field, identifier, scalar},
};

pub(crate) enum Batch {
    Page(Vec<Value>),
    Commit(Option<String>),
}

fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn schema(conn: &Connection, dataset: &str) -> Result<String> {
    // A schema and the database file can have the same name.
    let catalog: String = conn.query_row("SELECT current_database()", [], |r| r.get(0))?;
    Ok(format!("{}.{}", quote(&catalog), quote(dataset)))
}

pub(crate) fn open(path: &Path, dataset: &str) -> Result<Connection> {
    let path = std::path::absolute(path)?;
    private_dir(path.parent().ok_or(RestError::Io)?)?;
    protect_duckdb_files(&path).map_err(|_| RestError::Io)?;
    let config = Config::default()
        .threads(1)?
        .enable_external_access(false)?
        .with("allow_persistent_secrets", "false")?
        .with("autoinstall_known_extensions", "false")?
        .with("autoload_known_extensions", "false")?
        .with("storage_compatibility_version", "v1.4.0")?;
    let conn = Connection::open_with_flags(&path, config)?;
    protect_duckdb_files(&path).map_err(|_| RestError::Io)?;
    let schema = schema(&conn, dataset)?;
    conn.execute_batch(&format!(
        "CREATE SCHEMA IF NOT EXISTS {schema};
         CREATE TABLE IF NOT EXISTS {schema}._archway_rest_state (
           stream_name VARCHAR PRIMARY KEY, cursor_value VARCHAR,
           updated_at_utc VARCHAR, rows_total BIGINT
         )"
    ))?;
    protect_duckdb_files(&path).map_err(|_| RestError::Io)?;
    Ok(conn)
}

pub(crate) fn cursor(conn: &Connection, dataset: &str, stream: &str) -> Result<Option<String>> {
    let schema = schema(conn, dataset)?;
    Ok(conn
        .query_row(
            &format!("SELECT cursor_value FROM {schema}._archway_rest_state WHERE stream_name = ?"),
            [stream],
            |row| row.get::<_, Option<String>>(0),
        )
        .optional()?
        .flatten())
}

fn primary_key(record: &Value, stream: &RestStreamSpec) -> Result<Option<String>> {
    if stream.primary_key.is_empty() {
        return Ok(None);
    }
    let mut parts = Vec::new();
    for path in &stream.primary_key {
        let part = field(record, path)
            .filter(|v| v.is_boolean() || v.is_number() || v.is_string())
            .ok_or(RestError::Response("missing or non-scalar primary key"))?;
        parts.push(part);
    }
    Ok(Some(
        serde_json::to_string(&parts).map_err(|_| RestError::Database)?,
    ))
}

struct Column {
    name: String,
    existing_type: Option<String>,
    batch_type: Option<&'static str>,
}

type Columns = BTreeMap<String, Column>;

fn promoted(record: &Value, columns: &mut Columns) -> Result<SqlValue> {
    let mut values = BTreeMap::new();
    for (name, value) in record
        .as_object()
        .ok_or(RestError::Response("record must be an object"))?
    {
        if identifier(name).is_err() {
            continue;
        }
        let sql_type = match value {
            Value::Bool(_) => "BOOLEAN",
            Value::Number(n) if n.is_i64() => "BIGINT",
            Value::Number(n) if n.is_f64() => "DOUBLE",
            Value::Number(_) | Value::String(_) => "VARCHAR",
            _ => continue,
        };
        let key = name.to_ascii_lowercase();
        if columns.len() >= 512 && !columns.contains_key(&key) {
            continue;
        }
        let column = columns.entry(key.clone()).or_insert_with(|| Column {
            name: name.clone(),
            existing_type: None,
            batch_type: None,
        });
        let batch_type = column.batch_type.get_or_insert(sql_type);
        if *batch_type != sql_type {
            *batch_type = "VARCHAR";
        }
        values
            .entry(key)
            .or_insert_with(|| scalar(value).unwrap_or_default());
    }
    if values.is_empty() {
        return Ok(SqlValue::Null);
    }
    let entries = values
        .into_iter()
        .map(|(key, value)| (SqlValue::Text(key), SqlValue::Text(value)))
        .collect::<Vec<_>>();
    Ok(SqlValue::Map(entries.into()))
}

fn stage(
    conn: &Connection,
    stream: &RestStreamSpec,
    mut pages: Receiver<Batch>,
    columns: &mut Columns,
) -> Result<Option<String>> {
    conn.execute_batch(
        "CREATE TEMP TABLE _archway_rest_stage (
           seq BIGINT, _archway_pk VARCHAR, _archway_cursor VARCHAR,
           _archway_extracted_at VARCHAR, _archway_raw_json VARCHAR, fields MAP(VARCHAR, VARCHAR)
         )",
    )?;
    let mut appender = conn.appender_to_catalog_and_db("_archway_rest_stage", "temp", "main")?;
    let mut seq = 0_i64;
    while let Some(batch) = pages.blocking_recv() {
        match batch {
            Batch::Page(records) => {
                let extracted = Utc::now().to_rfc3339();
                for record in records {
                    let pk = primary_key(&record, stream)?;
                    let cursor = stream
                        .incremental
                        .as_ref()
                        .and_then(|inc| field(&record, &inc.cursor_field))
                        .and_then(scalar);
                    let fields = promoted(&record, columns)?;
                    appender.append_row(params![
                        seq,
                        pk,
                        cursor,
                        extracted,
                        record.to_string(),
                        fields
                    ])?;
                    seq += 1;
                }
            }
            Batch::Commit(cursor) => {
                appender.flush()?;
                return Ok(cursor);
            }
        }
    }
    Err(RestError::Response("unfinished stream"))
}

fn table_columns(conn: &Connection, dataset: &str, stream: &str) -> Result<Columns> {
    Ok(conn
        .prepare(
            "SELECT column_name, data_type FROM information_schema.columns
         WHERE table_catalog = current_database() AND lower(table_schema) = lower(?)
           AND lower(table_name) = lower(?) AND NOT starts_with(lower(column_name), '_archway_')",
        )?
        .query_map([dataset, stream], |r| {
            let name: String = r.get(0)?;
            Ok((
                name.to_ascii_lowercase(),
                Column {
                    name,
                    existing_type: Some(r.get(1)?),
                    batch_type: None,
                },
            ))
        })?
        .collect::<duckdb::Result<_>>()?)
}

fn evolve(conn: &Connection, target: &str, columns: Columns) -> Result<String> {
    conn.execute_batch(&format!(
        "CREATE TABLE IF NOT EXISTS {target} (
          _archway_pk VARCHAR, _archway_cursor VARCHAR, _archway_extracted_at VARCHAR,
          _archway_raw_json VARCHAR
         )"
    ))?;
    let mut select =
        String::from("_archway_pk, _archway_cursor, _archway_extracted_at, _archway_raw_json");
    for (key, column) in columns {
        let Some(sql_type) = column.batch_type else {
            continue;
        };
        let name = quote(&column.name);
        match column.existing_type.as_deref() {
            None => conn.execute_batch(&format!(
                "ALTER TABLE {target} ADD COLUMN {name} {sql_type}"
            ))?,
            Some(old) if old != sql_type && old != "VARCHAR" => conn.execute_batch(&format!(
                "ALTER TABLE {target} ALTER COLUMN {name} TYPE VARCHAR"
            ))?,
            _ => {}
        }
        select.push_str(&format!(", fields['{key}'] AS {name}"));
    }
    Ok(select)
}

pub(crate) fn load(
    conn: &mut Connection,
    dataset: &str,
    stream: &RestStreamSpec,
    pages: Receiver<Batch>,
) -> Result<(u64, u64)> {
    let tx = conn.transaction()?;
    let schema = schema(&tx, dataset)?;
    let target = format!("{schema}.{}", quote(&stream.name));
    let mut columns = table_columns(&tx, dataset, &stream.name)?;
    let cursor = stage(&tx, stream, pages, &mut columns)?;
    let select = evolve(&tx, &target, columns)?;
    match stream.write_disposition {
        WriteDisposition::Merge => tx.execute_batch(&format!(
            "DELETE FROM _archway_rest_stage WHERE seq NOT IN
               (SELECT max(seq) FROM _archway_rest_stage GROUP BY _archway_pk);
             DELETE FROM {target} WHERE _archway_pk IN
               (SELECT _archway_pk FROM _archway_rest_stage)"
        ))?,
        WriteDisposition::Replace => tx.execute_batch(&format!("DELETE FROM {target}"))?,
        WriteDisposition::Append => {}
    }
    let counts = tx.query_row(
        "SELECT count(*),coalesce(sum(strlen(_archway_raw_json)),0)::BIGINT FROM _archway_rest_stage",
        [], |r| Ok((r.get(0)?,r.get(1)?))
    )?;
    tx.execute_batch(&format!(
        "INSERT INTO {target} BY NAME SELECT {select} FROM _archway_rest_stage;
         DROP TABLE _archway_rest_stage"
    ))?;
    tx.execute(
        &format!(
            "INSERT INTO {schema}._archway_rest_state
         VALUES (?, ?, ?, (SELECT count(*) FROM {target}))
         ON CONFLICT (stream_name) DO UPDATE SET
           cursor_value=excluded.cursor_value,
           updated_at_utc=excluded.updated_at_utc,
           rows_total=excluded.rows_total"
        ),
        params![stream.name, cursor, Utc::now().to_rfc3339()],
    )?;
    tx.commit()?;
    Ok(counts)
}
