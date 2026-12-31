use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};

use archway_data_core::fs_safe::protect_duckdb_files;
use chrono::Utc;
use duckdb::{Config, Connection, OptionalExt, params, types::Value as SqlValue};
use serde_json::Value;
use tokio::sync::mpsc::Receiver;

use crate::{
    RestError, RestStreamSpec, Result, WriteDisposition, private_dir,
    spec::{MAX_PROMOTED_COLUMNS, field, identifier, scalar},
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

struct Column {
    name: String,
    existing_type: Option<String>,
    batch_type: Option<&'static str>,
}

type Columns = BTreeMap<String, Column>;

struct Table<'a> {
    name: &'a str,
    keys: &'a [String],
    aliases: &'a BTreeMap<String, String>,
    targets: BTreeSet<String>,
    projected: bool,
    injected: Option<&'a str>,
    columns: Columns,
}

impl<'a> Table<'a> {
    fn new(
        conn: &Connection,
        dataset: &str,
        name: &'a str,
        keys: &'a [String],
        aliases: &'a BTreeMap<String, String>,
        injected: Option<&'a str>,
        projected: bool,
    ) -> Result<Self> {
        let mut columns = table_columns(conn, dataset, name)?;
        for name in aliases.values().map(String::as_str).chain(injected) {
            columns
                .entry(name.to_ascii_lowercase())
                .or_insert_with(|| Column::new(name));
        }
        if columns.len() > MAX_PROMOTED_COLUMNS && (!aliases.is_empty() || injected.is_some()) {
            return Err(RestError::Invalid("promoted column limit"));
        }
        Ok(Self {
            name,
            keys,
            aliases,
            projected,
            injected,
            targets: aliases
                .values()
                .map(|target| target.to_ascii_lowercase())
                .collect(),
            columns,
        })
    }

    fn key_parts<'r>(&self, record: &'r Value, v2: bool) -> Result<Vec<&'r Value>> {
        self.keys
            .iter()
            .map(|path| {
                if self.projected {
                    let source = self
                        .aliases
                        .iter()
                        .find(|(_, target)| *target == path)
                        .map_or(path.as_str(), |(key, _)| key.as_str());
                    return field(record, source, v2)
                        .filter(|v| scalar(v).is_some())
                        .ok_or(RestError::Response("missing projected primary key"));
                }
                field(record, path, v2)
                    .filter(|v| !v.is_object() && !v.is_array())
                    .or_else(|| {
                        let (source, _) =
                            self.aliases.iter().find(|(_, target)| *target == path)?;
                        field(record, source, v2)
                    })
                    .filter(|v| v.is_boolean() || v.is_number() || v.is_string())
                    .ok_or(RestError::Response("missing or non-scalar primary key"))
            })
            .collect()
    }

    fn promoted(&mut self, record: &Value, v2: bool) -> Result<SqlValue> {
        let fields = record
            .as_object()
            .ok_or(RestError::Response("record must be an object"))?;
        let mut values = BTreeMap::new();
        for (source, target) in self.aliases {
            if let Some(value) = field(record, source, v2).filter(|v| !v.is_null()) {
                if value.is_array() || value.is_object() {
                    return Err(RestError::Response("non-scalar mapped field"));
                }
                if self.projected && target.ends_with("_at") {
                    let Some(timestamp) = utc_timestamp(value)? else {
                        continue;
                    };
                    promote(
                        target,
                        &Value::String(timestamp),
                        &mut self.columns,
                        &mut values,
                    );
                } else {
                    promote(target, value, &mut self.columns, &mut values);
                }
            }
        }
        for (name, value) in fields {
            if self.projected && self.injected != Some(name.as_str()) {
                continue;
            }
            if identifier(name).is_err() || self.aliases.contains_key(name) {
                continue;
            }
            if !self.targets.is_empty()
                && !value.is_object()
                && !value.is_array()
                && self.targets.contains(&name.to_ascii_lowercase())
            {
                return Err(RestError::Response("mapped column collision"));
            }
            promote(name, value, &mut self.columns, &mut values);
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
}

impl Column {
    fn new(name: &str) -> Self {
        Self {
            name: name.to_owned(),
            existing_type: None,
            batch_type: None,
        }
    }
}

fn promote(
    name: &str,
    value: &Value,
    columns: &mut Columns,
    values: &mut BTreeMap<String, String>,
) {
    let sql_type = match value {
        Value::Bool(_) => "BOOLEAN",
        Value::Number(n) if n.is_i64() => "BIGINT",
        Value::Number(n) if n.is_f64() => "DOUBLE",
        Value::Number(_) | Value::String(_) => "VARCHAR",
        _ => return,
    };
    let key = name.to_ascii_lowercase();
    if columns.len() >= MAX_PROMOTED_COLUMNS && !columns.contains_key(&key) {
        return;
    }
    let column = columns
        .entry(key.clone())
        .or_insert_with(|| Column::new(name));
    let batch_type = column.batch_type.get_or_insert(sql_type);
    if *batch_type != sql_type {
        *batch_type = "VARCHAR";
    }
    values
        .entry(key)
        .or_insert_with(|| scalar(value).unwrap_or_default());
}

fn utc_timestamp(value: &Value) -> Result<Option<String>> {
    use chrono::{DateTime, SecondsFormat};
    let invalid = || RestError::Response("invalid projected timestamp");
    let text = scalar(value).ok_or_else(invalid)?;
    if text.trim().is_empty() {
        return Ok(None);
    }
    let time = if let Ok(n) = text.parse::<i64>() {
        if text.trim_start_matches('-').len() > 10 {
            DateTime::from_timestamp_millis(n)
        } else {
            DateTime::from_timestamp(n, 0)
        }
        .ok_or_else(invalid)?
    } else {
        DateTime::parse_from_rfc3339(&text)
            .or_else(|_| DateTime::parse_from_str(&text, "%Y-%m-%dT%H:%M:%S%.f%z"))
            .map_err(|_| invalid())?
            .to_utc()
    };
    Ok(Some(time.to_rfc3339_opts(SecondsFormat::AutoSi, true)))
}

fn encode_key(parts: &[&Value]) -> Result<Option<String>> {
    if parts.is_empty() {
        return Ok(None);
    }
    serde_json::to_string(parts)
        .map(Some)
        .map_err(|_| RestError::Database)
}

fn stage(
    conn: &Connection,
    stream: &RestStreamSpec,
    mut pages: Receiver<Batch>,
    tables: &mut [Table<'_>],
    v2: bool,
) -> Result<Option<String>> {
    conn.execute_batch(
        "CREATE TEMP TABLE _archway_rest_stage (
           table_id BIGINT, seq BIGINT, parent_seq BIGINT, _archway_parent_pk VARCHAR,
           _archway_array_index BIGINT, _archway_pk VARCHAR, _archway_cursor VARCHAR,
           _archway_extracted_at VARCHAR, _archway_raw_json VARCHAR, fields MAP(VARCHAR, VARCHAR)
         )",
    )?;
    let mut appender = conn.appender_to_catalog_and_db("_archway_rest_stage", "temp", "main")?;
    let mut seq = 0_i64;
    while let Some(batch) = pages.blocking_recv() {
        let records = match batch {
            Batch::Page(records) => records,
            Batch::Commit(cursor) => {
                appender.flush()?;
                return Ok(cursor);
            }
        };
        let extracted = Utc::now().to_rfc3339();
        for record in records {
            let parts = tables[0].key_parts(&record, v2)?;
            let parent_pk = encode_key(&parts)?;
            let parent_seq = seq;
            let cursor = if let Some(projection) = &stream.projection {
                let mapped = stream
                    .column_map
                    .iter()
                    .find(|(_, target)| Some(*target) == projection.cursor_field.as_ref());
                match mapped
                    .and_then(|(source, target)| Some((field(&record, source, v2)?, target)))
                {
                    Some((value, target)) if target.ends_with("_at") && !value.is_null() => {
                        utc_timestamp(value)?
                    }
                    Some((value, _)) => scalar(value),
                    None => None,
                }
            } else {
                stream
                    .incremental
                    .as_ref()
                    .and_then(|inc| field(&record, &inc.cursor_field, v2))
                    .and_then(scalar)
            };
            let mut append = |table_id: usize,
                              row: &Value,
                              pk: &Option<String>,
                              index: Option<i64>,
                              fields: SqlValue|
             -> Result<()> {
                appender.append_row(params![
                    table_id as i64,
                    seq,
                    parent_seq,
                    parent_pk,
                    index,
                    pk,
                    cursor,
                    extracted,
                    row.to_string(),
                    fields
                ])?;
                seq += 1;
                Ok(())
            };
            append(
                0,
                &record,
                &parent_pk,
                None,
                tables[0].promoted(&record, v2)?,
            )?;
            for (i, child) in stream.child_tables.iter().enumerate() {
                let items = match field(&record, &child.array_path, v2) {
                    None | Some(Value::Null) if stream.projection.is_none() => continue,
                    Some(Value::Array(items)) => items,
                    _ => return Err(RestError::Response("expected child array")),
                };
                if stream.projection.is_some()
                    && let Some((path, _)) = child.array_path.rsplit_once('.')
                    && let Some(envelope) = field(&record, path, v2)
                    && (envelope.get("has_more") == Some(&Value::Bool(true))
                        || envelope.pointer("/pageInfo/hasNextPage") == Some(&Value::Bool(true))
                        || ["total", "total_count"].iter().any(|key| {
                            envelope
                                .get(key)
                                .and_then(Value::as_u64)
                                .is_some_and(|n| n > items.len() as u64)
                        }))
                {
                    return Err(RestError::Response("partial child collection"));
                }
                let fk = match parts.as_slice() {
                    [part] => (*part).clone(),
                    _ => Value::String(
                        parent_pk
                            .clone()
                            .ok_or(RestError::Invalid("missing parent key"))?,
                    ),
                };
                let table = &mut tables[i + 1];
                for (index, item) in items.iter().enumerate() {
                    let mut row = if stream.projection.is_some() && scalar(item).is_some() {
                        serde_json::json!({"value": item})
                    } else {
                        item.clone()
                    };
                    let obj = row
                        .as_object_mut()
                        .ok_or(RestError::Response("expected child object"))?;
                    if obj.keys().any(|key| {
                        key.eq_ignore_ascii_case(&child.parent_fk_column)
                            || key.eq_ignore_ascii_case("_archway_array_index")
                    }) {
                        return Err(RestError::Response("child column collision"));
                    }
                    obj.insert(child.parent_fk_column.clone(), fk.clone());
                    obj.insert("_archway_array_index".to_owned(), Value::from(index));
                    let pk = encode_key(&table.key_parts(&row, v2)?)?;
                    append(
                        i + 1,
                        &row,
                        &pk,
                        Some(index as i64),
                        table.promoted(&row, v2)?,
                    )?;
                }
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

fn evolve(conn: &Connection, target: &str, columns: Columns, child: bool) -> Result<String> {
    let metadata = if child {
        ", _archway_parent_pk VARCHAR, _archway_array_index BIGINT"
    } else {
        ""
    };
    conn.execute_batch(&format!(
        "CREATE TABLE IF NOT EXISTS {target} (
          _archway_pk VARCHAR, _archway_cursor VARCHAR, _archway_extracted_at VARCHAR,
          _archway_raw_json VARCHAR{metadata}
         )"
    ))?;
    let mut select =
        String::from("_archway_pk, _archway_cursor, _archway_extracted_at, _archway_raw_json");
    if child {
        select.push_str(", _archway_parent_pk, _archway_array_index");
    }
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

fn write_table(
    tx: &Connection,
    target: &str,
    table_id: usize,
    columns: Columns,
    disposition: WriteDisposition,
) -> Result<()> {
    let child = table_id != 0;
    let select = evolve(tx, target, columns, child)?;
    let rows = format!("FROM _archway_rest_stage WHERE table_id = {table_id}");
    if child {
        // A discarded parent version must never contribute children.
        tx.execute_batch(&format!(
            "DELETE {rows} AND parent_seq NOT IN
             (SELECT seq FROM _archway_rest_stage WHERE table_id = 0)"
        ))?;
    }
    match disposition {
        WriteDisposition::Merge => {
            if child {
                tx.execute_batch(&format!(
                    "DELETE FROM {target} WHERE _archway_parent_pk IN
                     (SELECT _archway_pk FROM _archway_rest_stage WHERE table_id = 0)"
                ))?;
            }
            tx.execute_batch(&format!(
                "DELETE {rows} AND seq NOT IN (SELECT max(seq) {rows} GROUP BY _archway_pk);
                 DELETE FROM {target} WHERE _archway_pk IN (SELECT _archway_pk {rows})"
            ))?;
        }
        WriteDisposition::Replace => tx.execute_batch(&format!("DELETE FROM {target}"))?,
        WriteDisposition::InsertOnly => {
            let key = "coalesce(_archway_pk, _archway_raw_json)";
            tx.execute_batch(&format!(
                "DELETE {rows} AND seq NOT IN (SELECT min(seq) {rows} GROUP BY {key});
                 DELETE {rows} AND {key} IN (SELECT {key} FROM {target})"
            ))?;
        }
        WriteDisposition::Append => {}
    }
    tx.execute_batch(&format!(
        "INSERT INTO {target} BY NAME SELECT {select} {rows}"
    ))?;
    Ok(())
}

pub(crate) fn load(
    conn: &mut Connection,
    dataset: &str,
    stream: &RestStreamSpec,
    pages: Receiver<Batch>,
    v2: bool,
) -> Result<(u64, u64)> {
    let tx = conn.transaction()?;
    let schema = schema(&tx, dataset)?;
    let target = format!("{schema}.{}", quote(&stream.name));
    let mut tables = vec![Table::new(
        &tx,
        dataset,
        &stream.name,
        &stream.primary_key,
        &stream.column_map,
        stream
            .parent_stream
            .as_ref()
            .and_then(|p| p.inject_field.as_deref()),
        stream.projection.is_some(),
    )?];
    for child in &stream.child_tables {
        tables.push(Table::new(
            &tx,
            dataset,
            &child.name,
            &child.primary_key,
            &child.column_map,
            Some(&child.parent_fk_column),
            stream.projection.is_some(),
        )?);
    }
    let cursor = stage(&tx, stream, pages, &mut tables, v2)?;
    // A first page with all-null values must still expose the declared columns.
    for table in &mut tables {
        if table.projected {
            for column in table
                .columns
                .values_mut()
                .filter(|c| c.existing_type.is_none())
            {
                column.batch_type.get_or_insert("VARCHAR");
            }
        }
    }
    for (id, table) in tables.into_iter().enumerate() {
        write_table(
            &tx,
            &format!("{schema}.{}", quote(table.name)),
            id,
            table.columns,
            stream.write_disposition,
        )?;
    }
    let counts = tx.query_row(
        "SELECT count(*),coalesce(sum(strlen(_archway_raw_json)),0)::BIGINT
         FROM _archway_rest_stage WHERE table_id = 0",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    tx.execute_batch("DROP TABLE _archway_rest_stage")?;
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
