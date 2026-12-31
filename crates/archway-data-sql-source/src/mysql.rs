//! MySQL protocol v10 extraction. All server errors stay at the protocol boundary.
mod auth;
mod wire;

use std::{
    fmt::Write as _,
    time::{Duration, Instant},
};

use duckdb::{Connection, appender_params_from_iter, types::Value};
use tokio::time::timeout;

use crate::{
    Column, SqlSourceError as Error, SqlSourceSpec, SqlTableSpec, SqlWriteDisposition, TableLoad,
    TableReceipt, select_columns,
};
use wire::Wire;
type Result<T> = std::result::Result<T, Error>;

fn read_grant(line: &str) -> bool {
    let upper = line.to_ascii_uppercase();
    let Some((privileges, object)) = upper
        .strip_prefix("GRANT ")
        .and_then(|g| g.split_once(" ON "))
    else {
        return false;
    };
    object.contains(" TO ")
        && !object.contains(" WITH GRANT OPTION")
        && privileges
            .split(',')
            .all(|p| matches!(p.trim(), "SELECT" | "SHOW VIEW" | "USAGE"))
}
async fn audit(wire: &mut Wire) -> Result<()> {
    wire.command("SET SESSION TRANSACTION READ ONLY").await?;
    // SHOW VARIABLES handles MariaDB's tx_read_only alias and versions without super_read_only.
    let settings = wire
        .metadata(
            "SHOW SESSION VARIABLES WHERE Variable_name IN \
        ('read_only','super_read_only','transaction_read_only','tx_read_only')",
            2,
        )
        .await?;
    let mut session = false;
    let mut server = false;
    for pair in settings {
        match (pair[0].as_str(), pair[1].as_str()) {
            ("read_only", "ON" | "OFF" | "1" | "0" | "NO_LOCK" | "NO_LOCK_NO_ADMIN") => {
                server = true
            }
            ("super_read_only", "ON" | "OFF" | "1" | "0") => (),
            ("tx_read_only" | "transaction_read_only", "ON" | "1") => session = true,
            _ => return Err(Error::NotReadOnly),
        }
    }
    if !server || !session {
        return Err(Error::NotReadOnly);
    }
    // MySQL omits mandatory roles from the explicit FOR form. MariaDB also
    // exposes privileges inherited from PUBLIC in SHOW GRANTS.
    for query in ["SHOW GRANTS FOR CURRENT_USER()", "SHOW GRANTS"] {
        let grants = wire.metadata(query, 1).await?;
        if grants.is_empty() || !grants.iter().all(|g| read_grant(&g[0])) {
            return Err(Error::NotReadOnly);
        }
    }
    Ok(())
}

fn duck_type(data_type: &str, column_type: &str) -> Result<String> {
    let unsigned = column_type
        .to_ascii_lowercase()
        .split_whitespace()
        .any(|word| word == "unsigned");
    let ty = match (data_type, unsigned) {
        ("tinyint", true) => "UTINYINT",
        ("tinyint", false) => "TINYINT",
        ("smallint", true) => "USMALLINT",
        ("smallint", false) => "SMALLINT",
        ("int" | "mediumint", false) => "INTEGER",
        ("int" | "mediumint", true) => "UINTEGER",
        ("bigint", false) => "BIGINT",
        ("bigint", true) => "UBIGINT",
        ("year", _) => "SMALLINT",
        ("decimal" | "numeric", _) => {
            let params = column_type
                .split_once('(')
                .and_then(|(_, p)| p.split_once(')'))
                .and_then(|(p, _)| p.split_once(','));
            if let Some((p, s)) =
                params.and_then(|(p, s)| Some((p.parse::<u8>().ok()?, s.parse::<u8>().ok()?)))
                && (1..=38).contains(&p)
                && s <= p
            {
                return Ok(format!("DECIMAL({p},{s})"));
            }
            // DuckDB cannot represent MySQL's 65-digit decimals. Keep their exact text.
            "VARCHAR"
        }
        ("float", _) => "FLOAT",
        ("double", _) => "DOUBLE",
        ("date", _) => "DATE",
        ("timestamp" | "datetime", _) => "TIMESTAMP",
        ("json", _) => "JSON",
        (
            "bit" | "tinyblob" | "blob" | "mediumblob" | "longblob" | "binary" | "varbinary"
            | "geometry" | "point" | "polygon" | "linestring" | "multipoint" | "multilinestring"
            | "multipolygon" | "geometrycollection",
            _,
        ) => "BLOB",
        (
            "char" | "varchar" | "tinytext" | "text" | "mediumtext" | "longtext" | "enum" | "set"
            | "time" | "uuid" | "inet4" | "inet6",
            _,
        ) => "VARCHAR",
        _ => return Err(Error::InvalidSpec),
    };
    Ok(ty.into())
}

async fn discover(wire: &mut Wire, table: &SqlTableSpec) -> Result<Vec<Column>> {
    let sql = format!(
        "SELECT COLUMN_NAME, DATA_TYPE, \
        CASE WHEN DATA_TYPE IN ('enum','set') THEN DATA_TYPE ELSE COLUMN_TYPE END AS COLUMN_TYPE \
        FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = '{}' AND TABLE_NAME = '{}' ORDER BY ORDINAL_POSITION",
        table.schema, table.table
    );
    let rows = wire.metadata(&sql, 3).await?;
    let mut columns = Vec::with_capacity(rows.len());
    for row in rows {
        let ty = if table.exclude_columns.contains(&row[0]) {
            // Keep the name for select_columns to validate the exclusion.
            String::new()
        } else {
            duck_type(&row[1], &row[2])?
        };
        if table.cursor_column.as_ref() == Some(&row[0])
            && (matches!(ty.as_str(), "BLOB" | "JSON" | "FLOAT" | "DOUBLE")
                || (ty == "VARCHAR"
                    && !matches!(
                        row[1].as_str(),
                        "char" | "varchar" | "tinytext" | "text" | "mediumtext" | "longtext"
                    )))
        {
            return Err(Error::InvalidSpec);
        }
        columns.push(Column {
            name: row[0].clone(),
            ty,
        });
    }
    select_columns(table, columns)
}

fn quoted(name: &str) -> String {
    format!("`{name}`")
}
fn select_sql(table: &SqlTableSpec, cols: &[Column], cursor: Option<&str>) -> Result<String> {
    let names = cols
        .iter()
        .map(|c| quoted(&c.name))
        .collect::<Vec<_>>()
        .join(", ");
    let mut sql = format!(
        "SELECT {names} FROM {}.{}",
        quoted(&table.schema),
        quoted(&table.table)
    );
    let mut order = Vec::new();
    if let Some(name) = &table.cursor_column {
        let col = cols
            .iter()
            .find(|c| &c.name == name)
            .ok_or(Error::InvalidSpec)?;
        let expr = if col.ty == "VARCHAR" {
            format!("BINARY CONVERT({} USING utf8mb4)", quoted(name))
        } else {
            quoted(name)
        };
        if let Some(before) = cursor
            && !matches!(table.write_disposition, SqlWriteDisposition::Replace)
        {
            if before.contains('\0') {
                return Err(Error::InvalidSpec);
            }
            // Hex literals are independent of SQL mode. Cast integers explicitly to avoid MySQL's lossy double comparison with text.
            let mut encoded = String::with_capacity(before.len() * 2);
            for b in before.bytes() {
                write!(encoded, "{b:02X}").expect("writing to String");
            }
            let literal = match col.ty.as_str() {
                "VARCHAR" => format!("X'{encoded}'"),
                "DATE" => format!("CAST(CONVERT(X'{encoded}' USING utf8mb4) AS DATE)"),
                "TIMESTAMP" => format!("CAST(CONVERT(X'{encoded}' USING utf8mb4) AS DATETIME(6))"),
                ty => {
                    let cast = if ty.starts_with("DECIMAL(") {
                        ty
                    } else {
                        "DECIMAL(65,0)"
                    };
                    format!("CAST(CONVERT(X'{encoded}' USING utf8mb4) AS {cast})")
                }
            };
            sql.push_str(&format!(" WHERE {expr} >= {literal}"));
        }
        order.push(expr);
    }
    order.extend(
        table
            .primary_key
            .iter()
            .filter(|key| Some(*key) != table.cursor_column.as_ref())
            .map(|key| quoted(key)),
    );
    if !order.is_empty() {
        sql.push_str(&format!(" ORDER BY {}", order.join(", ")))
    }
    if let Some(limit) = table.max_rows {
        sql.push_str(&format!(" LIMIT {limit}"))
    }
    Ok(sql)
}
async fn extract(
    wire: &mut Wire,
    db: &mut Connection,
    dataset: &str,
    source: &str,
    table: &SqlTableSpec,
) -> Result<TableReceipt> {
    let start = Instant::now();
    let cols = discover(wire, table).await?;
    let load = TableLoad::begin(db, dataset, source, table, &cols)?;
    let query = select_sql(table, &cols, load.cursor_before.as_deref())?;
    let names = wire.query(&query).await?.ok_or(Error::Protocol)?;
    if !names.iter().eq(cols.iter().map(|c| &c.name)) {
        return Err(Error::Protocol);
    }
    let mut bytes = 0;
    let mut batch = 0;
    {
        let mut app = load
            .tx()
            .appender_to_catalog_and_db("stage_sql_rows", "temp", "main")
            .map_err(|_| Error::Destination)?;
        while let Some(packet) = wire.row().await? {
            let fields = wire::fields(&packet, cols.len())?;
            let values = fields
                .into_iter()
                .zip(&cols)
                .map(|(field, col)| {
                    Ok(match field {
                        None => Value::Null,
                        Some(raw) if col.ty == "BLOB" => Value::Blob(raw.to_vec()),
                        Some(raw) => Value::Text(
                            std::str::from_utf8(raw)
                                .map_err(|_| Error::Protocol)?
                                .to_owned(),
                        ),
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            app.append_row(appender_params_from_iter(values))
                .map_err(|_| Error::Destination)?;
            bytes += packet.len() as u64;
            batch += 1;
            if batch == table.batch_rows {
                app.flush().map_err(|_| Error::Destination)?;
                batch = 0;
            }
        }
        app.flush().map_err(|_| Error::Destination)?;
    }
    load.finish(bytes, start)
}

async fn open(spec: &SqlSourceSpec, dsn: &str) -> Result<Wire> {
    let mut wire = timeout(
        Duration::from_secs(spec.connect_timeout_secs),
        Wire::connect(dsn),
    )
    .await
    .map_err(|_| Error::Timeout)??;
    let deadline = Duration::from_secs(spec.query_timeout_secs);
    if spec.require_readonly {
        timeout(deadline, audit(&mut wire))
            .await
            .map_err(|_| Error::Timeout)??;
    }
    Ok(wire)
}

pub(crate) async fn probe(spec: &SqlSourceSpec, dsn: &str) -> Result<()> {
    open(spec, dsn).await.map(drop)
}

pub(crate) async fn run(
    spec: &SqlSourceSpec,
    dsn: &str,
    db: &mut Connection,
    dataset: &str,
) -> Result<Vec<TableReceipt>> {
    let mut wire = open(spec, dsn).await?;
    let deadline = Duration::from_secs(spec.query_timeout_secs);
    timeout(deadline, wire.command("SET SESSION time_zone = '+00:00'"))
        .await
        .map_err(|_| Error::Timeout)??;
    let mut receipts = Vec::new();
    for table in &spec.tables {
        receipts.push(
            timeout(deadline, extract(&mut wire, db, dataset, &spec.name, table))
                .await
                .map_err(|_| Error::Timeout)??,
        );
    }
    Ok(receipts)
}
