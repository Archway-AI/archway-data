//! Both wire protocols stage typed rows. A table and its watermark share one transaction.
use std::collections::HashSet;
use std::time::Instant;

use duckdb::{Connection, OptionalExt, Transaction, params};

use crate::{SqlSourceError, SqlTableSpec, SqlWriteDisposition, TableReceipt, ident, quote};

#[derive(Debug, Clone)]
pub(crate) struct Column {
    pub name: String,
    pub ty: String,
}

pub(crate) fn select_columns(
    table: &SqlTableSpec,
    discovered: Vec<Column>,
) -> Result<Vec<Column>, SqlSourceError> {
    let mut seen = HashSet::new();
    let mut names = HashSet::new();
    for col in &discovered {
        ident(&col.name)?;
        if !seen.insert(col.name.to_ascii_lowercase()) {
            return Err(SqlSourceError::InvalidSpec);
        }
        names.insert(col.name.as_str());
    }
    // Refuse a misspelled exclusion before issuing any data query.
    if table
        .exclude_columns
        .iter()
        .chain(&table.primary_key)
        .chain(&table.cursor_column)
        .any(|name| !names.contains(name.as_str()))
    {
        return Err(SqlSourceError::InvalidSpec);
    }
    let columns: Vec<_> = discovered
        .into_iter()
        .filter(|col| !table.exclude_columns.contains(&col.name))
        .collect();
    if columns.is_empty() {
        return Err(SqlSourceError::InvalidSpec);
    }
    Ok(columns)
}

pub(crate) struct TableLoad<'a> {
    tx: Transaction<'a>,
    table: &'a SqlTableSpec,
    connector: &'a str,
    target: String,
    state: String,
    columns: &'a [Column],
    pub cursor_before: Option<String>,
}

impl<'a> TableLoad<'a> {
    pub fn begin(
        db: &'a mut Connection,
        dataset: &str,
        connector: &'a str,
        table: &'a SqlTableSpec,
        columns: &'a [Column],
    ) -> Result<Self, SqlSourceError> {
        let tx = db.transaction()?;
        let dataset = format!("{}.{}", crate::current_catalog(&tx)?, quote(dataset));
        let target = format!("{dataset}.{}", quote(table.target()));
        let state = format!("{dataset}.\"_archway_sql_state\"");
        let defs = columns
            .iter()
            .map(|col| format!("{} {}", quote(&col.name), col.ty))
            .collect::<Vec<_>>()
            .join(", ");
        tx.execute_batch(&format!(
            "CREATE SCHEMA IF NOT EXISTS {dataset};
             CREATE TABLE IF NOT EXISTS {state} (
                 connector VARCHAR, target_table VARCHAR, source_schema VARCHAR,
                 source_table VARCHAR, cursor_column VARCHAR, watermark VARCHAR,
                 PRIMARY KEY (connector, target_table)
             );
             CREATE TEMP TABLE stage_sql_rows ({defs})"
        ))?;
        let cursor_before = tx
            .query_row(
                &format!(
                    "SELECT watermark FROM {state}
                      WHERE connector=? AND target_table=?
                        AND source_schema=? AND source_table=? AND cursor_column=?"
                ),
                params![
                    connector,
                    table.target(),
                    table.schema,
                    table.table,
                    table.cursor_column
                ],
                |row| row.get::<_, Option<String>>(0),
            )
            .optional()?
            .flatten();
        let key = if table.write_disposition == SqlWriteDisposition::Merge {
            format!(", PRIMARY KEY ({})", keys(table))
        } else {
            String::new()
        };
        tx.execute_batch(&format!(
            "CREATE TABLE IF NOT EXISTS {target} ({defs}{key})"
        ))?;
        // Detect source schema drift and pre-existing excluded columns before writing rows.
        let describe = |relation: &str| -> duckdb::Result<Vec<(String, String)>> {
            tx.prepare(&format!("DESCRIBE {relation}"))?
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
                .collect()
        };
        if describe(&target)? != describe("temp.main.stage_sql_rows")? {
            return Err(SqlSourceError::Destination);
        }
        Ok(Self {
            tx,
            table,
            connector,
            target,
            state,
            columns,
            cursor_before,
        })
    }

    pub fn tx(&self) -> &Transaction<'a> {
        &self.tx
    }

    pub fn finish(self, bytes_read: u64, started: Instant) -> Result<TableReceipt, SqlSourceError> {
        let stage = "temp.main.stage_sql_rows";
        let mut cursor_after = self.cursor_before.clone();
        let rows_extracted: u64 = if let Some(cursor) = &self.table.cursor_column {
            let name = quote(cursor);
            // Match the source's bytewise text cursor even if the caller changed
            // DuckDB's default collation on this connection.
            let ordered = if self
                .columns
                .iter()
                .any(|c| c.name == *cursor && c.ty == "VARCHAR")
            {
                format!("{name} COLLATE \"C\"")
            } else {
                name.clone()
            };
            let (count, nonnull, maximum): (u64, u64, Option<String>) = self.tx.query_row(
                &format!(
                    "SELECT count(*), count({name}), CAST(max({ordered}) AS VARCHAR) FROM {stage}"
                ),
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )?;
            if count != nonnull || maximum.as_deref().is_some_and(|value| value.contains('\0')) {
                return Err(SqlSourceError::InvalidSpec);
            }
            if self.table.write_disposition != SqlWriteDisposition::Replace
                && count > 0
                && self.table.max_rows == Some(count)
                && maximum == self.cursor_before
            {
                return Err(SqlSourceError::CursorStalled);
            }
            if maximum.is_some() || self.table.write_disposition == SqlWriteDisposition::Replace {
                cursor_after = maximum;
            }
            count
        } else {
            self.tx
                .query_row(&format!("SELECT count(*) FROM {stage}"), [], |row| {
                    row.get(0)
                })?
        };

        let projection = self
            .columns
            .iter()
            .map(|c| quote(&c.name))
            .collect::<Vec<_>>()
            .join(", ");
        let mut insert = format!(
            "INSERT INTO {} ({projection}) SELECT {projection} FROM {stage}",
            self.target
        );
        match self.table.write_disposition {
            SqlWriteDisposition::Merge => {
                let key = keys(self.table);
                let duplicate: bool = self.tx.query_row(
                    &format!(
                        "SELECT EXISTS (SELECT 1 FROM {stage} GROUP BY {key} HAVING count(*) > 1)"
                    ),
                    [],
                    |r| r.get(0),
                )?;
                if duplicate {
                    return Err(SqlSourceError::Source);
                }
                // A key-only table has no mutable payload.
                let updates = self
                    .columns
                    .iter()
                    .map(|c| &c.name)
                    .filter(|name| !self.table.primary_key.contains(name))
                    .map(|name| {
                        let q = quote(name);
                        format!("{q}=excluded.{q}")
                    })
                    .collect::<Vec<_>>();
                let action = if updates.is_empty() {
                    "NOTHING".to_owned()
                } else {
                    format!("UPDATE SET {}", updates.join(", "))
                };
                insert.push_str(&format!(" ON CONFLICT ({key}) DO {action}"));
            }
            SqlWriteDisposition::Replace => {
                self.tx
                    .execute_batch(&format!("DELETE FROM {}", self.target))?;
            }
            SqlWriteDisposition::Append => {}
        }
        self.tx.execute_batch(&insert)?;
        self.tx.execute(
            &format!(
                "INSERT INTO {} VALUES (?, ?, ?, ?, ?, ?)
                      ON CONFLICT (connector, target_table) DO UPDATE SET
                        source_schema=excluded.source_schema, source_table=excluded.source_table,
                        cursor_column=excluded.cursor_column, watermark=excluded.watermark",
                self.state
            ),
            params![
                self.connector,
                self.table.target(),
                self.table.schema,
                self.table.table,
                self.table.cursor_column,
                cursor_after
            ],
        )?;
        self.tx
            .execute_batch("DROP TABLE temp.main.stage_sql_rows")?;
        self.tx.commit()?;
        let elapsed = started.elapsed();
        Ok(TableReceipt {
            table: self.table.table.clone(),
            target_table: self.table.target().to_owned(),
            bytes_read,
            rows_extracted,
            wall_ms: elapsed.as_millis() as u64,
            rows_per_second: rows_extracted as f64 / elapsed.as_secs_f64().max(f64::EPSILON),
            cursor_before: self.cursor_before,
            cursor_after,
        })
    }
}

pub(crate) fn keys(table: &SqlTableSpec) -> String {
    table
        .primary_key
        .iter()
        .map(|k| quote(k))
        .collect::<Vec<_>>()
        .join(", ")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(mode: SqlWriteDisposition) -> SqlTableSpec {
        SqlTableSpec {
            schema: "public".into(),
            table: "items".into(),
            target_table: None,
            primary_key: vec!["id".into()],
            cursor_column: Some("id".into()),
            write_disposition: mode,
            batch_rows: 10,
            max_rows: None,
            exclude_columns: vec![],
        }
    }

    fn write(
        db: &mut Connection,
        table: &SqlTableSpec,
        values: &[i32],
    ) -> Result<TableReceipt, SqlSourceError> {
        let columns = [Column {
            name: "id".into(),
            ty: "INTEGER".into(),
        }];
        let started = Instant::now();
        let load = TableLoad::begin(db, "dst", "source", table, &columns)?;
        for value in values {
            load.tx()
                .execute("INSERT INTO temp.main.stage_sql_rows VALUES (?)", [value])?;
        }
        load.finish(0, started)
    }

    fn state(db: &Connection) -> (i32, Option<String>) {
        db.query_row(
            "SELECT (SELECT count(*) FROM dst.items), watermark FROM dst._archway_sql_state",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap()
    }

    #[test]
    fn discovery_refuses_missing_columns_and_ambiguous_case() {
        let mut table = spec(SqlWriteDisposition::Merge);
        let columns = || {
            vec![Column {
                name: "id".into(),
                ty: "INTEGER".into(),
            }]
        };
        table.exclude_columns = vec!["missing".into()];
        assert!(select_columns(&table, columns()).is_err());
        table.exclude_columns.clear();
        table.cursor_column = Some("missing".into());
        assert!(select_columns(&table, columns()).is_err());
        table.cursor_column = None;
        let mut ambiguous = columns();
        ambiguous.push(Column {
            name: "Id".into(),
            ty: "INTEGER".into(),
        });
        assert!(select_columns(&table, ambiguous).is_err());
    }

    #[test]
    fn failed_batch_rolls_back_and_releases_temp_table() {
        let mut db = Connection::open_in_memory().unwrap();
        let table = spec(SqlWriteDisposition::Merge);
        write(&mut db, &table, &[1]).unwrap();
        assert_eq!(
            write(&mut db, &table, &[2, 2]).unwrap_err(),
            SqlSourceError::Source
        );
        assert_eq!(state(&db), (1, Some("1".into())));
        let resumed = write(&mut db, &table, &[1, 2]).unwrap();
        assert_eq!(resumed.cursor_before.as_deref(), Some("1"));
        assert_eq!(state(&db), (2, Some("2".into())));
    }

    #[test]
    fn watermark_write_failure_undoes_target_upsert() {
        let mut db = Connection::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE SCHEMA dst;
            CREATE TABLE dst._archway_sql_state (
                connector VARCHAR, target_table VARCHAR, source_schema VARCHAR,
                source_table VARCHAR, cursor_column VARCHAR, watermark VARCHAR CHECK(watermark='1'),
                PRIMARY KEY (connector,target_table))",
        )
        .unwrap();
        let table = spec(SqlWriteDisposition::Merge);
        write(&mut db, &table, &[1]).unwrap();
        assert_eq!(
            write(&mut db, &table, &[1, 2]).unwrap_err(),
            SqlSourceError::Destination
        );
        assert_eq!(state(&db), (1, Some("1".into())));
    }

    #[test]
    fn text_watermark_uses_source_byte_order() {
        let mut db = Connection::open_in_memory().unwrap();
        db.execute_batch("SET default_collation = 'nocase'")
            .unwrap();
        let table = spec(SqlWriteDisposition::Append);
        let columns = [Column {
            name: "id".into(),
            ty: "VARCHAR".into(),
        }];
        let load = TableLoad::begin(&mut db, "dst", "source", &table, &columns).unwrap();
        load.tx()
            .execute_batch("INSERT INTO temp.main.stage_sql_rows VALUES ('Z'),('a')")
            .unwrap();
        assert_eq!(
            load.finish(0, Instant::now())
                .unwrap()
                .cursor_after
                .as_deref(),
            Some("a")
        );
    }

    #[test]
    fn append_keeps_overlap_and_replace_clears_empty_snapshot() {
        let mut db = Connection::open_in_memory().unwrap();
        let append = spec(SqlWriteDisposition::Append);
        write(&mut db, &append, &[1, 2]).unwrap();
        write(&mut db, &append, &[2, 3]).unwrap();
        assert_eq!(state(&db), (4, Some("3".into())));
        let replace = spec(SqlWriteDisposition::Replace);
        write(&mut db, &replace, &[1]).unwrap();
        assert_eq!(state(&db), (1, Some("1".into())));
        write(&mut db, &replace, &[]).unwrap();
        assert_eq!(state(&db), (0, None));
    }

    #[test]
    fn limit_cannot_silently_stall_watermark() {
        let mut db = Connection::open_in_memory().unwrap();
        let mut table = spec(SqlWriteDisposition::Append);
        table.max_rows = Some(2);
        write(&mut db, &table, &[1, 1]).unwrap();
        assert_eq!(
            write(&mut db, &table, &[1, 1]).unwrap_err(),
            SqlSourceError::CursorStalled
        );
        assert_eq!(state(&db), (2, Some("1".into())));
    }
}
