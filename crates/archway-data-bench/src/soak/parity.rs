use super::Totals;
use crate::fixtures::err;
use archway_data_core::pyfmt::sha256_hex;
use duckdb::{AccessMode, Config, Connection};
use serde::Serialize;
use std::collections::BTreeMap;
use std::path::Path;

#[derive(Debug, Serialize)]
pub(super) struct TableParity {
    pub(super) table: String,
    pub(super) soaked_rows: usize,
    pub(super) reference_rows: usize,
    expected_rows: usize,
    soaked_sha256: String,
    reference_sha256: String,
    pub(super) digest_equal: bool,
    pub(super) unique_keys: bool,
    pub(super) money_matches_store: Option<bool>,
}

impl TableParity {
    pub(super) fn passed(&self) -> bool {
        self.soaked_rows == self.reference_rows
            && self.soaked_rows == self.expected_rows
            && self.digest_equal
            && self.unique_keys
            && self.money_matches_store != Some(false)
    }
}

pub(super) fn open(path: &Path) -> Result<Connection, String> {
    let config = Config::default()
        .access_mode(AccessMode::ReadOnly)
        .and_then(|c| c.threads(1))
        .and_then(|c| c.enable_external_access(false))
        .and_then(|c| c.with("autoinstall_known_extensions", "false"))
        .and_then(|c| c.with("autoload_known_extensions", "false"))
        .map_err(err)?;
    Connection::open_with_flags(path, config).map_err(err)
}

type Columns = BTreeMap<String, Vec<(String, String)>>;

fn columns(db: &Connection) -> duckdb::Result<Columns> {
    let mut columns = Columns::new();
    let mut stmt = db.prepare(
        "SELECT table_name, column_name, data_type FROM information_schema.columns
         WHERE table_schema = 'src_shopify' AND table_catalog = current_database()
           AND NOT starts_with(lower(table_name), '_archway_')
           AND NOT starts_with(lower(table_name), '_dlt_')
           AND NOT starts_with(lower(column_name), '_archway_')
           AND NOT starts_with(lower(column_name), '_dlt_')
           AND lower(column_name) <> '_fivetran_synced'
         ORDER BY table_name, column_name",
    )?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        columns
            .entry(row.get(0)?)
            .or_default()
            .push((row.get(1)?, row.get(2)?));
    }
    Ok(columns)
}

struct Fingerprint {
    rows: usize,
    unique_keys: bool,
    sha256: String,
}

fn digest(
    db: &Connection,
    table: &str,
    columns: &[(String, String)],
) -> duckdb::Result<Fingerprint> {
    let mut schema = String::new();
    let mut fields = Vec::new();
    for (name, ty) in columns {
        schema.push_str(&format!("{}:{name}{}:{ty}", name.len(), ty.len()));
        let col = format!("\"{}\"::VARCHAR", name.replace('"', "\"\""));
        fields.push(format!(
            "coalesce(strlen({col})::VARCHAR || ':' || {col}, '-:')"
        ));
    }
    // A fixed-size schema hash also distinguishes empty tables. NULL has no numeric length.
    let header = sha256_hex(schema.as_bytes());
    let sql = format!(
        "WITH hashed AS (
            SELECT id, sha256('{header}' || {}) AS h FROM src_shopify.\"{table}\"
         )
         SELECT count(*), count(*) = count(DISTINCT id),
                sha256('{header}' || coalesce(string_agg(h, '' ORDER BY h), ''))
         FROM hashed",
        fields.join(" || ")
    );
    db.query_row(&sql, [], |r| {
        Ok(Fingerprint {
            rows: r.get::<_, i64>(0)? as usize,
            unique_keys: r.get(1)?,
            sha256: r.get(2)?,
        })
    })
}

fn money(db: &Connection, table: &str, column: &str, expected: &Totals) -> duckdb::Result<bool> {
    let mut stmt = db.prepare(&format!(
        "SELECT currency, (sum({column}::DECIMAL(38,6)) * 1000000)::BIGINT,
                count(*) = count({column})
         FROM src_shopify.\"{table}\" GROUP BY currency"
    ))?;
    let mut rows = stmt.query([])?;
    let mut actual = BTreeMap::new();
    while let Some(row) = rows.next()? {
        let currency: String = row.get(0)?;
        if !expected.contains_key(&currency) || !row.get::<_, bool>(2)? {
            return Ok(false);
        }
        actual.insert(currency, row.get::<_, i64>(1)?);
    }
    Ok(expected.iter().all(|(currency, &(orders, refunds))| {
        let cents = if table == "orders" { orders } else { refunds };
        i128::from(actual.get(currency).copied().unwrap_or_default()) == i128::from(cents) * 10_000
    }))
}

pub(super) fn compare(
    soaked: &Path,
    reference: &Path,
    expected: &Totals,
    counts: &[(&str, usize)],
) -> Result<Vec<TableParity>, String> {
    let soaked = open(soaked)?;
    let reference = open(reference)?;
    let left = columns(&soaked).map_err(err)?;
    let right = columns(&reference).map_err(err)?;
    if left.len() != counts.len() || right.len() != counts.len() {
        return Err("unexpected set of Shopify tables".into());
    }
    let mut results = Vec::new();
    for &(table, expected_rows) in counts {
        let a = digest(
            &soaked,
            table,
            left.get(table).ok_or("missing soaked table")?,
        )
        .map_err(err)?;
        let b = digest(
            &reference,
            table,
            right.get(table).ok_or("missing reference table")?,
        )
        .map_err(err)?;
        let column = match table {
            "orders" => Some("total_price"),
            "refunds" => Some("amount"),
            _ => None,
        };
        let money_matches_store = if let Some(col) = column {
            Some(
                money(&soaked, table, col, expected).map_err(err)?
                    && money(&reference, table, col, expected).map_err(err)?,
            )
        } else {
            None
        };
        results.push(TableParity {
            table: table.into(),
            soaked_rows: a.rows,
            reference_rows: b.rows,
            expected_rows,
            digest_equal: a.sha256 == b.sha256,
            unique_keys: a.unique_keys && b.unique_keys,
            soaked_sha256: a.sha256,
            reference_sha256: b.sha256,
            money_matches_store,
        });
    }
    Ok(results)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn db(root: &Path, name: &str, sql: &str) -> PathBuf {
        let path = root.join(format!("{name}.duckdb"));
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch("CREATE SCHEMA src_shopify; SET schema='src_shopify';")
            .unwrap();
        conn.execute_batch(sql).unwrap();
        path
    }

    #[test]
    fn order_and_load_metadata_are_ignored_but_values_are_framed() {
        let dir = tempfile::tempdir().unwrap();
        let a = db(
            dir.path(),
            "soaked",
            "
            CREATE TABLE customers (id INT, a VARCHAR, b VARCHAR, _archway_cursor INT);
            INSERT INTO customers VALUES (1, 'abc', 'd', 10), (2, NULL, '', 12);
            CREATE TABLE _archway_rest_state (stream VARCHAR);",
        );
        let b = db(dir.path(), "reference_db", "
            CREATE TABLE customers (b VARCHAR, a VARCHAR, id INT, _dlt_id INT, _fivetran_synced INT);
            INSERT INTO customers VALUES ('', NULL, 2, 1, 4), ('d', 'abc', 1, 2, 5);");
        let check = || {
            compare(&a, &b, &Totals::new(), &[("customers", 2)])
                .unwrap()
                .remove(0)
        };
        assert!(check().passed());
        assert!(
            open(&a)
                .unwrap()
                .execute_batch("DELETE FROM src_shopify.customers")
                .is_err()
        );
        let change = |sql| Connection::open(&a).unwrap().execute_batch(sql).unwrap();
        change("UPDATE src_shopify.customers SET a='ab', b='cd' WHERE id=1");
        assert!(!check().digest_equal);
        change(
            "UPDATE src_shopify.customers SET a='abc', b='d' WHERE id=1;
                UPDATE src_shopify.customers SET a='' WHERE id=2",
        );
        assert!(!check().digest_equal);
        change(
            "UPDATE src_shopify.customers SET a=NULL WHERE id=2;
                ALTER TABLE src_shopify.customers ALTER COLUMN id TYPE BIGINT",
        );
        assert!(!check().digest_equal);
        change("CREATE TABLE src_shopify.unexpected (id INT)");
        assert!(compare(&a, &b, &Totals::new(), &[("customers", 2)]).is_err());
    }

    #[test]
    fn identical_duplicates_and_shared_count_errors_fail() {
        let dir = tempfile::tempdir().unwrap();
        let sql = "CREATE TABLE customers (id INT); INSERT INTO customers VALUES (1), (1)";
        let a = db(dir.path(), "soaked", sql);
        let b = db(dir.path(), "reference_db", sql);
        let result = compare(&a, &b, &Totals::new(), &[("customers", 2)]).unwrap();
        assert!(result[0].digest_equal);
        assert!(!result[0].unique_keys && !result[0].passed());
        for path in [&a, &b] {
            Connection::open(path)
                .unwrap()
                .execute_batch("DELETE FROM src_shopify.customers")
                .unwrap();
        }
        let result = compare(&a, &b, &Totals::new(), &[("customers", 2)]).unwrap();
        assert!(result[0].digest_equal && result[0].unique_keys);
        assert!(!result[0].passed());
    }

    #[test]
    fn shared_money_errors_fail_even_if_the_grand_total_is_exact() {
        let dir = tempfile::tempdir().unwrap();
        let sql = "
            CREATE TABLE orders (id INT, currency VARCHAR, total_price DECIMAL(18,6));
            INSERT INTO orders VALUES (1, 'USD', 1.01), (2, 'CAD', 3.00), (3, 'USD', 0.02);
            CREATE TABLE refunds (id INT, currency VARCHAR, amount DECIMAL(18,6));
            INSERT INTO refunds VALUES (1, 'CAD', 0.99);";
        let a = db(dir.path(), "soaked", sql);
        let b = db(dir.path(), "reference_db", sql);
        let expected = Totals::from([("USD".to_owned(), (103, 0)), ("CAD".to_owned(), (300, 99))]);
        let check = || compare(&a, &b, &expected, &[("orders", 3), ("refunds", 1)]).unwrap();
        assert!(check().iter().all(TableParity::passed));
        for path in [&a, &b] {
            Connection::open(path)
                .unwrap()
                .execute_batch(
                    "
                UPDATE src_shopify.orders SET total_price = total_price +
                    CASE id WHEN 1 THEN 0.000001 WHEN 2 THEN -0.000001 ELSE 0 END;
                UPDATE src_shopify.refunds SET amount = 0.990001;",
                )
                .unwrap();
        }
        for table in check() {
            assert!(table.digest_equal);
            assert_eq!(table.money_matches_store, Some(false));
            assert!(!table.passed());
        }
    }
}
