//! Shared SQL admission policy for compiled models and both sides of reconciliation.
use crate::EngineError;
use sqlparser::{
    ast::{ColumnOption, Expr, ObjectName, Query, SetExpr, Statement, TableFactor, Visit, Visitor},
    dialect::{BigQueryDialect, DuckDbDialect},
    parser::Parser,
};
use std::ops::ControlFlow;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Dialect {
    DuckDb,
    BigQuery,
}

pub fn validate_readonly_query(sql: &str, dialect: Dialect) -> Result<(), EngineError> {
    parse_readonly_query(sql, dialect).map(drop)
}

pub(crate) fn parse_readonly_query(sql: &str, dialect: Dialect) -> Result<Box<Query>, EngineError> {
    if sql.contains('\0') {
        return Err(EngineError::InvalidSql);
    }
    let parser_dialect: &dyn sqlparser::dialect::Dialect = match dialect {
        Dialect::DuckDb => &DuckDbDialect,
        Dialect::BigQuery => &BigQueryDialect,
    };
    // Never propagate a parser error. It can include SQL and literal values.
    let mut statements =
        Parser::parse_sql(parser_dialect, sql).map_err(|_| EngineError::InvalidSql)?;
    let Some(Statement::Query(query)) = statements.pop() else {
        return Err(EngineError::InvalidSql);
    };
    if !statements.is_empty() || query.visit(&mut Guard).is_break() {
        return Err(EngineError::InvalidSql);
    }
    Ok(query)
}

/// The one case folding used for every identifier comparison: Rust Unicode lowercase,
/// applied identically to names from the SQL AST and from the DuckDB catalog, so `"É"`
/// and `"é"` always meet (DuckDB's `lower()` folds `É` too; ASCII-only folding did not).
pub(crate) fn fold_ident(name: &str) -> String {
    name.to_lowercase()
}

fn forbidden_function(name: &ObjectName) -> bool {
    if name.0.is_empty() {
        return true;
    }
    let name = last_name(name);
    name.starts_with("read_")
        || name.starts_with("http_")
        || name.ends_with("_scan")
        || name.starts_with("parquet_")
        || matches!(
            name.as_str(),
            "glob"
                | "duckdb_secrets"
                | "which_secret"
                | "current_setting"
                | "external_query"
                | "getenv"
                | "query"
                | "query_table"
                | "enable_logging"
                | "write_log"
                | "sniff_csv"
                | "parquet_metadata"
                | "postgres_query"
                | "duckdb_settings"
                | "range"
                | "generate_series"
                | "nextval"
                | "setseed"
                | "checkpoint"
                | "force_checkpoint"
                | "duckdb_databases"
                | "json_execute_serialized_sql"
                | "repeat_row"
        )
}

fn replacement_scan(name: &ObjectName) -> bool {
    // BigQuery splits a backtick-quoted dotted name into identifiers with the
    // same span. Inspect the original quoted segment as a unit in either dialect.
    name.0
        .chunk_by(|a, b| a.span == b.span)
        .any(|parts| match parts[0].quote_style {
            None => false,
            Some('\'') => true,
            Some(_) => {
                let value = parts
                    .iter()
                    .map(|part| part.value.as_str())
                    .collect::<Vec<_>>()
                    .join(".");
                let value = fold_ident(&value);
                // A dot followed by a letter inside one quoted segment is a file
                // extension (`.tsv`, `.ndjson`, `.gz`, ...), i.e. a replacement scan.
                // Separate segments (`"schema"."table"`) and the BigQuery split of a
                // backtick-quoted dotted name are not affected: each part is checked alone.
                let dotted_ext = parts.iter().any(|part| {
                    part.value
                        .as_bytes()
                        .windows(2)
                        .any(|w| w[0] == b'.' && w[1].is_ascii_alphabetic())
                });
                value.contains(['/', '\\'])
                    || dotted_ext
                    || [".csv", ".parquet", ".json"]
                        .iter()
                        .any(|ext| value.contains(ext))
            }
        })
}

// sqlparser has query hooks but no SELECT hook. Inspect each arm of a set
// operation for INTO and embedded writes. Nested queries get their own visit.
fn readonly_body(body: &SetExpr) -> bool {
    match body {
        SetExpr::Select(select) => select.into.is_none(),
        SetExpr::SetOperation { left, right, .. } => readonly_body(left) && readonly_body(right),
        SetExpr::Query(_) | SetExpr::Values(_) => true,
        SetExpr::Insert(_) | SetExpr::Update(_) | SetExpr::Table(_) => false,
    }
}

/// Functions whose result depends on the clock, randomness, the session or the engine
/// build rather than only on their arguments and the input tables. A model calling any
/// of them is never eligible for the skip-if-unchanged cache.
const NONDETERMINISTIC_FUNCTIONS: &[&str] = &[
    "current_timestamp",
    "current_date",
    "current_time",
    "current_localtime",
    "current_localtimestamp",
    "localtime",
    "localtimestamp",
    "now",
    "get_current_timestamp",
    "get_current_time",
    "today",
    "transaction_timestamp",
    "statement_timestamp",
    "clock_timestamp",
    "timeofday",
    "random",
    "rand",
    "setseed",
    "uuid",
    "gen_random_uuid",
    "uuidv4",
    "uuidv7",
    "current_setting",
    "current_user",
    "session_user",
    "user",
    "current_role",
    "current_catalog",
    "current_database",
    "current_schema",
    "current_schemas",
    "current_query",
    "current_query_id",
    "current_connection_id",
    "current_transaction_id",
    "txid_current",
    "pg_backend_pid",
    "duckdb_version",
    "in_search_path",
    "getvariable",
    "setval",
    "sleep_ms",
    "pg_sleep",
    "stats",
    "write_log",
    "ago",
    "pg_postmaster_start_time",
    "pg_conf_load_time",
    "pg_my_temp_schema",
    "inet_client_addr",
    "inet_client_port",
    "inet_server_addr",
    "inet_server_port",
    "version",
    "pragma_version",
    "nextval",
    "currval",
];

/// Bare keywords SQL evaluates as zero-argument functions (`SELECT current_user`).
const NONDETERMINISTIC_KEYWORDS: &[&str] = &[
    "current_timestamp",
    "current_date",
    "current_time",
    "localtime",
    "localtimestamp",
    "current_user",
    "session_user",
    "user",
    "current_role",
    "current_catalog",
    "current_schema",
];

fn last_name(name: &ObjectName) -> String {
    name.0
        .last()
        .map(|i| fold_ident(i.value.rsplit('.').next().unwrap_or_default()))
        .unwrap_or_default()
}

/// Whether `name` is catalog- or schema-qualified (`raw_db.main.tick`, `main.now`, or one
/// quoted segment containing a dot). Such a call may resolve to a user macro defined in an
/// attached database whose body the compiled SQL does not show, so it is never proven
/// deterministic.
fn qualified_function(name: &ObjectName) -> bool {
    name.0.len() > 1 || name.0.iter().any(|part| part.value.contains('.'))
}

fn nondeterministic_function(name: &ObjectName) -> bool {
    let last = last_name(name);
    qualified_function(name)
        || NONDETERMINISTIC_FUNCTIONS.contains(&last.as_str())
        || last.starts_with("random")
}

struct Determinism;

impl Visitor for Determinism {
    type Break = ();

    fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<()> {
        match factor {
            TableFactor::Table {
                name,
                args: Some(_),
                ..
            }
            | TableFactor::Function { name, .. }
                if nondeterministic_function(name) =>
            {
                ControlFlow::Break(())
            }
            _ => ControlFlow::Continue(()),
        }
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        let volatile = match expr {
            Expr::Function(f) => nondeterministic_function(&f.name),
            Expr::Method(m) => m
                .method_chain
                .iter()
                .any(|f| nondeterministic_function(&f.name)),
            // Quoted too: DuckDB binds an unresolved `"current_timestamp"` to the clock.
            Expr::Identifier(ident) => {
                NONDETERMINISTIC_KEYWORDS.contains(&fold_ident(&ident.value).as_str())
            }
            _ => false,
        };
        if volatile {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }
}

/// Whether a verified read-only query is a pure function of its input relations: it calls
/// no clock, random, session, sequence or engine-version function (see
/// [`NONDETERMINISTIC_FUNCTIONS`]). Unordered selection and floating-point reductions can
/// still vary between parallel runs; callers treat this only as cache eligibility.
pub(crate) fn is_deterministic_query(query: &Query) -> bool {
    !query.visit(&mut Determinism).is_break()
}

/// [`fold_ident`]-folded unqualified names of every function and table function `query` calls.
pub(crate) fn called_functions(query: &Query) -> std::collections::BTreeSet<String> {
    struct Calls(std::collections::BTreeSet<String>);
    impl Visitor for Calls {
        type Break = ();
        fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<()> {
            match factor {
                TableFactor::Table {
                    name,
                    args: Some(_),
                    ..
                }
                | TableFactor::Function { name, .. } => {
                    self.0.insert(last_name(name));
                }
                _ => {}
            }
            ControlFlow::Continue(())
        }
        fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
            match expr {
                Expr::Function(f) => {
                    self.0.insert(last_name(&f.name));
                }
                Expr::Method(m) => self
                    .0
                    .extend(m.method_chain.iter().map(|f| last_name(&f.name))),
                _ => {}
            }
            ControlFlow::Continue(())
        }
    }
    let mut calls = Calls(Default::default());
    let _ = query.visit(&mut calls);
    calls.0
}

/// For the stored `CREATE VIEW ... AS <query>` text of a view in an attached database:
/// the [`fold_ident`]-folded names of every function its body calls, provided the text
/// parses as exactly one view definition whose body passes the full read-only guard
/// (no `query()`, `query_table()`, file readers, replacement scans, ...) and
/// [`is_deterministic_query`]. Anything else, including SQL this parser does not
/// understand, is `None`. The caller still checks the returned calls against the
/// connection's function catalog ([`FunctionCatalog`]).
pub(crate) fn deterministic_view_calls(sql: &str) -> Option<std::collections::BTreeSet<String>> {
    if sql.contains('\0') {
        return None;
    }
    let mut statements = Parser::parse_sql(&DuckDbDialect, sql).ok()?;
    let Some(Statement::CreateView { query, .. }) = statements.pop() else {
        return None;
    };
    (statements.is_empty() && !query.visit(&mut Guard).is_break() && is_deterministic_query(&query))
        .then(|| called_functions(&query))
}

/// For the stored `CREATE TABLE` text of a table in an attached database: whether any
/// column is `GENERATED ALWAYS AS (...)` (DuckDB evaluates such virtual columns on every
/// read, so their bytes on disk do not determine the result). `None` when the text is not
/// exactly one parseable `CREATE TABLE`; callers fail closed on both `None` and `Some(true)`.
pub(crate) fn table_has_generated_column(sql: &str) -> Option<bool> {
    if sql.contains('\0') {
        return None;
    }
    let mut statements = Parser::parse_sql(&DuckDbDialect, sql).ok()?;
    let Some(Statement::CreateTable(table)) = statements.pop() else {
        return None;
    };
    if !statements.is_empty() || table.query.is_some() {
        return None;
    }
    Some(table.columns.iter().any(|column| {
        column
            .options
            .iter()
            .any(|o| matches!(o.option, ColumnOption::Generated { .. }))
    }))
}

/// Calls that DuckDB binds as special forms or operators rather than as catalog
/// functions (or as internal macros with no stability), all pure in their arguments.
const SPECIAL_FORMS: &[&str] = &[
    "coalesce", "nullif", "ifnull", "if", "greatest", "least", "typeof",
];

/// Stability oracle built from one connection's `duckdb_functions()`: the authoritative
/// list of what every callable name can bind to, including user macros in attached DBs.
#[derive(Debug, Default)]
pub(crate) struct FunctionCatalog {
    /// Names with at least one `CONSISTENT` overload.
    consistent: std::collections::BTreeSet<String>,
    /// Names with any overload that is not `CONSISTENT` (`VOLATILE`,
    /// `CONSISTENT_WITHIN_QUERY`, or no stability: table functions, pragmas, macros).
    inconsistent: std::collections::BTreeSet<String>,
    /// Non-internal (user-defined) macros and table macros, in any attached database.
    user_macros: std::collections::BTreeSet<String>,
}

impl FunctionCatalog {
    /// `rows` are `(function_name, function_type, stability, internal)` as returned by
    /// `duckdb_functions()`; names are folded here with [`fold_ident`].
    pub(crate) fn from_rows(
        rows: impl IntoIterator<Item = (String, String, Option<String>, bool)>,
    ) -> Self {
        let mut catalog = Self::default();
        for (name, kind, stability, internal) in rows {
            let name = fold_ident(&name);
            let is_macro = matches!(kind.as_str(), "macro" | "table_macro");
            if is_macro && !internal {
                catalog.user_macros.insert(name.clone());
            }
            if !is_macro && stability.as_deref() == Some("CONSISTENT") {
                catalog.consistent.insert(name);
            } else {
                catalog.inconsistent.insert(name);
            }
        }
        catalog
    }

    /// Whether every name in `calls` is provably a pure function of its arguments: never a
    /// user macro, and either a special form or a built-in whose every overload is
    /// `CONSISTENT`. Unknown names fail closed.
    pub(crate) fn all_consistent(&self, calls: &std::collections::BTreeSet<String>) -> bool {
        calls.iter().all(|call| {
            !self.user_macros.contains(call)
                && (SPECIAL_FORMS.contains(&call.as_str())
                    || (self.consistent.contains(call) && !self.inconsistent.contains(call)))
        })
    }
}

struct Guard;

impl Visitor for Guard {
    type Break = ();

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
        if !readonly_body(&query.body) || !query.locks.is_empty() || query.settings.is_some() {
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<()> {
        match factor {
            TableFactor::Table { name, args, .. }
                if replacement_scan(name) || (args.is_some() && forbidden_function(name)) =>
            {
                return ControlFlow::Break(());
            }
            TableFactor::Function { name, .. }
                if replacement_scan(name) || forbidden_function(name) =>
            {
                return ControlFlow::Break(());
            }
            // TABLE(f(...)) is visited through its child Expr::Function.
            TableFactor::TableFunction { expr, .. } if !matches!(expr, Expr::Function(_)) => {
                return ControlFlow::Break(());
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        let forbidden = match expr {
            Expr::Function(f) => forbidden_function(&f.name),
            Expr::Method(m) => m.method_chain.iter().any(|f| forbidden_function(&f.name)),
            _ => false,
        };
        if forbidden {
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rejects(sql: &str) {
        assert!(
            matches!(
                validate_readonly_query(sql, Dialect::DuckDb),
                Err(EngineError::InvalidSql)
            ),
            "{sql}"
        );
    }

    fn deterministic(sql: &str) -> bool {
        is_deterministic_query(&parse_readonly_query(sql, Dialect::DuckDb).unwrap())
    }

    #[test]
    fn flags_clock_random_session_and_version_functions() {
        for sql in [
            "SELECT CURRENT_TIMESTAMP AS built_at",
            "SELECT current_timestamp",
            "SELECT CURRENT_DATE",
            "SELECT current_time",
            "SELECT LOCALTIME",
            "SELECT LOCALTIMESTAMP",
            "SELECT now()",
            "SELECT get_current_timestamp()",
            "SELECT today()",
            "SELECT transaction_timestamp()",
            "SELECT statement_timestamp()",
            "SELECT clock_timestamp()",
            "SELECT random()",
            "SELECT uuid()",
            "SELECT gen_random_uuid()",
            "SELECT uuidv4()",
            "SELECT uuidv7()",
            "SELECT current_user",
            "SELECT session_user",
            "SELECT version()",
            "SELECT epoch_ms(now())",
            "SELECT * FROM t WHERE created_at > now() - INTERVAL 7 DAY",
            "SELECT * FROM t WHERE d >= current_date - 30",
            "SELECT id FROM t ORDER BY random() LIMIT 3",
            "WITH x AS (SELECT main.now() AS n) SELECT * FROM x",
            "SELECT coalesce(a, CAST(CURRENT_TIMESTAMP AS DATE)) FROM t",
            "SELECT 1 WHERE EXISTS (SELECT 1 FROM t WHERE ts < NOW())",
            // DuckDB binds unresolved quoted clock/session keywords to the function.
            "SELECT \"current_timestamp\" AS x",
            "SELECT \"CURRENT_DATE\" AS x",
            "SELECT \"user\", \"current_date\" FROM t",
            "SELECT \"localtimestamp\" FROM t",
            // Qualified calls may resolve to an attached database's macro.
            "SELECT raw_db.main.tick() AS x",
            "SELECT main.tick() AS x",
            "SELECT \"raw_db.main.tick\"() AS x",
            "SELECT * FROM raw_db.main.tbl_macro()",
        ] {
            assert!(!deterministic(sql), "{sql}");
        }
        for sql in [
            "SELECT id, sum(total) AS revenue FROM raw.main.orders GROUP BY id",
            "SELECT date_trunc('day', created_at) AS day FROM t",
            "SELECT \"user_id\", t.\"current_date\" FROM t",
            "SELECT TIMESTAMP '2026-01-01' + INTERVAL 1 DAY",
            "SELECT epoch_ms(created_at) FROM t",
        ] {
            assert!(deterministic(sql), "{sql}");
        }
    }

    #[test]
    fn view_sql_determinism_is_fail_closed() {
        let calls = deterministic_view_calls(
            "CREATE VIEW v_det AS SELECT id, sum(amount) AS a FROM orders GROUP BY id;",
        )
        .unwrap();
        assert_eq!(calls, ["sum".to_string()].into());
        assert_eq!(
            deterministic_view_calls("CREATE VIEW v AS SELECT \"É\"() AS x;").unwrap(),
            ["é".to_string()].into()
        );
        for sql in [
            "CREATE VIEW v AS SELECT random() AS x;",
            "CREATE VIEW v AS SELECT current_query_id() AS x;",
            "CREATE VIEW v AS SELECT \"current_timestamp\" AS x;",
            "CREATE VIEW v AS SELECT main.tick() AS x;",
            // Dynamic SQL and file access: the full read-only guard applies to view bodies.
            "CREATE VIEW v AS SELECT * FROM query('SELECT 1 AS x');",
            "CREATE VIEW v AS SELECT * FROM query_table('orders');",
            "CREATE VIEW v AS SELECT * FROM read_csv('x.csv');",
            "CREATE VIEW v AS SELECT * FROM 'x.parquet';",
            "not sql at all",
            "SELECT 1",
            "CREATE VIEW a AS SELECT 1; CREATE VIEW b AS SELECT 2;",
        ] {
            assert!(deterministic_view_calls(sql).is_none(), "{sql}");
        }
    }

    #[test]
    fn function_catalog_is_authoritative_and_fail_closed() {
        let row = |name: &str, kind: &str, stability: Option<&str>, internal: bool| {
            (
                name.to_string(),
                kind.to_string(),
                stability.map(str::to_string),
                internal,
            )
        };
        let catalog = FunctionCatalog::from_rows([
            row("sum", "aggregate", Some("CONSISTENT"), true),
            row("row_number", "window", Some("CONSISTENT"), true),
            row("round", "scalar", Some("CONSISTENT"), true),
            row("current_query_id", "scalar", Some("VOLATILE"), true),
            row("now", "scalar", Some("CONSISTENT_WITHIN_QUERY"), true),
            // Mixed overloads: any non-consistent overload taints the name.
            row(
                "current_database",
                "scalar",
                Some("CONSISTENT_WITHIN_QUERY"),
                true,
            ),
            row("current_database", "macro", None, true),
            row("query", "table", None, true),
            row("split_part", "macro", None, true),
            row("nullif", "macro", None, true),
            row("É", "macro", None, false),
        ]);
        let ok =
            |names: &[&str]| catalog.all_consistent(&names.iter().map(|n| n.to_string()).collect());
        assert!(ok(&[
            "sum",
            "row_number",
            "round",
            "coalesce",
            "nullif",
            "if"
        ]));
        for bad in [
            "current_query_id",
            "now",
            "current_database",
            "query",
            "split_part",
            "é",
            "never_heard_of_it",
        ] {
            assert!(!ok(&["sum", bad]), "{bad}");
        }
    }

    #[test]
    fn generated_columns_in_table_ddl_are_detected_and_fail_closed() {
        // Text as DuckDB 2.0.1 stores it in `duckdb_tables().sql`.
        for (sql, expected) in [
            (
                "CREATE TABLE t(i INTEGER, x DOUBLE GENERATED ALWAYS AS(random()));",
                Some(true),
            ),
            (
                r#"CREATE TABLE "É"(i INTEGER, x BIGINT GENERATED ALWAYS AS((i + 1)));"#,
                Some(true),
            ),
            (
                "CREATE TABLE t(i INTEGER, x DOUBLE GENERATED ALWAYS AS (random()) VIRTUAL)",
                Some(true),
            ),
            (
                "CREATE TABLE shop.orders(id BIGINT, \"name\" VARCHAR, total DECIMAL(38,9), \
                 ts TIMESTAMP WITH TIME ZONE, tags VARCHAR[], s STRUCT(a INTEGER, \"b c\" VARCHAR), \
                 m MAP(VARCHAR, INTEGER), generated_at INTEGER DEFAULT(3), \
                 _dlt_id VARCHAR NOT NULL UNIQUE, PRIMARY KEY(id));",
                Some(false),
            ),
            ("CREATE TABLE t AS SELECT 1 AS x", None),
            ("CREATE VIEW v AS SELECT 1", None),
            ("CREATE TABLE t(i INTEGER); CREATE TABLE u(i INTEGER)", None),
            ("CREATE TABLE t(i INTEGER\0)", None),
            ("not sql", None),
        ] {
            assert_eq!(table_has_generated_column(sql), expected, "{sql}");
        }
    }

    #[test]
    fn bundled_duckdb_rejects_relative_date_and_time_literals() {
        // DuckDB 2.x dropped PostgreSQL's 'now' / 'today' special strings, so a string
        // literal cast to a temporal type can never read the clock.
        let con = duckdb::Connection::open_in_memory().unwrap();
        for lit in [
            "'today'::DATE",
            "'yesterday'::DATE",
            "'tomorrow'::DATE",
            "'now'::TIMESTAMP",
            "'now'::TIMESTAMPTZ",
            "CAST('today' AS DATE)",
            "DATE 'today'",
            "TIMESTAMP 'now'",
            "TIMESTAMPTZ 'now'",
        ] {
            let result = con.query_row(&format!("SELECT CAST({lit} AS VARCHAR)"), [], |r| {
                r.get::<_, String>(0)
            });
            assert!(result.is_err(), "{lit} was accepted: {result:?}");
        }
    }

    #[test]
    fn admits_queries_in_each_dialect() {
        validate_readonly_query(
            "WITH t AS (SELECT * FROM raw.main.orders) SELECT SUM(amount), 'read_csv(); DROP' FROM t;",
            Dialect::DuckDb,
        )
        .unwrap();
        validate_readonly_query(
            "SELECT count(*) FROM `my-project.shop.orders`",
            Dialect::BigQuery,
        )
        .unwrap();
    }

    #[test]
    fn rejects_mutations_and_multiple_statements() {
        for sql in [
            "",
            "-- empty",
            "DROP TABLE t",
            "CREATE TABLE t(i int)",
            "DELETE FROM t",
            "UPDATE t SET i=1",
            "INSERT INTO t VALUES (1)",
            "ALTER TABLE t ADD i int",
            "COPY t TO 'example'",
            "ATTACH 'db' AS d",
            "DETACH d",
            "PRAGMA version",
            "SET threads=1",
            "CALL f()",
            "LOAD httpfs",
            "INSTALL httpfs",
            "EXPORT DATABASE 'x'",
            "IMPORT DATABASE 'x'",
            "USE d",
            "BEGIN TRANSACTION",
            "COMMIT",
            "ROLLBACK",
            "SELECT 1; SELECT 2",
            "SELECT 1; DROP TABLE t",
            "SELECT 1 INTO t",
            "SELECT 1 UNION SELECT 2 INTO t",
            "WITH q AS (SELECT 1 INTO t) SELECT * FROM q",
            "WITH q AS (SELECT 1) INSERT INTO t SELECT * FROM q",
        ] {
            rejects(sql);
        }
    }

    #[test]
    fn rejects_forbidden_functions_at_any_depth() {
        for name in [
            "read_csv",
            "READ_PARQUET",
            "http_get",
            "sqlite_scan",
            "glob",
            "duckdb_secrets",
            "which_secret",
            "current_setting",
            "external_query",
            "getenv",
            "query",
            "query_table",
            "enable_logging",
            "write_log",
            "sniff_csv",
            "parquet_metadata",
            "postgres_query",
            "duckdb_settings",
            "range",
            "generate_series",
            "checkpoint",
            "force_checkpoint",
            "duckdb_databases",
            "json_execute_serialized_sql",
            "repeat_row",
            "parquet_schema",
            "parquet_file_metadata",
            "PARQUET_KV_METADATA",
        ] {
            rejects(&format!("SELECT * FROM {name}('x')"));
            rejects(&format!("SELECT coalesce(main.\"{name}\"('x'), 1)"));
        }
        for sql in [
            "WITH t AS (SELECT * FROM read_csv('x')) SELECT * FROM t",
            "SELECT * FROM t JOIN LATERAL range(10) r ON true",
            "SELECT * FROM t JOIN TABLE(glob('x')) r ON true",
            "SELECT 1 WHERE EXISTS (SELECT 1 FROM duckdb_secrets())",
            "SELECT 1 UNION SELECT 2 ORDER BY getenv('x')",
        ] {
            rejects(sql);
        }
        assert!(
            validate_readonly_query("SELECT * FROM EXTERNAL_QUERY('x', 'y')", Dialect::BigQuery)
                .is_err()
        );
    }

    #[test]
    fn rejects_literal_and_quoted_replacement_scans() {
        for source in [
            "'secret.csv'",
            "'anything'",
            "\"dir/file\"",
            "\"a.CsV.gz\"",
            "\"a.parquet\"",
            "\"a.jsonl\"",
            "\"secret.tsv\"",
            "\"secret.txt\"",
            "\"secret.ndjson\"",
            "\"secret.gz\"",
            "\"secret.zst\"",
            "\"secret.csv\"",
            "\"secret.json\"",
            "\"secret.parquet\"",
            "main.\"secret.tsv\"",
        ] {
            rejects(&format!("SELECT * FROM (SELECT * FROM {source}) t"));
        }
        assert!(validate_readonly_query("SELECT * FROM `a.csv`", Dialect::BigQuery).is_err());
    }

    #[test]
    fn admits_two_part_quoted_identifiers_and_dots_not_followed_by_letters() {
        for sql in [
            "SELECT * FROM \"schema\".\"table\"",
            "SELECT * FROM \"raw\".\"main\".\"orders\"",
            "SELECT * FROM \"v1.5\"",
            "SELECT \"a.b\" FROM \"t\"",
        ] {
            validate_readonly_query(sql, Dialect::DuckDb).unwrap_or_else(|_| panic!("{sql}"));
        }
        validate_readonly_query("SELECT * FROM `proj.ds.tbl`", Dialect::BigQuery)
            .unwrap_or_else(|_| panic!());
    }
}
