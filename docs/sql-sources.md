# Native SQL sources

`archway-data-sql-source` is a Rust library. Call `sync(&spec, &scoped_env, &mut duckdb_connection, dataset).await` with an open DuckDB connection and a `BTreeMap<String, String>` containing the named DSN. Each table commits independently. If a later table fails, earlier commits survive.

## Snapshot spec

```json
{
  "schema": "archway.sql-source/1",
  "name": "orders-east",
  "engine": "postgres",
  "dsn_env": "ORDERS_SOURCE_DSN",
  "tables": [{
    "table": "orders",
    "target_table": "orders_snapshot",
    "write_disposition": "merge",
    "primary_key": ["id"],
    "cursor_column": "updated_at",
    "exclude_columns": ["customer_email"]
  }]
}
```

| Field | Behavior |
| --- | --- |
| `engine` | `postgres` or `mysql` (includes MariaDB). |
| `require_readonly` | Defaults to `true`. A failed posture check stops extraction. |
| `connect_timeout_secs`, `query_timeout_secs` | Defaults of 15 and 600 seconds. Allowed ranges are 1–120 and 1–7200. |
| `tables[].schema` | Defaults to `public` for PostgreSQL and the DSN database for MySQL. |
| `target_table` | Defaults to the source table name. Each target name must be unique within the spec. |
| `write_disposition` | `merge` upserts by a nonempty `primary_key`. `append` retains every fetched row, including overlap. `replace` refreshes the target from the current snapshot. |
| `cursor_column` | Optional, non-null watermark. Incremental reads include the previous boundary. Merge updates rows at that boundary. Changes below the watermark require a fresh snapshot or CDC. |
| `batch_rows`, `max_rows` | MySQL flushes the appender every `batch_rows` (default 50,000, range 1–1,000,000). PostgreSQL streams COPY frames. Optional `max_rows` limits the source query, including for replace. |
| `exclude_columns` | Exact source column names to omit. Discovery checks every exclusion and rejects missing or excluded key and cursor columns before issuing a data query. |

Schema, table and column names use ASCII letters, digits and underscores, start with a letter or underscore, and have at most 63 bytes. Source SQL names and DuckDB target names are quoted. The registered source name and target name identify a watermark in `<dataset>._archway_sql_state`. Each successful table transaction saves its data and watermark together. The receipt reports rows, source payload bytes, milliseconds, rows per second and the old and new cursor. DSNs come from the supplied map. Receipt strings redact credentials.

Choose a row limit larger than the number of rows that share a watermark. If the limit fills with the previous watermark, the transaction fails with `CursorStalled`. Raising the limit allows the next read to include that entire boundary. A changed target column name, order or type requires an explicit target migration.

## PostgreSQL

Use a `postgresql://` or `postgres://` DSN. TLS verifies the certificate chain and hostname using WebPKI roots. The default and `sslmode=prefer|require|verify-ca|verify-full` all require TLS. Explicit `sslmode=disable` accepts loopback only.

The source reads within a read-only repeatable-read transaction. With the default guard enabled, it first sets session transactions read-only and checks recovery status, session settings, elevated role membership, SELECT and table/column write grants. Read-only roles can run on a primary or standby. Each table's projected columns travel in a CSV COPY OUT stream. A private temporary file feeds DuckDB's typed CSV reader. The destination connection must allow local file reads. Quoting preserves the distinction between SQL NULL, an empty string and literal `\N`. COPY has no JSON row-serialization step. [PostgreSQL COPY](https://www.postgresql.org/docs/current/sql-copy.html)

Integer, floating-point, boolean, date, timestamp, timestamp with time zone, UUID, JSON and character columns map to DuckDB types. Fixed decimals use `DECIMAL(p,s)` when representable. Unconstrained or wider numerics retain their source text. Use a representable ordered type for a cursor.

## MySQL and MariaDB

Use a `mysql://` or `mariadb://` DSN with a database path. TLS uses the same verified default and loopback plaintext rule. The protocol v10 client supports `mysql_native_password`, `caching_sha2_password` fast authentication and full password exchange on TLS or loopback. The session uses UTF-8 and UTC. [MySQL connection protocol](https://dev.mysql.com/doc/dev/mysql-server/latest/page_protocol_connection_phase.html)

With the default guard enabled, MySQL sets session transactions read-only and checks session and server read-only variables. It audits grants and refuses writable privileges and unverified roles. A read-only account can extract from a writable primary. Schema discovery selects the allowed columns before issuing the row query. Length-encoded rows stream into a DuckDB appender. Binary values retain their bytes and decimals beyond DuckDB precision retain their text. Unknown selected types stop extraction. Excluded columns can have any source type.

## PostgreSQL logical replication

`pgoutput::decode` accepts one protocol-v1 plugin message per call. It handles Begin, Commit, Relation, Insert, Update, Delete, Truncate, Origin and Type. `PgLsn` parses and displays PostgreSQL's hexadecimal `X/Y` format. A replication transport supplies plugin payloads after stripping the WAL envelope. Configure publication column lists on the publisher to exclude sensitive columns from replication. [PostgreSQL logical replication message formats](https://www.postgresql.org/docs/current/protocol-logicalrep-message-formats.html)

Create a `cdc::CdcApplier` with a slot name and `DeleteMode`. Call `map_table` for each source relation and its existing DuckDB target. Pass messages to `apply_bytes` in order. On Commit, a successful receipt exposes `confirmed_lsn` and `replayed`. Acknowledge the publisher only after that commit succeeds. Effects and the slot's checkpoint in `main._archway_cdc_checkpoints` commit together. The signed `BIGINT` column stores all 64 LSN bits. The applier compares them as unsigned positions. Replaying a confirmed transaction skips its row changes.

`HardDelete` removes rows. `SoftDelete` timestamps `_archway_deleted_at` using the source commit time. Updates preserve unchanged TOAST fields. The decoder preserves binary tuple bytes. The applier handles binary booleans, bytea, int2/4/8, float4/8, text and varchar. Use text-format pgoutput for other types. Transaction memory grows with pending changes until Commit. For a new snapshot after soft deletes, use a fresh target or migrate the extra timestamp column first. Call `disconnect()` or drop the applier on stream loss. Resume from the durable checkpoint with fresh relation metadata.
