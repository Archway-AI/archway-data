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

The source reads within a read-only repeatable-read transaction. The default guard sets session transactions read-only and checks the session settings and recovery status. On both primaries and standbys it rejects membership in a superuser or `BYPASSRLS` role, `pg_write_all_data`, `pg_read_server_files`, `pg_write_server_files`, or `pg_execute_server_program`. The role needs `SELECT` on each source table. Membership in the table's owning role, table or column write privileges, or effective `CREATE` on the source schema fails the audit. Schema privileges include grants to `PUBLIC`.

**PostgreSQL 14 and older.** If `PUBLIC` retains the default `CREATE` privilege on the `public` schema, even a role with only `SELECT` on the source tables fails the read-only audit. Revoking the privilege from the reader alone leaves the shared grant in effect. As the schema owner, review which roles need to create objects, then run this in the source database.

```sql
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
```

This affects every role that relies on the shared grant. Grant `CREATE` explicitly to the roles that need it. Keep the reader out of those roles.

Each table's projected columns travel in a CSV COPY OUT stream. A private temporary file feeds DuckDB's typed CSV reader. The destination connection must allow local file reads. Quoting preserves the distinction between SQL NULL, an empty string and literal `\N`. COPY has no JSON row-serialization step. [PostgreSQL COPY](https://www.postgresql.org/docs/current/sql-copy.html)

Integer, floating-point, boolean, date, timestamp, timestamp with time zone, UUID, JSON and character columns map to DuckDB types. Fixed decimals use `DECIMAL(p,s)` when representable. Unconstrained or wider numerics retain their source text. Use a representable ordered type for a cursor.

## MySQL and MariaDB

Use a `mysql://` or `mariadb://` DSN with a database path. TLS uses the same verified default and loopback plaintext rule. The protocol v10 client supports `mysql_native_password`, `caching_sha2_password` fast authentication and full password exchange on TLS or loopback. The session uses UTF-8 and UTC. [MySQL connection protocol](https://dev.mysql.com/doc/dev/mysql-server/latest/page_protocol_connection_phase.html)

With the default guard enabled, MySQL sets session transactions read-only and checks session and server read-only variables. It audits grants and refuses writable privileges and unverified roles. A read-only account can extract from a writable primary. Schema discovery selects the allowed columns before issuing the row query. Length-encoded rows stream into a DuckDB appender. Binary values retain their bytes and decimals beyond DuckDB precision retain their text. Unknown selected types stop extraction. Excluded columns can have any source type.

## PostgreSQL logical replication

Call `sync_pg_cdc(&spec, &scoped_env, &mut duckdb_connection, dataset).await` with a `PgCdcSpec`. The function runs one pgoutput v1 tick. Use a persistent DuckDB file, allow local CSV reads for snapshots, and hold the destination operation lock for the whole tick. Give each source, publication, and destination mapping its own replication slot. Run only one consumer per slot.

```json
{
  "dsn_env": "ORDERS_SOURCE_DSN",
  "slot_name": "orders_sync",
  "publication_name": "orders_changes",
  "tables": [{
    "schema": "public",
    "table": "orders",
    "write_disposition": "merge",
    "primary_key": ["id"],
    "exclude_columns": ["customer_email"]
  }],
  "max_transactions": 250,
  "idle_timeout_ms": 5000
}
```

Enable logical WAL and create a publication for the configured tables. Publish the same rows and columns that the snapshot reads. Row filters and partial publications can make a full snapshot disagree with subsequent changes. Use a primary key or a replica identity that identifies one row after projection. The source role needs `LOGIN`, `REPLICATION`, schema access, and `SELECT`. With `require_readonly_role` enabled, CDC requires the replication attribute and applies the same elevated-role, table ownership, table/column write, and schema `CREATE` checks as PostgreSQL snapshots.

| Field | Default and limits |
| --- | --- |
| `slot_name`, `publication_name` | Required. Each must match `^[a-z_][a-z0-9_]{0,62}$`. |
| `dsn_env` | Required key in the scoped environment. Use the PostgreSQL URL format above. |
| `tables` | 1 to 1,024 distinct relations. Schema defaults to `public`. Target names must be unique. CDC refuses `max_rows`. |
| `snapshot_mode` | `initial_if_no_lsn` by default. Also accepts `always` and `never`. |
| `max_wal_lag_bytes` | 536870912 bytes by default. Range 1 MiB to 64 GiB. Set this limit above the amount of WAL generated by the largest single source transaction. |
| `status_interval_ms` | 10000 by default. Range 100 to 60000. |
| `idle_timeout_ms` | 5000 by default. Range 50 to 300000. Keepalives do not extend the idle period. |
| `max_transactions` | Unset by default. Range 1 to 1000000 per tick. Replays do not count. |
| `allow_loopback_plaintext` | Defaults to `false`. Plaintext needs both `true` and `sslmode=disable` on loopback. |
| `require_readonly_role` | Defaults to `true`. Set to `false` to skip the role and grant audit. |

Both connections require verified TLS by default. The client uses WebPKI roots and checks the server name. It supports SCRAM-SHA-256, MD5, and password authentication over TLS. A plaintext connection rejects a cleartext password challenge.

### Snapshot and resume

With `initial_if_no_lsn`, a missing local checkpoint starts a snapshot. The runtime creates a logical slot and exports its snapshot. If the slot already exists, a temporary slot exports a fresh snapshot. This also handles retries after a failed snapshot. The publisher needs a free slot for this operation. A second connection imports the snapshot into a read-only repeatable-read transaction. COPY reads only the projected columns. DuckDB replaces all mapped targets and commits them with the consistent LSN in one transaction. A failed COPY leaves the prior targets and checkpoint intact.

`always` refreshes every target on each tick. `never` requires an existing slot and prepared targets. Without a local checkpoint, use `never` only when the targets already match the slot's confirmed position. The runtime records that position in DuckDB before streaming. If the slot has advanced beyond a saved checkpoint, the tick fails with `CheckpointMismatch`. Restore a consistent snapshot before resuming.

CDC always applies the published operations, including hard deletes and truncates. It ignores snapshot cursor watermarks and write dispositions. Every tick checks `exclude_columns` against the live, non-dropped user columns in `pg_attribute` for each configured table before streaming. Names are case-sensitive. A typo or case mismatch returns `InvalidSpec` in every snapshot mode, including `never` with an existing DuckDB checkpoint. This check also runs when the role audit is disabled. The applier projects insert, update, and identity tuples before binding them to DuckDB. It rejects excluded identity keys and ambiguous full-row matches. The publisher can still send excluded values over the wire unless the publication column list omits them.

### Feedback and lag

Each transaction commits its changes and checkpoint together. Read `main._archway_cdc_state` for the current checkpoint. This view uses the same durable row as the low-level applier. Between transactions, the client commits any newer keepalive LSN before acknowledging it. The client reports the committed LSN for all three feedback positions after a commit, when a keepalive requests a reply, and at the status interval. An interrupted transaction times out without advancing its checkpoint. A retry skips transactions already present in DuckDB.

The runtime checks slot lag before streaming, polls during long snapshots, and checks WAL positions during replication. A single transaction can exceed `max_wal_lag_bytes` because the client can acknowledge its changes only after the complete transaction commits in DuckDB. On `WalLagExceeded`, the client disconnects, discards pending changes, and leaves feedback at the last durable checkpoint. The error reports lag and limit in bytes. Retrying with the same limit can repeatedly hit the same transaction.

**A stopped consumer leaves the slot retaining WAL.** Inspect the slot on the publisher. The first byte count measures the gap the guard checks at startup. The second measures the WAL span back to the oldest position the slot still needs.

```sql
SELECT slot_name, database, active, restart_lsn, confirmed_flush_lsn,
       pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn) AS lag_bytes,
       pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn) AS retained_bytes
FROM pg_catalog.pg_replication_slots
WHERE slot_name = 'orders_sync';
```

To preserve the change history, check available publisher disk space and consumer memory, raise `max_wal_lag_bytes` above the observed lag within the supported range, and retry from the saved checkpoint. The applier buffers a whole transaction. Split future large writes into smaller commits where possible.

If the required WAL is gone or the slot must be abandoned to free disk, stop all consumers and verify the slot name, database and inactive status. Dropping the slot gives up the ability to replay its unconsumed history. After accepting that loss, an operator can run `SELECT pg_drop_replication_slot('orders_sync');` on the publisher. Run one tick with `snapshot_mode: "always"` to create the slot again and replace the mapped targets and checkpoint from one consistent snapshot. After it succeeds, restore the normal snapshot mode. Monitor publisher disk space and configure a server-side slot retention limit.

`PgCdcReceipt` serializes the slot and publication names, snapshot flag, start and committed LSNs in hexadecimal `X/Y` format, applied transaction count, insert, update, delete and truncate counts, lag in bytes, and status update count. Row counts cover newly applied WAL transactions. The receipt omits credentials and row data.

See the [PostgreSQL replication protocol](https://www.postgresql.org/docs/current/protocol-replication.html) and [pgoutput message formats](https://www.postgresql.org/docs/current/protocol-logicalrep-message-formats.html).

### Low-level applier

`pgoutput::decode` accepts one protocol-v1 plugin message after the WAL envelope. It handles Begin, Commit, Relation, Insert, Update, Delete, Truncate, Origin and Type.

Create a `cdc::CdcApplier` with a slot name and `DeleteMode`. Call `map_table` for each source relation and its existing DuckDB target. Pass messages to `apply_bytes` in order. On Commit, a successful receipt exposes `confirmed_lsn` and `replayed`. Acknowledge the publisher only after that commit succeeds. Effects and the slot's checkpoint in `main._archway_cdc_checkpoints` commit together. The signed `BIGINT` column stores all 64 LSN bits. The applier compares them as unsigned positions. Replaying a confirmed transaction skips its row changes.

`HardDelete` removes rows. `SoftDelete` timestamps `_archway_deleted_at` using the source commit time. Updates preserve unchanged TOAST fields. The decoder preserves binary tuple bytes. The applier handles binary booleans, bytea, int2/4/8, float4/8, text and varchar. Use text-format pgoutput for other types. Transaction memory grows with pending changes until Commit. For a new snapshot after soft deletes, use a fresh target or migrate the extra timestamp column first. Call `disconnect()` or drop the applier on stream loss. Resume from the durable checkpoint with fresh relation metadata.
