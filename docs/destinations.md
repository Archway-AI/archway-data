# Publishing DuckDB tables

Use `archway_data_destinations` for the router, requests, and receipts. Supply live clients from `archway_data_transports`. The CLI accepts these destinations in the manifest and in [publish targets](connectors.md#publish-after-sync).

## Destination interoperability matrix

Sync creates the local DuckDB tables and views. Publishers export base tables by default. For PostgreSQL, BigQuery, and Snowflake, add `--apply-compat-views` to `publish --live` or set `apply_compat_views` to `true` on a live publish target. The connector must use a raw REST pack with compatibility views enabled and no transform.

To review and apply the SQL yourself, generate `compat_views.sql` with `generate-source --dialect`. Set `--source-schema` to the published schema. The Shopify projections for upstream dbt tests are specific to DuckDB.

| Destination | Data and reader coverage | Configuration and transport |
| --- | --- | --- |
| DuckDB | Full local tables and compatibility views. Verified with a local DuckDB reader. | `raw_subdir`, `analytics_subdir` |
| PostgreSQL | [Loopback protocol tests](../crates/archway-data-transports/tests/postgres_live.rs) verify publishing, replay, and rollback. Compatibility view SQL uses `--dialect postgres`. | `dsn_env`, `schema_prefix`, `with_postgres_transport` |
| BigQuery | Parquet load and copy jobs. Compatibility view SQL uses `--dialect bigquery`. | `project`, `location`, `credential_env`, `with_bigquery_transport` |
| Snowflake | SQL API statements and staged tables. Compatibility view SQL uses `--dialect snowflake`. | `SnowflakeConfig`, `with_snowflake_transport` |
| ClickHouse | HTTP Parquet inserts into tables. No generated compatibility views. | `ClickHouseConfig`, `with_clickhouse_transport` |
| Apache Iceberg | Local Iceberg v2 tables with Parquet data and Avro manifests. Remote catalogs use the CLI lakehouse publisher with `--live`. | `catalog_uri`, `warehouse`, `credential_env` |
| Parquet Lake | Local, S3, R2, or GCS files. Read the committed `archway.parquet-manifest/1` before reading parts. | `ParquetLakeConfig`, `with_parquet_lake_transport` for object storage |
| Archway Parquet snapshot catalog (`ducklake`) | Versioned Parquet on a shared filesystem. Read snapshots through Archway's catalog API. Upstream DuckLake attachment is unsupported. | `catalog_dsn_env`, `data_path`, SQLite locally or `with_ducklake_catalog_transport` for PostgreSQL |

[Hosted CI](../.github/workflows/ci.yml) tests [ledger lease coordination](../crates/archway-data-ledger/tests/leases.rs) on live PostgreSQL 17. Cargo ignores this test by default. To run it locally against a disposable instance, set `ARCHWAY_LEASE_TEST_PORT` and run `cargo test --locked -p archway-data-ledger --test leases -- --ignored`.

The BigQuery and Snowflake entries describe the transports and generated SQL. Live warehouse execution of those views remains unverified.

## Routing and requests

`DestinationRouter::new(env)` takes a scoped `BTreeMap<String, String>`. Fields ending in `_env` name entries in this map. Never put credentials in endpoints, table names, paths, or run IDs. Use trusted endpoints and service account documents. The HTTP clients refuse redirects and accept plain HTTP only on loopback.

`route(&DestinationSpec)` handles manifest destinations. `route_extended(&ExtendedDestinationSpec)` also accepts the ClickHouse, Snowflake, and Parquet Lake configuration types. Wrap an existing spec in `ExtendedDestinationSpec::Manifest` for a mixed batch.

A local publisher reports `ActiveLocal`. A network publisher with its adapter reports `ActiveWithTransport`. A missing adapter yields `PreflightOnly`, and publishing fails. Preflight checks configuration and credentials without proving connectivity or permissions.

Build a `DestinationPublishRequest::new(connector, source_duckdb)`. The default selects every base table in `main` except dlt and native connector state tables. Set `source_schema` or use `with_tables` for a narrower selection. Names used in new SQL plans must match `[A-Za-z_][A-Za-z0-9_]{0,127}`. Each publish reads a pinned copy of the source and its WAL.

The default write mode is `Replace`. Use `with_write_mode(WriteMode::Append)` to add rows. Keep the same `publish_id` and source data across retries. A new request generates a new ID unless you call `with_publish_id`. IDs must match `[A-Za-z0-9_-]{1,64}`.

Receipts use `archway.destination-publish/1`. A committed replay sets `replayed` to true. The new publishers reject a reused ID with a conflicting request. A transport failure exposes a fixed operation and error class. A lost commit acknowledgement can produce `CommitUncertain`. Check the original ID before starting a different publish.

## SQL column mappings

| DuckDB | ClickHouse | Snowflake | Postgres |
|---|---|---|---|
| `TINYINT`, `SMALLINT`, `INTEGER` | `Int8`, `Int16`, `Int32` | `NUMBER(38,0)` | `smallint`, `smallint`, `integer` |
| `BIGINT`, `HUGEINT` | `Int64`, `Int128` | `NUMBER(38,0)` | `bigint`, `numeric(39,0)` |
| Unsigned integers | Corresponding `UInt8` through `UInt128` | `NUMBER(38,0)` | Wider signed type, then `numeric(20,0)` or `numeric(39,0)` |
| `DECIMAL(p,s)` | `Decimal(p,s)` | `NUMBER(p,s)` | `numeric(p,s)` |
| `FLOAT`, `DOUBLE` | `Float32`, `Float64` | `FLOAT` | `real`, `double precision` |
| `BOOLEAN` | `Bool` | `BOOLEAN` | `boolean` |
| `DATE` | `Date32` | `DATE` | `date` |
| `TIMESTAMP` | `DateTime64(6, 'UTC')` | `TIMESTAMP_NTZ` | `timestamp` |
| `TIMESTAMPTZ` | `DateTime64(6, 'UTC')` | `TIMESTAMP_TZ` | `timestamptz` |
| `VARCHAR`, `JSON` | `String` | `VARCHAR` | `text`, `jsonb` |

Nullable ClickHouse fields use `Nullable(T)`. Snowflake preserves `NOT NULL`. Other DuckDB types use ClickHouse `String` or Snowflake `VARCHAR`. Snowflake cannot store integers requiring 39 decimal digits in `NUMBER(38,0)`. ClickHouse timestamps have microsecond precision.

## ClickHouse

Set `endpoint_url`, `database`, and `password_env`. The optional `username_env` defaults to the ClickHouse user `default` when omitted. `compression` selects `zstd` (default) or `none` for Parquet. The default `table_engine` is `MergeTree()` with an empty sorting key. Other choices are `Log()`, `TinyLog()`, and `StripeLog()`. Use a database that supports [atomic table exchange](https://clickhouse.com/docs/sql-reference/statements/exchange).

`LiveClickHouseTransport::new()` uses Basic authentication and streams each file to the [HTTP interface](https://clickhouse.com/docs/interfaces/http) with `INSERT INTO ... FORMAT Parquet`. The exporter represents 128-bit integers as decimal strings to preserve precision. Source table names must avoid `__stage_` and `_archway_publish_journal`.

The journal records the connector, publish ID, table, request fingerprint, row count, and commit time. A retry skips committed tables. Replacement loads a stage, exchanges the target and stage, records the journal row, and drops the old table. Append inserts into the target. Both modes reserve a unique stage before writing.

An append or table exchange commits separately from its journal write. If the publisher loses the response to an append, it returns `CommitUncertain`. When the journal lacks the entry, the reservation blocks another insert. Inspect the target, stage, and journal before resolving that reservation. Never discard a reservation while the original writer may still be active. Serialize publishes to the same tables. Different connectors using the same database and table name share that table.

## Snowflake

Set `account` to a locator or organization-account identifier. Set `warehouse`, `database`, `schema`, and `user_env`. The optional `role` selects a role. Warehouse, database, schema, and role use uppercase names. Table and column names preserve case. Use `endpoint_override` for a trusted private origin or a loopback test.

Choose exactly one credential source.

- `private_key_pem_env` holds an unencrypted RSA private key in PKCS#8 or PKCS#1 PEM format. The adapter signs an RS256 JWT with the uppercase account and user and the SHA-256 fingerprint of the public key.
- `oauth_token_env` holds an OAuth bearer token.

`LiveSnowflakeTransport::new()` submits SQL API v2 statements and polls accepted handles. The delay starts at 100 ms and doubles up to 2 seconds. The default deadline is 900 seconds per statement, including all waits and requests. Use `with_poll_timeout` to change it. The publisher checks `_ARCHWAY_PUBLISH_JOURNAL` and binds text values in batches of up to 500 rows. Reserve the `_ARCHWAY_STAGE_` prefix for transient stages.

Append and journal DML share [one SQL API transaction request](https://docs.snowflake.com/en/developer-guide/sql-api/using-transactions). Replace uses [SWAP WITH](https://docs.snowflake.com/en/sql-reference/sql/alter-table) before the journal transaction. The published table takes the staged object's transient status and grants. [Snowflake commits DDL independently](https://docs.snowflake.com/en/sql-reference/transactions). A failed replacement can leave some tables swapped. Reconcile retained stages and retry with the same ID and input. Serialize writers to the same targets.

## Partitioned Parquet Lake

Set `base_uri` to a local directory or a bucket with an optional prefix. By default `partition_by_date` is true and `compression` is `zstd`. Other codecs are `snappy` and `uncompressed`.

| URI | Credentials and endpoint |
|---|---|
| `file:///absolute/path` | No credentials. Local writes refuse symlinks and publish owner-only files atomically. |
| `s3://bucket/prefix` | `access_key_env`, `secret_key_env`. Optional `region` defaults to `us-east-1`. Set `endpoint_url` for an S3-compatible origin. |
| `r2://bucket/prefix` | Same key variables. Supply the R2 account origin in `endpoint_url`. Region defaults to `auto`. |
| `gs://bucket/prefix` | `gcs_credential_env` holds service account JSON. The OAuth exchange uses the storage read/write scope. |

`LiveParquetObjectTransport::new()` signs S3 and R2 requests with SigV4. GCS uses the JSON media upload API. Both use conditional creation. The layout under the base URI is

```text
<connector>/<table>/dt=YYYY-MM-DD/publish_id=<id>/part-0000.parquet
<connector>/_archway_manifests/<id>.json
```

The UTC date comes from the initial publish. Disable date partitioning to omit the `dt` component. The immutable `archway.parquet-manifest/1` lists table names, URIs, row counts, sizes, and SHA-256 checksums. The manifest is the commit point. Consumers apply its write mode to replace or extend their logical table. Old files remain available. Never infer committed data by listing the parts.

A retry verifies the manifest against a fresh export and reads each stored part to verify size and SHA-256. Matching parts require no upload. An interrupted write can leave unreferenced parts, which a retry reuses only if they match.

## Archway Parquet snapshot catalog

The manifest and CLI keep the destination kind `ducklake`. Both SQLite and PostgreSQL store Archway's versioned Parquet snapshot catalog in `ducklake_snapshots`, `ducklake_tables`, `ducklake_data_files`, and `ducklake_schema_columns`. The existing `warnings` list in each publish receipt includes `catalog_format: archway-parquet-snapshot/1`. This note also appears on successful commits and replays.

The upstream DuckLake SQL catalog uses different tables, including `ducklake_metadata`, `ducklake_snapshot`, and `ducklake_data_file`. Archway does not implement that schema. Standard DuckLake `ATTACH` support requires the upstream schema and verification with an independent DuckLake reader.

`data_path` must be a shared local filesystem path for all readers and writers. Both catalogs reference immutable Parquet files at `data/<connector>/<table>/<sha256>.parquet`. Set the variable named by `catalog_dsn_env` to one of these values.

- `local` or `sqlite:` uses `ducklake_catalog.sqlite3` under the data root. `sqlite:///absolute/path` selects a catalog file. SQLite retains its existing behavior of creating a new snapshot on each call, including repeated IDs.
- `postgres://` or `postgresql://` selects PostgreSQL. Pass the same scoped DSN to `LivePostgresDuckLakeCatalog::connect` with `PostgresLiveConfig`. Default connection settings require verified TLS outside loopback.

PostgreSQL serializes snapshot allocation with a transaction advisory lock. A single transaction checks the connector and publish ID, inserts the snapshot, registers tables and columns, and records files. Replace retires prior active files for the selected tables. Append leaves prior files active. Replaying the same fingerprint returns the original snapshot.

Use `list_snapshots`, `snapshot_files`, or `reader().snapshot_row_count` for inspection. A file is visible from its beginning snapshot up to, but excluding, its ending snapshot.

## Other manifest destinations

- Native DuckDB reports resident tables and the pinned file digest. It refuses append.
- Local Iceberg writes Parquet, Avro manifests, and a namespace commit. It accepts replace only. Small integers promote to Iceberg int, unsigned 32-bit integers to long, and JSON to string. Timestamp variants use microsecond precision. The CLI uses the lakehouse publisher for remote Iceberg with `--live`.
- Postgres reads a DSN from `dsn_env`. It stages rows under `<schema_prefix>_<connector>` and commits the data change and fingerprinted journal entry together.
- BigQuery reads inline credential JSON or an absolute credential file path from `credential_env`. It loads Parquet into staging tables in the connector dataset. Deterministic load and copy job IDs let retries skip completed copies.

## Auto-publish batches

Call `publish_to_targets(connector_name, source_duckdb, run_id, &targets, &mut router)`. Give each `PublishTarget` a unique nonempty `name`, a `spec`, a `write_mode`, an optional list of `tables`, and a `required` flag.

Each publish ID starts with up to 31 sanitized characters from `<run_id>_<name>`. An underscore and 32 hexadecimal digits from SHA-256 follow. The hash input includes the byte length of the run ID so underscores in either field cannot obscure the boundary. Keep run IDs and target names stable across retries.

Earlier versions used plain IDs for short, valid names. Finish outstanding retries with the original IDs before switching versions. A new ID can cause a second append.

The batch runs targets in order. Each target pins its own source snapshot and commits independently. Keep the source stable for the duration of a batch when the targets need identical data. New adapters can serve multiple routes on the same router. The existing Postgres and BigQuery builders supply one transport for the next route of that kind.

The `archway.auto-publish/1` report contains each target's ID, success flag, receipt or error, success and failure counts, and total elapsed milliseconds. Any failed required target makes `all_required_ok` false. A failure never rolls back earlier targets or prevents later attempts.
