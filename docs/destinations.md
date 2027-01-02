# Publishing DuckDB tables

Use `archway_data_destinations` for the router, requests, and receipts. Supply live clients from `archway_data_transports`. The CLI accepts these destinations in the manifest and in [publish targets](connectors.md#publish-after-sync).

## Destination interoperability matrix

Sync creates the local DuckDB tables and views. Publishers export base tables by default. For PostgreSQL, BigQuery, and Snowflake, add `--apply-compat-views` to `publish --live` or set `apply_compat_views` to `true` on a live publish target. The connector must use a raw REST pack with compatibility views enabled and no transform.

To review and apply the SQL yourself, generate `compat_views.sql` with `generate-source --dialect`. Set `--source-schema` to the published schema. The Shopify projections for upstream dbt tests are specific to DuckDB.

[Parquet Lake](#partitioned-parquet-lake) writes to local files, S3, R2, or GCS. Use `publish --live` for object storage and remote Iceberg REST catalogs. A Glue-backed catalog needs a compatible Iceberg REST endpoint. The CLI does not sign catalog requests with SigV4.

### Destination atomicity and independent reader matrix

A failed publish can leave visible changes. For a retry, keep the same publish ID and input. The [warehouse tests](../crates/archway-data-destinations/tests/warehouse_transports.rs) use in-memory BigQuery and Snowflake transports. They verify the statements the transport accepts and the state of the mock tables. Live SQL execution and independent readers for those two services remain unverified.

| Destination | What becomes visible and when | Reader and recovery evidence | Configuration |
| --- | --- | --- | --- |
| DuckDB | Native publish reports tables and a digest from a pinned copy of the resident database. It has no separate table or view swap. | Python DuckDB queries the demo tables and compatibility views. CI also opens the outputs with DuckDB 1.4.5. | `raw_subdir`, `analytics_subdir` |
| PostgreSQL | One transaction commits table changes, requested view changes and the journal entry. A failed view rolls back the replacement. | A [separate PostgreSQL 17 client](../crates/archway-data-transports/tests/postgres_live.rs) reads the table and view. The total stays at 9.99 on failure and reaches 25.10 on retry. Replaying the ID preserves both rows. | `dsn_env`, `schema_prefix`, `with_postgres_transport` |
| BigQuery | Each table copy commits separately. The dataset and view statements run sequentially after the copies. | The first view statement succeeds before the second fails. The mock confirms that retry reapplies both views without repeating appends. | `project`, `location`, `credential_env`, `with_bigquery_transport` |
| Snowflake | Each replacement swap commits separately. Append and journal writes share a transaction. View statements run after the journal commit. | The mock retains both swapped tables and the first view statement on failure. Retry reapplies both views without reloading the tables. | `SnowflakeConfig`, `with_snowflake_transport` |
| ClickHouse | A table exchange or insert commits separately from its journal entry. A missing acknowledgement can require manual inspection. | Transport tests cover the protocol. No compatibility views or independent live reader here. | `ClickHouseConfig`, `with_clickhouse_transport` |
| Parquet Lake | The immutable publish manifest commits the set of parts. Unreferenced files can remain after failure. | A fresh DuckDB connection reads the local manifest's Parquet part and checks the schema, four distinct orders and a total of 153.75. | `ParquetLakeConfig`, `with_parquet_lake_transport` for object storage |
| Apache Iceberg v2 | Local readers follow the atomic namespace pointer in `current.json`. Per-table version hints can lag. A publish interrupted before that pointer moves leaves its `v<N>.metadata.json` behind as an orphan. | The test reads the table as a standard Iceberg v2 reader, without `current.json` or any `archway.*` property. It takes the metadata version from `version-hint.text`, picks the snapshot, decodes the Avro manifest list and each manifest, and queries only the Parquet files they list. It checks field IDs, row counts and `DECIMAL(12,2)` totals for the first snapshot (four orders, 153.75) and the replacement (five orders, 155.00). After an interrupted publish the hint still resolves the replacement. A reader that takes the highest metadata file instead of the hint would read the uncommitted snapshot. The [external reader CI job](#independent-iceberg-reader-in-ci) repeats this with pinned PyIceberg 0.12.0 against tables the `archway-data` binary publishes. Remote REST catalogs need live credentials and stay unverified by an external engine. | `catalog_uri`, `warehouse`, `credential_env` |
| Archway Parquet snapshot catalog (`ducklake`) | One SQLite or PostgreSQL transaction registers references to immutable files. SQLite creates a snapshot on each call. PostgreSQL replays a matching ID. | [Archway catalog tests](../crates/archway-data-destinations/tests/ducklake.rs) check snapshot visibility and time travel. Upstream DuckLake attachment is unsupported. | `catalog_dsn_env`, `data_path`, `with_ducklake_catalog_transport` for PostgreSQL |

Both mock failures return `apply_compat_views` with `PermissionDenied`. Check the tables and earlier views before assuming that a failed publish left the destination unchanged.

### Independent Iceberg reader in CI

The `iceberg-external-reader` job in [CI](../.github/workflows/ci.yml) reads local Iceberg v2 tables with PyIceberg instead of project code. [`examples/iceberg_external_verify`](../examples/iceberg_external_verify) pins `pyiceberg[pyarrow]==0.12.0` and `pyarrow==27.0.0` with every transitive dependency hash-locked, and installs wheels only. `verify_iceberg.py` publishes three generations with `archway-data publish --live` to a `file://` catalog, then opens the table directory with `StaticTable.from_metadata`. PyIceberg follows `version-hint.text` to the metadata file, the Avro manifest list, the Avro manifests and the Parquet files. The script never parses Avro and never reads `current.json`, a receipt or an `archway.*` property to decide what to read. It checks four scenarios.

| Scenario | What PyIceberg must read |
| --- | --- |
| Current snapshot | Five rows, the seven column names, Iceberg types (`long` required, `int`, `decimal(12,2)`, `timestamp`, `boolean`, `string`) and their Arrow types, and `sum(total_price)` exactly `Decimal("155.00")`. |
| Time travel | `scan(snapshot_id=...)` returns three orders totalling 60.75 for generation 1 with its original schema, and five orders totalling 155.00 for generation 2, where order 1002 changed from 20.25 to 40.50. |
| Schema evolution | Generation 3 adds the optional `channel_tag` column under a new field ID, keeps every earlier field ID and preserves the generation 2 rows. |
| Interrupted publication | The publisher is stopped at its `BeforeNamespaceCommit` fault point, leaving a newer `v<N>.metadata.json` that `version-hint.text` does not reference. PyIceberg still reads generation 3. Opening the orphan directly would read seven uncommitted orders totalling 999.99. The next `publish` commits past the orphan. |

The fault point has no CLI flag, so the `iceberg_external_fixture` example in `archway-data-destinations` runs the same publisher library for the interrupted generation. It also writes the synthetic source DuckDB files with the DuckDB library the binary links. To run the check locally:

```sh
cargo build --locked -p archway-data-cli --bin archway-data
cargo build --locked -p archway-data-destinations --example iceberg_external_fixture
python3.12 -m venv /tmp/pyiceberg && /tmp/pyiceberg/bin/python -m pip install \
  --only-binary=:all: --require-hashes --no-deps -r examples/iceberg_external_verify/requirements.txt
/tmp/pyiceberg/bin/python -I -B examples/iceberg_external_verify/verify_iceberg.py \
  --archway-data target/debug/archway-data --fixture target/debug/examples/iceberg_external_fixture
```

### Post-publication verification

Capabilities describe what a destination can leave visible. `post_publish_verification` records what one attempt did leave visible. A successful `archway.destination-publish/1` receipt carries it, and `DestinationBackend::post_publish_verification()` returns it after a failure. In an `archway.auto-publish/1` report, a failed target carries it next to its `error`. Receipts journaled before this field existed still deserialize. The field holds table names and fixed text only.

| Field | Meaning |
| --- | --- |
| `verification_mode` | How the outcome was established (see below). |
| `verified_tables` | Tables this publish committed and verified. |
| `visible_before_failure` | Tables that became visible to destination readers before the failure. |
| `uncommitted_or_pending` | Tables that did not commit, or whose commit outcome is unknown. |
| `manual_intervention_required` | An operator must inspect the destination before retrying. |
| `recovery_steps` | Ordered recovery steps. Empty after a verified publish. |

| Kind | Mode after success | What a failure reports |
| --- | --- | --- |
| `postgres` | `transactional_readback` | `no_visible_change` after a rollback. A lost `COMMIT` acknowledgement lists every table as pending and requires inspection. When a replay of a committed publish ID loses the `COMMIT` of its compatibility views, the tables stay visible, `compat_views` is pending, and the operator inspects the views and reruns `publish --live --apply-compat-views`. |
| `bigquery` | `load_row_count_and_job_journal` | Tables whose copy job committed are visible. The rest are pending. A lost copy acknowledgement that job history cannot reconcile requires inspection. |
| `snowflake` | `staged_journal_transaction` | A failed stage load changes nothing. A failed replacement commit lists every table as pending and requires inspection, because each `SWAP` commits on its own. Recovery steps name only the tables whose stage was retained. Each attempt uses its own stage names, so a later publish never replaces a retained stage. Tables stay visible when a view statement fails. |
| `clickhouse` | `per_table_journal` | Earlier tables are visible. A table exchanged or appended without its journal row is pending and requires inspection. |
| `iceberg` (local) | `metadata_and_journal` | Before the namespace commit nothing is visible and the new files are orphans. After it, tables whose `version-hint.text` moved are visible and lagging tables are pending until the next publish rolls them forward. |
| `parquet_lake` | `manifest_and_part_digest` | Nothing is visible until the manifest commits. An uncertain manifest write lists every table as pending and requires inspection. |
| `ducklake` | `catalog_transaction` | A failure before the catalog transaction commits reports `no_visible_change`, because that transaction registers every table or none. A failure after the commit, in a checkpoint, permission or directory sync step, lists every table as visible. A lost commit acknowledgement lists every table as pending and requires inspection of `ducklake_snapshots`. |
| `duckdb` | `pinned_source_digest` | Not applicable. |

A failure that leaves something visible or uncertain reports `unverified_partial`. A failure that leaves nothing visible reports `no_visible_change`. When a publisher reports no progress, such as the remote Iceberg publisher, an auto-publish report derives the evidence from the destination's capabilities and lists every requested table as pending. The [adapter tests](../crates/archway-data-destinations/tests/post_publish_verification.rs) inject partial failures into the BigQuery, Snowflake, ClickHouse, Iceberg and PostgreSQL publishers and check each field.

### Machine-readable capabilities

Each `archway.destination-publish/1` receipt carries `destination_capabilities` for its destination, including each target receipt inside an `archway.auto-publish/1` report and a replayed publish. `capabilities_for_spec` in `archway_data_destinations` returns the same values for a manifest destination without a publish. `capabilities_for_kind` takes only the kind, so for `iceberg` it describes the local filesystem catalog. `visible_steps` lists the steps of one publish that become visible separately, in order. A failure can leave every earlier step visible. `supports_idempotent_retry` is true only when repeating a committed publish ID with the same input never duplicates rows. `supports_compat_views` is true for the publishers that accept `apply_compat_views`.

| Kind | `atomicity_scope` | `visible_steps` | `recovery_mode` | `supports_idempotent_retry` | `supports_compat_views` |
| --- | --- | --- | --- | --- | --- |
| `duckdb` | `resident_database_no_swap` | `resident_tables_reported` | `rerun_publish` | true | false |
| `postgres` | `single_transaction_tables_and_views` | `tables_views_and_journal_commit` | `rolled_back_retry_same_publish_id` | true | true |
| `bigquery` | `per_table_load_then_views` | `table_copy_per_table`, `dataset_and_view_statements` | `retry_same_publish_id` | true | true |
| `snowflake` | `staged_copy_then_views` | `replacement_swap_per_table`, `append_and_journal_transaction`, `view_statements` | `retry_same_publish_id` | true | true |
| `clickhouse` | `data_and_journal_separate_commits` | `table_exchange_or_insert`, `journal_entry_per_table` | `inspect_destination_then_retry_same_publish_id` | false | false |
| `iceberg` (local filesystem catalog) | `per_table_version_hint_and_namespace_commit` | `data_and_metadata_files`, `namespace_commit_pointer`, `version_hint_per_table` | `next_publish_rolls_forward_version_hints` | false | false |
| `iceberg` (remote REST catalog) | `per_table_rest_commit_with_journal` | `namespace_created_if_missing`, `empty_table_created_if_missing`, `parquet_and_manifest_upload_per_table`, `durable_journal_entry_per_table`, `rest_catalog_commit_per_table` | `journal_and_snapshot_history_reconciliation` | true | false |
| `ducklake` | `single_catalog_transaction` | `immutable_data_files`, `catalog_snapshot_transaction` | `retry_publish` | false | false |
| `parquet_lake` | `immutable_publish_manifest` | `parquet_parts`, `publish_manifest` | `retry_same_publish_id_unreferenced_parts_may_remain` | true | false |

ClickHouse reports no idempotent retry because a table can commit without its journal row.

The two Iceberg rows differ by `catalog_uri`. A `file://` catalog that names the absolute warehouse path is the local filesystem catalog, and it is the only local form a manifest accepts. Manifest validation rejects an empty `catalog_uri`. Only Rust code that builds a `DestinationSpec` directly can pass one, and the backend treats it as the local catalog too. The local catalog writes data and metadata files, moves the namespace pointer in `current.json`, then updates each table's `version-hint.text`. It adds a snapshot on every publish, also when the publish ID repeats, so it reports no idempotent retry. An `http://` or `https://` catalog, with the scheme in any letter case, is a remote REST catalog, published with `publish --live`. It creates the namespace if missing. Then for each table it creates a missing table empty, uploads the Parquet file, manifest and manifest list, records the attempt in the durable journal under `state_root/publish-journals/`, and commits through the catalog. Tables commit one at a time, so a failure can leave earlier tables committed, a new table empty, and uploaded files unreferenced. A retry with the same publish ID and input reconciles the journal against each table's snapshot history and replays a committed table without uploading or committing again. Remote Iceberg supports `write_mode` `replace` only.

The `ducklake` SQLite catalog also adds a snapshot on every call, and only its PostgreSQL catalog replays a publish ID.

[Hosted CI](../.github/workflows/ci.yml) runs five compatibility tests and the [lease test](../crates/archway-data-ledger/tests/leases.rs) on PostgreSQL 17. Cargo ignores them by default. To run them locally, use a disposable server on loopback with the `lease_test` role and the `postgres` database. Adjust the port if needed.

```sh
ARCHWAY_LEASE_TEST_PORT=5432 cargo test --locked -p archway-data-ledger --test leases -- --ignored
ARCHWAY_COMPAT_TEST_PORT=5432 cargo test --locked -p archway-data-transports --test postgres_live -- --ignored
```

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
