# Changelog

This project follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/)
and [Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.5.0] - 2027-01-02

### Added

- `archway-data sql`, `tables`, and `generations` query a connector's DuckDB
  read-only, list its tables and compatibility views, and list the raw
  generations in the ledger. The MCP tools `data_commerce_metrics` and
  `data_generate_from_openapi` return per-currency commerce metrics (exact
  `DECIMAL(18,4)` Shopify totals, ad spend, and MER, while
  `attributed_ad_revenue` and `blended_roas` inherit upstream `DOUBLE`
  precision from `google_ads.conversions_value` listed in
  `approximate_source_fields` when Google Ads is blended)
  and preview or write OpenAPI-generated packs. (#41)
- The read-only dashboard serves the `/studio` commerce and migration
  cockpit. `demo --open` serves the dashboard and opens `/studio` in the
  default browser. (#42)
- `archway-data shadow-diff` compares an Archway DuckDB snapshot with a
  reference export by key and daily money total per currency. It issues an
  `archway.shadow-diff/1` certificate bound to both file digests. The
  [7-day runbook](docs/migrating-from-fivetran.md) covers a Shopify
  cutover from Fivetran. (#44)
- A warehouse test reads published Iceberg tables as a standard v2 reader
  through `version-hint.text` and the Avro manifest list and manifests. Every
  `archway.destination-publish/1` receipt carries spec-aware
  `destination_capabilities` for all eight destination kinds. (#45)
- The Stripe pack sweeps balance transactions over a configurable lookback
  of 1 to 3,650 days (default 90). A query lists financial objects that can
  still settle. `replace_window` streams report the effective time zone and
  replaced days, so Google Ads and GA4 receipts show window mismatches.
  (#45)
- The compatibility matrix reports each pack's capabilities and pinned API
  revision. A test runs the documented quickstart commands against the
  built binary. (#45)
- The Shopify pack loads immutable `order_sales_agreements` and nested
  `order_sales`. `fct_shopify_financial_events` books `ORDER` and
  `ORDER_EDIT` agreements on `happened_at` and fails closed on incomplete
  agreements. (#46)
- Shopify live probes check `2026-10` capabilities per stream.
  `abandoned_checkouts` needs `read_orders` with
  `manage_abandoned_checkouts`, and `locations` accepts `read_locations` or
  `read_markets_home`. A fixed read-only GraphQL query fails closed with
  `shopify_capability_denied` on `ACCESS_DENIED`. (#46)
- Reconcile receipts report a `verification_level` of
  `financially_verified`, `coverage_verified`, `internally_consistent`, or
  `unverified`. A stale Shopify reference count fails closed. (#46)
- Five DTC preview packs (`attentive`, `yotpo`, `okendo`, `pinterest_ads`,
  and `snapchat_ads`) bring the native catalog to 31. The 16-pack
  `shopify-dtc` bundle includes them. `archway-data-bench --shopify-e2e
  --markdown` prints a Markdown report. (#47)
- `archway-data verify-contents` writes `archway.content-verification/1`.
  It pins the raw DuckDB SHA-256 and file metadata before and after reading.
  Per table it reports row counts, key duplicates and NULLs, a row content
  digest, native and Fivetran SCD2 history checks at UTC nanosecond
  precision, and `DECIMAL(38,6)` money totals per currency. It prints no
  row values or raw keys. (#50)
- The MCP tool `data_shadow_diff` runs the shadow comparison on two
  databases confined inside `work_root`, bringing the server to 14 tools.
  (#50)
- Release builds publish a deterministic SPDX 2.3 SBOM with checksums. On
  macOS, CI installs, tests, and uninstalls the Homebrew formula through a
  local tap. (#50)
- [docs/upstream-dbt-contract.json](docs/upstream-dbt-contract.json)
  (`archway.upstream-dbt-contract/1`) declares all 51 populated Fivetran
  compatibility views across Shopify, Stripe, and Klaviyo and verifies them
  against Cycle 1 and Cycle 2 dbt builds and documentation in CI. (#52)
- `archway-data-bench --soak` (`archway.soak-bench/1`) runs multi-cycle
  incremental Shopify syncs with upstream mutations, HTTP 429 and 500 fault
  injection, `SIGKILL` recovery on two separate cycles, rollback verification,
  forward re-sync timing, resource amplification reporting, and exact dataset
  equality against a clean reference sync. (#53)
- The `archway-data setup` wizard titles the `shopify-dtc` bundle. The
  [agents and ecosystem guide](docs/agent-and-ecosystem.md) documents all
  14 MCP tools, client configuration, and file contracts. `SKILL.md`
  covers v0.5.0. (#54)
- The Shopify executor pages `SalesAgreement.sales` by agreement ID and
  cursor when an agreement has more than 89 sales. It writes the agreement
  and its `order_sales` rows only after the collection completes. A failed
  page, repeated cursor, or exhausted page budget fails the sync. (#55)
- Reconcile accepts a truncated Shopify refund snapshot only after a
  completed `order_adjustments` traversal whose terminal page records a
  matching distinct adjustment count. (#55)
- The Stripe `balance_transactions` sweep widens automatically to the oldest
  transaction with `status = 'pending'`, up to 3,650 days behind the cursor.
  The receipt's `stripe_sweep_freshness` records the unresolved counts,
  floors, and whether the window widened. (#55)
- [docs/compatibility-matrix.md](docs/compatibility-matrix.md) and its
  JSON version attribute each pack's verification level and verified
  streams, plus any recorded commit SHA or pinned API revision where
  available. (#55)
- `archway-data-bench --soak --extended` runs 24 cycles with 4 `SIGKILL`
  recoveries and read-only and blocked-directory disk failure drills. Each
  cycle records `cycle_metrics`, and the run enforces `resource_budgets`.
  Soak and `--shopify-e2e` reports embed `provenance` with `git_commit`,
  `git_dirty`, `cli_binary_sha256`, and `bench_binary_sha256`. (#56)
- Reconcile adds `period_currency_money_parity`, which compares
  per-period, per-currency money totals within an exact decimal tolerance,
  and `identity_coverage_parity`, which compares identifier sets exactly.
  `reconcile.reference_metadata` binds a DuckDB reference file by
  `reference_sha256` or `reference_sha256_env`; a BigQuery reference has no
  file digest. `reconcile --strict` and MCP `data_reconcile {"strict": true}`
  require `financially_verified`: `mismatch` and `error` stay, and `ok` or
  `skipped` becomes `unverified`. Configured checks below the grade list
  `financial_certification_gaps`; a connector with no configured checks
  returns `unverified` without them. (#57)
- `verify-contents` reports expected table `coverage` from the
  `rest_source` spec. A missing root or nested child table fails with exit
  1. (#57)
- `shadow-diff` and `data_shadow_diff` report `coverage` for requested,
  compared, and omitted tables and one-sided money columns.
  `--allow-partial` or MCP `allow_partial` accepts a matching partial
  comparison as `ready_to_cutover_partial`. (#57)
- The `iceberg-external-reader` CI job reads published Iceberg v2 tables
  through hash-locked `pyiceberg==0.12.0` and `pyarrow==27.0.0`, covering
  snapshots, time travel, schema evolution, and an orphaned metadata file.
  (#58)
- Destination receipts carry `PostPublishVerification` evidence from every
  adapter, including per-table visibility, uncommitted or pending work, and
  recovery steps. Snowflake stages are run scoped and retained after a
  failed replace. A stage `DROP TABLE` without a confirmed outcome, or a
  poll failure after Snowflake accepts a statement, is recorded as
  uncertain. The production `AutoPublisher` forwards the routed evidence.
  (#58)
- Releases emit a deterministic in-toto SLSA provenance statement and attest
  assets with SHA-pinned `actions/attest-build-provenance`. Release
  verification runs the packaged `archway.worker-rpc/1` worker, compares
  `SKILL.md` with the live MCP `tools/list`, and drills the packaged CLI
  workflows. (#58)

### Changed

- `generation.rs` owns generation promotion and recovery for sync,
  backfill, publish, `erasure verify-legacy-key`, and the webhook flush.
  Stage removal is strict, so an unremovable stage keeps its promotion
  intent and fails the caller. (#43)
- `migrate --assess` reports `blocked_history_gaps` while a Fivetran
  history-mode table lacks an SCD2 profile.
  `--accept-prospective-history` accepts gaps that an SCD2 profile covers
  from cutover on. (#43)
- Reconcile reads paginated `order_adjustments` rows, so refunds with more
  than 100 adjustments reconcile. The embedded first-100 snapshot remains a
  fail-closed fallback. (#46)
- Google Ads and GA4 `replace_window` streams check discovered provider
  time zone metadata before deleting rows. `timezone_mismatch_policy`
  defaults to `fail_closed`, so a discovered zone that disagrees with the
  configured zone now stops the report load and keeps the previous rows.
  When the provider returns no time zone metadata, the replacement proceeds
  in the configured zone. Set the IANA zone in `GOOGLE_ADS_TIMEZONE` or
  `GA4_TIMEZONE`, or opt into `use_discovered` or `warn_only`. (#55)
- `financially_verified` now requires independent period, currency, and
  identity parity with fresh reference provenance. A scalar count and sum
  caps a receipt at `coverage_verified`. (#57)
- The CLI splits `migrate/` and `publish/` into modules by responsibility.
  (#49)
- The Homebrew formula test checks `--version`, an offline quickstart, and
  the installed `SKILL.md` and worker files. (#50)

### Fixed

- `init --dir` accepts macOS temporary directories under `/var/folders`
  and `/tmp`. Symlinks below those system roots are still refused. (#50)
- `sql` and `tables` timeout tests run under a subprocess watchdog. (#50)

### Tests

- A real-subprocess test kills a Shopify `inventory_items` to
  `inventory_levels` fan-out sync with `SIGKILL` at 12,001 parents. The
  production file stays byte-identical, and the resumed sync loads exactly
  12,001 items and levels. (#50)

## [0.4.0] - 2027-01-01

### Added

- The loopback `setup` wizard creates a project, checks credentials, and
  runs the first sync. `demo --force` checks the demo marker before it
  resets a directory. (#23)
- `mcp install` configures Claude Code, Claude Desktop, Cursor, and Codex.
  MCP tools and resources expose schemas, freshness, reconciliation, and
  read-only SQL queries. (#24)
- The [Shopify benchmark](docs/benchmarks.md#shopify-scale-load-benchmark)
  loads 100,000 synthetic orders and checks exact totals in DuckDB and
  Parquet. The savings estimator compares costs using monthly active rows. (#25)
- `publish --live --apply-compat-views` installs enabled compatibility views
  for raw REST packs in PostgreSQL, BigQuery, and Snowflake. (#27)
- The Shopify webhook receiver verifies signatures, queues deliveries on
  disk, and handles local customer erasure. The [deployment guide](deploy/README.md)
  covers persistent storage and separate compliance handlers. (#28)
- `generate-source --from-openapi` drafts packs from local JSON or YAML.
  Shopify bulk imports can read child rows before their parents. (#29)
- `migrate --assess` reports connector coverage and cutover steps without
  writing a project. Native REST backfills split truncated date windows
  and resume from completed chunks. (#31)
- The `shopify-plus` bundle includes 11 connectors. Five preview packs
  bring the native catalog to 26. The CLI and MCP list each pack's
  [verification tier](docs/connectors.md#connector-certification-matrix). (#32)
- Native REST syncs write the production raw DuckDB file only after a
  complete, accepted load. Each sync extracts into a private `0600` copy,
  `<stem>.resume.duckdb`, bound to the production generation, source spec
  and account. The ledger records each promoted raw generation with its
  digest, account and spec digest. `sync --allow-truncated` now loads an
  isolated preview (`--preview-dir`, default `<work_root>/preview`) that
  never touches production data, freshness, failure counts, the ledger's
  run history or publish targets. (#38)
- Child streams that fan out over parents with `write_disposition` `merge`
  or `insert_only` (including `replace_by_parent` children) and no
  `replace_window` keep a durable worklist and commit every 250 parents. An interrupted or failed sync resumes with the
  unfinished parents and matches an uninterrupted run. `replace_by_parent`
  replaces each parent's children in the transaction that marks it done.
  Shopify child streams set no `max_parents` limit. `max_parents` and
  `max_pages` accept up to 1,000,000. (#38)
- Backfills stage every chunk in a durable `<stem>.backfill.duckdb`, bound by
  `<stem>.backfill.json` to the production state, spec and account. They
  replace production once, when the whole range is complete, through a
  durable `<stem>.promote-intent.json` that later syncs, backfills and
  `publish` reconcile. A day that still hits a cap is bisected into sub-day
  intervals (12 hours down to one minute) that persist across restarts.
  Chunk completions bind to the spec digest and account. (#38)
- Standalone `publish` of a `rest_source` raw database verifies it against the
  last complete generation in the ledger, refuses a WAL sidecar, and
  publishes a private snapshot with the verified digest. It fails closed
  without a ledger record. `--allow-unverified-generation` overrides the
  check. (#38)
- The Shopify webhook records `customers/redact` erasures in a salted
  registry inside the raw database. REST syncs and backfills drop erased
  customers and scrub personal data on orders, refunds, fulfillments and
  abandoned checkouts before insert. An account change starts a fresh
  database that keeps only the registry. (#38)
- `erasure verify-legacy-key --manifest <path> --connector <name>
  --customer-id <id> [--secret-env SHOPIFY_WEBHOOK_SECRET]` verifies the
  webhook secret behind legacy `_archway_erasure_log` receipts. REST syncs of
  a database with such receipts fail closed until it succeeds. The command
  reads the secret only from the environment, takes the connector lock and
  the raw database's writer lock, checks that the secret reproduces the
  named customer's receipt, records a key verifier that holds no personal
  data, and records the new raw generation. It prints neither the secret
  nor the customer ID. A wrong secret exits 1 and leaves the database
  unchanged. Later syncs with the secret set migrate the legacy receipts
  into the salted registry. (#40)
- While a backfill-enabled `rest_source` has pending backfill work (never
  seeded, chunks outstanding, or a staged backfill awaiting promotion),
  scheduled `sync` and daemon ticks skip its live sync with
  `"status":"skipped","reason":"backfill_in_progress"`, so a fresh project
  backfills from the first tick instead of running an oversized live sync.
  The daemon loads one backfill chunk per tick by default; the manifest's
  `backfill.max_chunks_per_tick` overrides it. After the last chunk
  promotes, the live sync resumes from the promoted cursor when it is next
  due. An unreadable or oversized `<stem>.backfill.json` reports
  `"reason":"backfill_staging_unreadable"` with a recovery hint instead.
  Daemon tick summaries list skipped connectors with their reasons.
  `sync --force` still runs at once, and invalidates staged-only backfill
  chunks. (#40)
- `erasure verify-legacy-key` succeeds for an already recorded key only when
  the named customer's legacy receipt also verifies. It installs the
  verifier through a staged copy and a durable `<stem>.promote-intent.json`,
  so a crash before the ledger write is recovered by the next
  `verify-legacy-key`, sync, backfill or `publish`, and a complete-sync
  verified generation stays verified. (#40)
- Klaviyo enables its campaign messages and audiences streams by default.
  Google Ads and GA4 replace exactly `[local_today - 30 days, local_today)`
  in `{{var.timezone}}` (default `"UTC"`) through `exact_window_days: 30`
  and the new `replace_window.include_today: false`. `AsyncJobSpec` verifies
  the object count a job reports against the rows it downloads. A Shopify
  exchange certification covers EUR tax-inclusive prices. (#39)
- Klaviyo adds `campaign_messages` and `campaign_audiences`. Stripe
  `charges` and `subscriptions` project `livemode`, and balance
  transactions are revisited for 90 days to converge late settlements.
  `HistoryProfile` and `generate_erd_pack_with_profile()` add SCD2 profiles
  for Stripe, ReCharge, Google Ads and Meta Ads. (#37)
- `migrate --assess` maps each enabled table to a pack table or view, reports
  `blocking_gaps`, and returns `blocked_missing_tables` or
  `blocked_incomplete_inventory` instead of `ready` when the inventory is
  incomplete or a table has no equivalent. (#37)
- The [compatibility matrix](docs/compatibility-matrix.md)
  ([JSON](docs/compatibility-matrix.json)) lists every table and view of the
  26 packs with DuckDB column types from a replay of each pack's fixtures. A
  test fails when the committed files drift. (#37)
- Shopify reports sales and returns by event date and currency, checks
  order-count coverage independently, probes access scopes, requires
  `rootObjectCount` from bulk polls and checks both counts against the
  download. (#36)
- CI runs a PostgreSQL 17 compatibility suite, two evolving dbt builds
  against exact totals, and the `--shopify-e2e` benchmark. The benchmark
  extracts 1,000 or 10,000 orders over loopback HTTP with one HTTP 429 retry
  and reconciles them through the CLI. Release archives are checked on a
  clean runner. (#35)

### Changed

- Shopify, Klaviyo, and Meta Ads use updated API requests. REST streams
  advance related cursors together. Keyed v2 streams can opt into `scd2`
  history. (#21)
- Hosted CI builds the unmodified Shopify and Stripe dbt packages and
  checks DuckDB 1.4.5 compatibility. (#22)
- The demo separates merchandise returns from tax and shipping refunds.
  The `ducklake` destination identifies Archway's Parquet snapshot catalog.
  It does not support upstream DuckLake attachment. (#26)
- Shopify paginates child records. Report streams can replace a complete
  window in one transaction. Hosted CI also builds the Klaviyo dbt package
  and checks 18 models and 20 tests. (#30)
- Truncated REST syncs now fail by default. They preserve the last successful
  sync time and skip transforms and publishing. (#31)
- The release requires the CLI registrations for `estimate-savings` and
  `webhook-serve` and atomic child reconciliation with `replace_by_parent`
  from the companion change. (#33)
- Meta Ads checks account access with GET. Strict read-only checks still
  reject the POST insights job. The wizard labels all three Shopify bundles.
  Linux and macOS archives and Homebrew include the Archway Data skill. (#34)
- Report-window replacement deletes only `[start, local today + 1)` in the
  window's IANA `timezone` (UTC by default), so later dates survive.
  `exact_window_days` sets the window length. (#38)
- A truncated sync keeps the previous complete raw database instead of
  leaving partial rows in it. (#38)

## [0.3.0] - 2027-01-01

### Added

- The REST loader writes typed DuckDB columns, binds tenant variables, and
  applies compatibility views after sync. Native source files use the
  DuckDB v1.4.0 storage format so dbt-duckdb can read them.
- Eight commerce packs cover Shopify orders and bulk history, Stripe,
  Recharge, Klaviyo, Meta Ads, Google Ads, and GA4. The Shopify pack
  paginates lines separately and restores ancestor cursors when a child
  stream reaches a configured limit.
- `demo --serve` syncs five synthetic sources, exports Parquet, reconciles
  sales and ad spend, and serves a local dashboard. Docker Compose runs the
  same demo. The quickstart and Shopify guide cover live setup and accounting.
- `init` creates the `shopify-growth` and `shopify-subs` bundles.
  `init`, `new-source`, `generate-source`, and `migrate` share a registry
  of 21 native packs. Fivetran and Airbyte imports create disabled sources.
- Shopify compatibility views map the 17 canonical tables to the inputs
  for upstream `fivetran/dbt_shopify`. The [Shopify verification](https://github.com/Archway-AI/archway-data/pull/17)
  built 103 models and passed 104 data tests. The [quickstart](docs/quickstart.md)
  shows how to run dbt against the synced file. The [dbt compatibility example](examples/dbt_commerce_smoke/)
  compares dbt results with native execution of compiled SQL.
- REST and GraphQL connectors retry throttled requests, stream bulk exports in
  bounded JSONL batches with cross-origin download isolation, and accept custom
  OAuth headers and optional credentials scrubbed from output. (#11)
- Offline Shopify starter manifest, GraphQL source spec, and synthetic order
  fixtures alongside refreshed public connector and self-hosting guides. (#10)

### Fixed

- MCP initialization and HTTP health responses report the `archway-data`
  package version. (#10)
- Bulk export jobs enforce connect and read timeouts, remaining job deadlines,
  record limits, and cursor preservation on truncation. PostgreSQL lease
  migration checks for the nonce column before taking a migration lock. (#11)

## [0.2.1] - 2026-12-31

### Fixed

- PostgreSQL lease acquisition uses a per-request nonce. After a lost reply,
  only the original request can recover the live lease and fencing token,
  even when two daemons share an owner ID.
- Daemons recheck the lease before recording a sync result or marking a
  backfill chunk complete in the local ledger.
- `generate-source --verify` writes the pack it verified in memory without
  generating it a second time.

### Tests

- Stripe mock servers check that invoice line and subscription item
  requests include `limit=100`.
- CI runs the lease migration, ownership, and `SKIP LOCKED` test against
  PostgreSQL 17.

## [0.2.0] - 2026-12-31

### Added

- `cdc` runs a PostgreSQL `pgoutput` replication cycle with an initial snapshot,
  transactional DuckDB updates, and a durable replication checkpoint. (#1, #6)
- REST v2 supports requests per parent, asynchronous reports, column mapping,
  nested child tables, and `insert_only` replay. (#2, #7)
- Sharded v2 manifests use `connectors_dir` for fleets of 500 or more connectors.
  Sync and backfill use per-connector locks. Daemons can coordinate through
  fenced SQLite or PostgreSQL leases. The `fleet` command checks health across
  manifests. (#3, #6)
- `migrate` builds project templates from Airbyte and Fivetran inventories.
  The read-only dashboard adds preflight checks and receipt inspection.
  Benchmarks cover manifest planning, worker startup, and worker peak RSS.
  (#4, #8)
- `generate-source` writes 15 REST v2 packs based on entity relationship
  diagrams, with offline fixtures, audit files, and optional DuckDB
  compatibility views. (#5, #6)

### Fixed

- PostgreSQL snapshots and CDC check inherited privileges and schema access.
  CDC validates excluded columns before streaming. On macOS, `cdc` accepts
  DuckDB paths under `/tmp/` and `/var/` while refusing symlinks below them.
  (#7, #8)
- REST replay checks child table names and counts. Validation rejects
  `replace` below any incremental ancestor. Stripe and Jira paginate child
  requests. Stripe invoice lines and subscription items request 100 records
  per page with a 10,000-page budget per stream. (#7, #8)
- Linux workers read their own peak RSS from `VmHWM` to avoid recycling
  workers based on the supervisor's memory use. (#6)
- Daemons prefer `/bin/hostname` over a PATH lookup and release leases before
  propagating job panics. After a lost reply, PostgreSQL retries recognize
  explicit releases and recover a live lease acquired by the same owner
  within 15 seconds. (#8)

### Migration notes

- REST `append` retains duplicates in both v1 and v2. For deduplicated
  immutable events, use v2 `insert_only` with a stable primary key.
  [REST migration guide](docs/declarative-rest-sources.md#migration-note-for-v2)
- On PostgreSQL 14 and older, check whether `PUBLIC` still has `CREATE` on
  schema `public`. If so, review affected roles and run
  `REVOKE CREATE ON SCHEMA public FROM PUBLIC;` in the source database.
  Grant creation rights only to roles that need them.
  [PostgreSQL role setup](docs/sql-sources.md#postgresql)

## [0.1.0] - 2026-12-31

Initial Apache-2.0 open-source release of Archway Data (`archway-data`).

### Added

- **Single-binary Rust ELT runtime & strict manifests:** `archway-data` CLI,
  strict `archway.sync-manifest/1` and `/2` validation, SQLite WAL v2
  checkpoints, IANA-timezone scheduling, resumable chunked backfills,
  loopback `/healthz`, `/readyz`, `/metrics`, and read-only `healthcheck`.
- **Zero-Python native REST engine (`rest_source`) & Connector Studio:**
  Declarative `archway.rest-source/1` connectors with 6 auth modes (including
  proactive OAuth2 refresh), 5 pagination modes, SSRF-hardened HTTP transport,
  built-in HubSpot, GitHub, Linear, TikTok Ads, and PostHog packs, and
  `init`, `new-source`, `new-destination`, and offline `test-connector`
  fixture replay commands.
- **Zero-Python native SQL & CDC engine (`sql_source`):** Read-only
  PostgreSQL `COPY TO STDOUT` and pure-Rust MySQL/MariaDB protocol v10
  extractors with `exclude_columns` PII omission, plus a pure-Rust
  PostgreSQL `pgoutput` v1 binary decoder and crash-safe CDC applier.
- **Warm persistent `dlt` Python worker pool (`archway.worker-rpc/1`):**
  Schedule-aware idle TTL, startup prewarming, background worker
  replenishment, live pool telemetry on `/metrics`, 13 built-in commerce
  adapters, and arbitrary `dlt_source` support.
- **Zero-Python compiled dbt SQL DAG transforms & parity reconciliation:**
  Single-transaction DuckDB execution (`archway.compiled-dag/1`) with
  `sql_sha256` and AST read-only enforcement, `skip_if_unchanged` fast path,
  store views, and read-only `row_count_parity`, exact `Decimal`
  `money_parity`, and `sql_equality` checks.
- **Multi-destination publication (`publish` & per-connector `publish_targets`):**
  Local DuckDB, filesystem and remote Apache Iceberg REST Catalog v1 (S3, R2,
  MinIO, GCS) with durable `0600` publish journals, SQLite and PostgreSQL
  DuckLake catalogs, PostgreSQL over TLS (`COPY` + atomic swap), BigQuery
  REST v2, ClickHouse HTTP Parquet streaming, Snowflake SQL API v2 (RS256
  key-pair JWT and OAuth), and Hive-partitioned ZSTD Parquet Lake (`file://`,
  `s3://`, `r2://`, `gs://`). Remote writes fail closed without `--live`.
- **Operational & AI surfaces:** Offline `doctor` preflight, DuckDB row and
  storage telemetry, fail-closed `schema_drift_policy` (`evolve`, `warn`,
  `freeze`), read-only web UI (`ui`), MCP `2024-11-05` server over `--stdio`
  and loopback `--http`, `archway-data-bench` benchmark suite, Docker image
  and Compose quickstart, and multi-target release packaging (Linux x86_64
  glibc 2.36+, Linux arm64, macOS arm64, `SHA256SUMS.txt`, and Homebrew
  formula).

### Security & Verification

- Upgraded bundled SQLite via `rusqlite` `0.44` (SQLite 3.54+, resolving
  `CVE-2026-119375` / `RUSTSEC-2026-0459`) and test-only `rsa` `0.10`
  (resolving `RUSTSEC-2023-0071`); verified `cargo-deny` clean across all 15
  workspace crates (`advisories ok, bans ok, licenses ok, sources ok`).
- Qualified at 110,000 to 138,000 rows/s for PostgreSQL `COPY`, a 30+ hour
  two-tenant shadow soak (631,000+ committed rows, zero failures), live
  zero-Python `rest_source` + Hive ZSTD Parquet Lake dogfooding, and
  623/623 Rust + 20/20 Python tests passing on Linux and macOS CI.
