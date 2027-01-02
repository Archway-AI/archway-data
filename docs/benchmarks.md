# Benchmarks

## Reproduce the current suite

Run these commands from the workspace root. You need a Rust toolchain, a
C++ compiler for bundled DuckDB, and Python 3 with `venv`. The benchmark
creates its fixtures and a temporary Python environment locally. It needs
no provider accounts, credentials, or network access after the build.

```sh
cargo run --release --locked -p archway-data-bench -- --markdown
cargo run --release --locked -p archway-data-bench -- --json
```

Each command runs a fresh suite. Markdown prints a GitHub table. JSON keeps
every sample, the host and workload settings, and the parity checks.
Use `--quick` with either format for a two-trial smoke test.
The full suite runs five trials per row. The p50 is the median. With
five samples, the nearest-rank p95 is the maximum. Treat it as a small
sample, not a production latency bound. A parity failure prints the report
and sets the exit code to 3.

The separate 500-connector measurement uses the release build of the
[shard test](../crates/archway-data-manifest/tests/scale.rs). Run it five
times and use the milliseconds printed by `load_manifest`.

```sh
for trial in 1 2 3 4 5; do
  cargo test --release --locked -p archway-data-manifest --test scale \
    load_500_sharded_connectors -- --exact --nocapture || exit 1
done
```

### What the new benchmarks measure

- [`manifest_scale`](../crates/archway-data-bench/src/manifest_scale.rs)
  parses a synthetic v2 manifest in memory, validates all 64 connectors,
  and calls the ledger planner for each one. January 2026 splits into five
  chunks of up to seven days per connector. The benchmark checks for 320
  chunks after every trial. Fixture generation and serialization are outside
  the timer. The separate shard test times reading and validating 500
  SQL connectors across 50 local JSON files. It checks each connector's
  name, database filename, and spec path after timing. It excludes fixture
  generation and backfill planning.
- [`native_rest_vs_worker`](../crates/archway-data-bench/src/worker/startup.rs)
  measures local startup overhead. The [benchmark crate](../crates/archway-data-bench/Cargo.toml)
  has no REST transport dependency, so this workload excludes HTTP and
  ingestion. Each trial runs the direct, prewarmed, and cold paths in order.
  All three parse the same manifest, verify a compiled DAG, and rebuild
  three DuckDB models over three existing orders. The worker paths add
  one synthetic Python job before the rebuild, with no simulated import
  delay. Prewarm time appears separately. The benchmark checks worker
  reuse and results, then compares all three relations with an untimed
  direct rebuild using row counts and `EXCEPT ALL` in both directions.

Both worker benchmarks run before the large DuckDB fixtures. On Linux,
each pooled worker reads `VmHWM` from `/proc/self/status`. If unavailable,
it falls back to `ru_maxrss`, which can include the supervisor's peak.
The JSON report records the largest peak reported across each trial's jobs
in `peak_rss_bytes_per_trial`. Cold subprocesses report no RSS.

### Measured results

On 2026-12-31, full Markdown and JSON runs of v0.2.0 both exited with
code 0. All six sections passed their parity or workload checks. The shared
Linux x86-64 host ran Debian 13.8 with kernel `6.12.117+deb13-amd64`,
8 DO-Premium-Intel virtual CPUs and 31.3 GiB of RAM. The workspace release
build used `rustc 1.95.0`, bundled DuckDB crate 1.20001.0 and Python 3.13.5.
DuckDB used four threads for the optimized DAG.

The table uses the Markdown run and five separate `load_manifest` trials.
The 64-connector and 500-connector rows time different work. Their timings
cannot show how planning scales with connector count.

The direct and prewarmed rebuild ranges overlap. The cold subprocess
took longer than both in every trial. Prewarming moves interpreter startup
out of the timed job. Its separate row shows the cost of preparing one
worker. The `worker_pool` rows time five jobs and exclude explicit prewarm.
The simulated import adds a 250 ms sleep per import.

| Benchmark | Workload | p50 (ms) | p95 (ms) | Min (ms) | Max (ms) |
| --- | --- | ---: | ---: | ---: | ---: |
| `manifest_scale` | 64 connectors, 320 backfill chunks | 18.053 | 23.232 | 15.204 | 23.232 |
| `load_manifest` | 500 connectors, 50 shards | 12.107 | 19.320 | 11.927 | 19.320 |
| `native_rest_vs_worker` | Manifest + DuckDB rebuild | 56.927 | 74.457 | 46.791 | 74.457 |
| `native_rest_vs_worker` | Same rebuild + prewarmed job | 55.247 | 70.822 | 52.067 | 70.822 |
| `native_rest_vs_worker` | Same rebuild + cold subprocess | 96.758 | 111.244 | 86.228 | 111.244 |
| `native_rest_vs_worker` | Worker prewarm alone | 42.940 | 57.686 | 37.379 | 57.686 |
| `compiled_dag` | 3 models, 50000 orders, legacy profile | 126.992 | 130.344 | 112.611 | 130.344 |
| `compiled_dag` | 3 models, 50000 orders, optimized | 114.071 | 125.743 | 100.755 | 125.743 |
| `compiled_dag` | 3 models, 50000 orders, skip tick | 15.228 | 18.242 | 12.893 | 18.242 |
| `compiled_dag` | 30 models, 50000 orders, legacy profile | 372.018 | 411.374 | 321.407 | 411.374 |
| `compiled_dag` | 30 models, 50000 orders, optimized | 288.403 | 362.187 | 263.120 | 362.187 |
| `compiled_dag` | 30 models, 50000 orders, skip tick | 41.851 | 53.754 | 39.007 | 53.754 |
| `compiled_dag` | 30 models, 500000 orders, legacy profile | 933.572 | 962.300 | 772.413 | 962.300 |
| `compiled_dag` | 30 models, 500000 orders, optimized | 397.077 | 459.030 | 370.539 | 459.030 |
| `compiled_dag` | 30 models, 500000 orders, skip tick | 95.292 | 137.488 | 88.357 | 137.488 |
| `worker_pool` | 5 jobs, `interpreter_only`, `cold_subprocess` | 156.997 | 183.015 | 151.355 | 183.015 |
| `worker_pool` | 5 jobs, `interpreter_only`, `lazy_warm_pool` | 38.508 | 42.312 | 37.182 | 42.312 |
| `worker_pool` | 5 jobs, `interpreter_only`, `prewarmed_pool` | 2.042 | 3.441 | 1.945 | 3.441 |
| `worker_pool` | 5 jobs, `simulated_import_250ms`, `cold_subprocess` | 1573.214 | 1630.412 | 1423.940 | 1630.412 |
| `worker_pool` | 5 jobs, `simulated_import_250ms`, `lazy_warm_pool` | 334.329 | 344.711 | 294.075 | 344.711 |
| `worker_pool` | 5 jobs, `simulated_import_250ms`, `prewarmed_pool` | 4.681 | 6.477 | 3.700 | 6.477 |
| `store_views` | 3 × 20000 orders, bootstrap SQL | 71.029 | 74.528 | 63.424 | 74.528 |
| `store_views` | 3 × 20000 orders, snapshot copy | 140.923 | 163.991 | 137.088 | 163.991 |
| `iceberg_export` | 10000 rows, local publish | 151.216 | 170.666 | 132.930 | 170.666 |
| `iceberg_export` | 50000 rows, local publish | 161.554 | 171.916 | 150.137 | 171.916 |

The JSON run measured each pooled worker's Linux `VmHWM` across five trials.
Each trial used one worker for all five jobs. The figures include the
interpreter and the synthetic connector. They exclude the supervisor and
other processes.

| Scenario | Pool | Median (KiB) | Min (KiB) | Max (KiB) |
| --- | --- | ---: | ---: | ---: |
| `interpreter_only` | `lazy_warm_pool` | 12,708 | 12,676 | 12,748 |
| `interpreter_only` | `prewarmed_pool` | 12,640 | 12,628 | 12,708 |
| `simulated_import_250ms` | `lazy_warm_pool` | 12,636 | 12,628 | 12,684 |
| `simulated_import_250ms` | `prewarmed_pool` | 12,716 | 12,628 | 12,748 |

## Shopify GraphQL extraction through the CLI

Build both binaries in the same directory. Each invocation starts a fresh
[loopback HTTP/1.1 server](../crates/archway-data-bench/src/shopify_e2e.rs)
and uses a new DuckDB database.

```sh
export CARGO_BUILD_JOBS=2 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
cargo build --locked -p archway-data-cli -p archway-data-bench
./target/debug/archway-data-bench --shopify-e2e --quick --json
./target/debug/archway-data-bench --shopify-e2e --quick --markdown
```

Use `--markdown` for tables of timings, exact expected totals, and individual
reconciliation checks. The JSON schema `archway.bench-shopify-e2e/1` adds a
backward-compatible `host` object with `os`, `arch`, `cpu`, `available_parallelism`,
and the build `profile`. The `cpu` value is `null` if the model is unavailable.
Readers of older reports should allow `host` to be absent. Both formats
include [build and binary provenance](#report-provenance).

The quick run serves 1,000 orders in ten GraphQL pages, including 2,000
line items and 150 refunds. The server returns HTTP 429 once on page two
with `Retry-After: 0`. It requires the same cursor on retry. Omit `--quick`
for 10,000 orders in 100 pages.

The timer starts after fixture generation. It covers both CLI processes,
from `archway-data sync --force` through `archway-data reconcile`. Sync
includes HTTP, JSON decoding, pagination, retry and typed DuckDB writes.
Reconciliation checks all three row counts and compares five sums against
integer-cent fixture totals with zero tolerance. Throughput divides all
3,150 quick-run rows by the combined wall time in seconds.

`peak_rss_bytes` is the larger of the two CLI process peaks. The benchmark
samples Linux `VmHWM` or macOS `ps` RSS at 5 ms intervals. It can miss a
final spike. It excludes the server and its prebuilt responses. Loopback
omits Internet latency, TLS and real Shopify quotas. This workload has no
Parquet export.

### Quick results on a shared Linux x86-64 host

Five runs used the unoptimized Rust 1.95.0 build above.
All five retried the same page once and passed all eight
checks, including $363,555.62 in net sales and $13,922.51 in refunds.

| Metric | Median | Minimum | Maximum |
| --- | ---: | ---: | ---: |
| End-to-end wall time (ms) | 2,536 | 2,346 | 2,771 |
| Sync (ms) | 1,808 | 1,733 | 2,040 |
| Reconciliation (ms) | 728 | 585 | 827 |
| Rows per second | 1,242 | 1,137 | 1,343 |
| Peak CLI RSS (MiB) | 101.64 | 101.50 | 101.77 |

Sync took the most time in every run. These results describe the local
HTTP path. The `--shopify-100k` benchmark below loads generated rows
directly and includes Parquet export.

## Operational soak and SIGKILL recovery (`--soak --markdown`)

Build both binaries from the workspace root. Each invocation runs a new
synthetic Shopify store on loopback. The soak accepts `--binary PATH`.
Both benchmarks default to the CLI beside `archway-data-bench`.

```sh
cargo build --release --locked -p archway-data-cli --bin archway-data -p archway-data-bench --bin archway-data-bench
./target/release/archway-data-bench --soak --extended --binary ./target/release/archway-data --markdown
./target/release/archway-data-bench --soak --extended --binary ./target/release/archway-data --json
./target/release/archway-data-bench --shopify-e2e --markdown
./target/release/archway-data-bench --shopify-e2e --json
```

| Profile | Cycles | New orders per cycle | Final orders | SIGKILL cycles |
| --- | ---: | ---: | ---: | --- |
| `--soak --quick` | 4 | 60 | 240 | 2, 4 |
| `--soak` | 6 | 500 | 3,000 | 2, 4 |
| `--soak --extended` | 24 | 500 | 12,000 | 4, 10, 16, 22 |

`--extended` requires `--soak`. Combining it with `--quick`,
`--cycles` or `--orders-per-cycle` exits with code 2.

Each cycle adds customers and orders. After the first cycle, the store also
edits an earlier order, updates a customer and adds a late refund. Two edits
occur during pagination. The extended profile retries HTTP 429 on cycles
1, 7, 13 and 19. Persistent HTTP 500 responses fail staged syncs on cycles
3, 9, 15 and 21. The benchmark retries each failed cycle.

On kill cycles, the server pauses the second order page after staged writes.
The benchmark sends SIGKILL, checks for signal 9 and compares the production
DuckDB SHA-256 with the previous verified generation. A production WAL file
fails the check even when the database bytes match.

### Disk pressure and recovery

Cycle 2 sets the staging directory mode to `0500`. If the process can still
write there, the benchmark occupies the staging filename with a directory.
The sync must exit 1 with a staging error. The CLI records the failure in
SQLite. The benchmark checks SQLite integrity, the verified generation and
the production DuckDB bytes. It restores write access before retrying.

After rollback, the benchmark puts a regular file at the staging directory
path. The sync must reject that path before it writes to SQLite. The
benchmark restores the directory and verifies that both the ledger and
DuckDB are byte-identical. The next forced sync must restore the final
order count and advance the verified generation. These checks simulate
an unwritable path without filling the host disk.

A clean sync into a separate directory supplies the reference. All four
tables must match on row counts and SHA-256 digests and have unique keys.
The soak also checks exact totals by currency against the synthetic store
for `orders` and `refunds` only.

### Resource budgets

Each `cycle_metrics` entry records the cycle number, cumulative order count,
wall time, peak child RSS and final sizes of DuckDB, the ledger and the
work directory. Cycle time includes fault attempts and verification.
The ledger size includes any SQLite WAL. The benchmark exits with code 1
and names the metric and limit if a resource check fails.

| Check in `resource_budgets` | Limit |
| --- | ---: |
| Peak child RSS, including the clean sync | 256 MiB |
| Mean cycle peak RSS in the last half divided by the first half | 1.6x |
| Peak work directory bytes divided by final DuckDB bytes | 3.5x |
| Largest ledger increase between consecutive cycles | 65,536 bytes |
| Largest ledger size at a cycle boundary | 1,048,576 bytes |
| Longest successful recovery sync | 5,000 ms in release, 15,000 ms in debug |

The RSS ratio skips the middle cycle when the count is odd. Each sync
starts a new CLI process. Linux samples `VmHWM`. macOS samples `ps` RSS.
Sampling can miss short peaks. These limits cover the measured children
and cycles. They cannot establish a long-running daemon's memory use.

For rollback with the v0.5.0 CLI, the benchmark keeps one verified database
in memory and restores its ledger record. Child RSS excludes the benchmark.
Disk usage includes staged files and the temporary file for atomic restore.
Total wall time includes fault injection, rollback, forward restore, the
clean sync and parity checks. The recovery limit covers the successful
sync after each fault, including the forward restore. `recovery_ms` lists
only the SIGKILL recoveries.

### Report provenance

Both `archway.soak-bench/1` and `archway.bench-shopify-e2e/1` include
`provenance` in JSON and the same values as Markdown rows. `git_commit`
and `git_dirty` identify the benchmark source at build time. A source
archive without Git metadata reports `unknown`. A full 40-digit hexadecimal
`ARCHWAY_GIT_SHA` can supply the commit at build time.

Before timing, the benchmark hashes the selected CLI and its own executable.
`cli_binary_sha256` and `bench_binary_sha256` identify the two files even
when the CLI comes from another build. `recorded_at_utc` uses RFC 3339.
`workload_id` distinguishes profiles such as `shopify-soak-extended-24c`
and `shopify-e2e-10000`. Older reports can omit these fields.

### Linux release results for v0.5.0

On 2027-01-02, both binaries came from clean commit
`90a958d076d2bdfe2010dc73f4f6de00e1c19935` on top of `0959834`.
The shared Linux x86-64 host had 8 logical CPUs. The build used
`rustc 1.95.0`. Each column represents a separate invocation. The synthetic
loopback server excludes Internet latency, TLS and real Shopify quotas.

| Executable | SHA-256 |
| --- | --- |
| `archway-data` | `bf8fb4f38cb6c0572a9f7c03ce478af4a9fcb818d403b57e9ce421df417f74f1` |
| `archway-data-bench` | `cd665a4c7da5f3a57ee0f9cd4cc39ee862974e0175c271a73028b9261c946c5c` |

Both extended runs verified 24 generations, recovered all 4 SIGKILLs
and passed the disk and rollback checks. Each run applied 13,871 upstream
mutations, retried 4 HTTP 429 responses and received 20 HTTP 500 responses.
All 40,223 rows matched the reference across 12,000 orders, 24,000 line
items, 1,823 refunds and 2,400 customers. Exact money totals matched on
`orders` and `refunds`.

| Extended soak | Markdown | JSON |
| --- | ---: | ---: |
| Wall time in ms | 34,383.949 | 33,291.962 |
| Final rows per wall second | 1,169.819 | 1,208.190 |
| SIGKILL recoveries in ms, in cycle order | 398.604, 425.719, 521.076, 568.642 | 429.216, 487.036, 533.983, 427.680 |
| Forward restore in ms | 508.002 | 459.951 |
| Peak child RSS in MiB | 84.059 | 84.004 |
| Late to early RSS ratio | 1.011x | 1.026x |
| First and last ledger sizes in bytes | 65,536 and 73,728 | 65,536 and 73,728 |
| Largest ledger increase in bytes | 8,192 | 8,192 |
| Peak work directory bytes | 14,040,911 | 14,041,863 |
| Final DuckDB bytes | 7,352,320 | 7,352,320 |
| Storage amplification | 1.910x | 1.910x |
| Requests versus clean sync | 250 vs 144 | 250 vs 144 |
| All budgets passed | Yes | Yes |

Both end-to-end runs loaded 31,500 rows from 100 pages and recovered one
HTTP 429. All three row counts and five exact sums passed reconciliation,
including 3,677,457.0600 in net sales and 124,725.7000 in refunds.

| Shopify end-to-end | Markdown | JSON |
| --- | ---: | ---: |
| Sync in ms | 1,247.667 | 1,209.136 |
| Reconciliation in ms | 164.373 | 151.880 |
| Total wall time in ms | 1,412.040 | 1,361.016 |
| Rows per second | 22,308.150 | 23,144.472 |

## Shopify-scale load benchmark

This benchmark loads 100,000 synthetic Shopify orders, 200,000 line items
and 15,000 refunds, 315,000 rows in total. It then publishes them to a
local Parquet lake and checks exact-decimal parity. Run it from the
workspace root.

```sh
cargo run --release --locked -p archway-data-bench -- --shopify-100k --markdown
cargo run --release --locked -p archway-data-bench -- --shopify-100k --json
```

`--orders <N>` changes the order count. Line items are always `2N` and
refunds are 3 in every 20 orders. `--runs <N>` changes the run count,
which defaults to 3. `--quick` uses 10,000 orders and 2 runs for a smoke
test. The command needs no network access, accounts or credentials. A
parity failure still prints the full report, then exits with code 3.

### What it measures

- [The generator](../crates/archway-data-bench/src/shopify_100k.rs) derives
  every order deterministically from its index. Money is `DECIMAL(18,4)`.
  Each order carries line prices, quantities and discounts, plus shipping,
  tax and total price. Merchandise returns, shipping refunds and tax
  refunds are separate columns on each refund.
- The load follows the REST typed loader. It appends Shopify-shaped JSON
  records to temp stage tables as text, with `_archway_pk`,
  `_archway_cursor`, `_archway_extracted_at` and `_archway_raw_json`. It
  then casts them into typed tables, committing once per 10,000-order
  batch. DuckDB uses one thread with external access and extension
  autoload disabled. The loader sets `storage_compatibility_version = 'v1.4.0'`.
  The benchmark excludes HTTP, pagination and response parsing.
- `wall_ms` covers data generation, loading, an explicit `CHECKPOINT`, and a
  ZSTD publish of the three tables through the `parquet_lake` destination.
  Every run starts in a fresh directory. The report includes the first cold run.
- Parity runs after each timed run. It compares row counts and exact sums
  across the Rust generator's running totals, the DuckDB
  tables and the re-read Parquet parts. The sums are gross sales,
  discounts, merchandise, shipping and tax refunds, net sales and total
  price. Shopify defines net sales as gross sales minus
  discounts minus merchandise returns. Shipping and tax are excluded.
- `peak_rss_bytes` covers the whole benchmark process. On Linux it reads
  `VmHWM` from `/proc/self/status`. On macOS it samples `ps -o rss=` every
  100 ms, so it can miss a shorter spike.

### Measured results

On 2026-12-31 the benchmark ran twice at commit `759e698` plus this change,
once with `--markdown` and once with `--json`. Both exited with code 0 and
passed every parity check. The host was an Apple M6 Mac mini with 12 logical
CPUs and 32 GiB of RAM, running macOS 27.3 (26C62) on arm64, with a local
SSD. The build used `rustc 1.100.1`, the release profile and the bundled
`duckdb` crate 1.20001.0. Other jobs shared the host, and its 1-minute load
average was 4.5 to 4.6 during the runs. Expect lower wall times on an idle
machine.

The table shows the Markdown run.

| Metric | Value |
| --- | ---: |
| Orders | 100000 |
| Line items | 200000 |
| Refunds | 15000 |
| Total rows | 315000 |
| Wall time p50 / min / max (ms) | 1639.2 / 1621.9 / 1686.0 |
| Load / CHECKPOINT / Parquet p50 (ms) | 1232.2 / 0.1 / 406.1 |
| Rows per second (p50 wall) | 192166 |
| Peak RSS (`ps_rss_sampled`) | 389.4 MiB |
| DuckDB file after CHECKPOINT | 54.0 MiB |
| Parquet lake (ZSTD) | 15.1 MiB in 3 files |
| Parity | ok |

| Exact total | Amount |
| --- | ---: |
| Gross sales | 38625519.2900 |
| Discounts | 769278.0600 |
| Merchandise refunds (returns) | 1117014.6400 |
| Shipping refunds | 35986.9700 |
| Tax refunds | 92154.0700 |
| Net sales (gross - discounts - returns) | 36739226.5900 |
| Shipping | 662634.9200 |
| Tax | 3123140.0500 |
| Total price | 41642016.2000 |

The JSON run measured a p50 of 1654.6 ms, with a minimum of 1631.2 ms and a
maximum of 1693.2 ms. That is 190,375 rows per second, with a sampled peak RSS
of 415,744,000 bytes. It wrote a 56,635,392-byte DuckDB file and
15,797,440 bytes of Parquet, and its exact totals matched the Markdown
run. Wrapped in `/usr/bin/time -l`, the two runs reported a maximum
resident set of 408,616,960 bytes for the Markdown run and 415,924,224
bytes for the JSON run. That bounds the sampled figures from above.

The explicit `CHECKPOINT` takes about 0.1 ms. In every measured run the
`.wal` file was absent right before the explicit `CHECKPOINT`, so each run
reported `wal_bytes_before_checkpoint: 0`. A missing `.wal` file counts as
0 bytes. Any other metadata error fails the run. Parquet sizes vary between
runs because `_archway_extracted_at` records the actual load time.

## Compare operating costs

Use the same sources, sync frequency, concurrency, and retention period for
each estimate. The table describes deployment models. The local suite
does not measure another service, a monthly bill, or total process group memory.

| Deployment | Resources to account for | Monthly cost inputs | How to verify |
| --- | --- | --- | --- |
| Archway Data, single binary | The Rust process runs native sources and DuckDB. Python adapters add [pooled workers](../crates/archway-data-worker/src/pool.rs). | Host hours × host rate, local storage, and backups. The [Apache-2.0 license](../LICENSE) has no per-row fee. | Track CPU time and peak memory for the whole process group, including child workers. Measure raw, staged, and published files. |
| Self-hosted container per active connector | With N concurrent connector jobs, budget for N connector containers plus the scheduler and any destination services. | Node hours × node rate, persistent volumes, and image storage. Include idle capacity in node hours. | Record concurrency and [container CPU, memory, and I/O](https://docs.docker.com/engine/containers/runmetrics/). Reconcile usage with node bills. |
| Fully managed ELT billed by monthly active rows (MAR) | The vendor hosts the connector runtime. The customer still supplies the destination. | Apply the contract rate schedule to billable MAR. Include minimums and any separately billed model runs. | Compare the usage report with the invoice. Check [how distinct row keys are counted](https://fivetran.com/docs/core-concepts/usage-based-pricing) for each connection and table. |

Add destination compute, network transfer, and operator time to each estimate
where applicable. Avoid counting costs already included in a bundled rate.

### Estimate savings for your own store

`archway-data estimate-savings` turns monthly active rows (MAR) into an
editable cost comparison. It reads each connector's raw DuckDB file
read-only. For each table, it counts distinct `_archway_pk` values
extracted in the trailing 30 days, then sums the tables per connector. With
`--manifest`, it counts the same tables as sync telemetry for each
connector's source kind and `dataset_name`, so a declared dataset such as
`store_staging` is included. A bare `--database` has no source kind, so it
skips every `_archway_*` and `_dlt_*` table and every `*_staging` schema.
The same file is counted once, even when `--manifest` and repeated
`--database` flags name it more than once.

A table without `_archway_extracted_at` counts every row and is labeled
`table_row_count_upper_bound`. That count can exceed the rows synced
recently. Rows whose `_archway_extracted_at` is NULL or cannot be parsed are
excluded from a trailing-window count. The table reports them as
`unparseable_timestamp_rows`, and the report sets
`incomplete_timestamp_coverage` and adds a warning. Window boundaries and
`--as-of` keep fractional seconds.

Only a connector whose database file does not exist is listed as
`no_local_database` with zero MAR. A symlinked path or sidecar
(`.wal`, `.wal.checkpoint`), an unreadable file or an invalid path is an
error. The database is opened read-only with spilling to a temporary
directory disabled, so the estimate never writes next to it. When the ledger has
`connector_telemetry`, each connector is cross-checked against its latest
observation. The ledger itself is opened read-only.

```sh
archway-data estimate-savings --mar 5000000 --format table      # what-if, no local data
archway-data estimate-savings --manifest store-manifest.json     # measured, archway.savings/1 JSON
archway-data estimate-savings --database shopify_raw.duckdb --format table
```

Every rate is an assumption you can change with a flag. The JSON output
lists each one with its source. Both vendor defaults are illustrative
editable inputs, not published prices.

| Flag | Default | Basis |
| --- | ---: | --- |
| `--fivetran-usd-per-million-mar` | 500.0 | Illustrative editable input. See [usage-based pricing](https://fivetran.com/docs/core-concepts/usage-based-pricing). |
| `--airbyte-usd-per-million-rows` | 15.0 | Illustrative editable input, applied to measured MAR. See [pricing](https://airbyte.com/pricing). |
| `--host-monthly-usd` | 12.0 | A 2 vCPU / 4 GiB self-hosted VPS |

The rolling 30-day window approximates Fivetran's calendar-month MAR
([usage-based pricing](https://fivetran.com/docs/core-concepts/usage-based-pricing)).
Airbyte billing units vary by source and plan
([manage credits](https://docs.airbyte.com/platform/cloud/managing-airbyte-cloud/manage-credits)).
On row-based Airbyte plans, rows synced more than once are billed again.
GB-based and capacity-based Airbyte plans bill differently. The JSON `assumptions`
and `disclaimer` fields and the table output state the same caveats.

The report sets `"estimates_only": true`. Vendor quotes vary by plan, tier,
volume, connector type, minimums and contract. Self-hosting costs exclude
engineering time. A negative savings figure means self-hosting costs
more at that volume, and the report shows it as is.

## M1 interoperability workload (historical)

These are historical medians from one host. Each ratio divides the comparison
median by the Rust or warm-pool median. A value below one favors the comparison.
The worker comparison uses the same Rust supervisor on both sides.

| Measurement | Samples | Rust or pool (ms) | Python or one-shot (ms) | Ratio |
| --- | ---: | ---: | ---: | ---: |
| Fresh CLI process, `--help` | 10 | 9.27 | 183.42 | 19.8× |
| Fresh process, `healthcheck` | 10 | 10.39 | 184.94 | 17.8× |
| Cached compiled DAG, process wall | 5 | 23.93 | 242.15 | 10.1× |
| Same transform, internal `elapsed_ms` | 5 | 11.26 | 15.41 | 1.4× |
| Same transform, `dag_elapsed_ms` | 5 | 10.71 | 5.08 | **0.5×** |
| `dlt_source`, including pool startup | 5 | 94.21 | 314.45 | 3.3× |
| `dlt_source`, hot pool vs all one-shot runs | 4 vs 5 | 93.43 | 314.45 | 3.4× |

Rust took about twice as long inside DAG execution. Process wall time also
includes startup and imports. The 10.1× result cannot predict query speed.
M1 used one thread and separate autocommits before checkpointing. The run
did not isolate the costs of commits, SQL validation, staging, or DuckDB
version differences. The [M3 measurements](#compiled-dag) below include
a single-transaction variant.

### How the M1 comparison ran

The Python reference implementation is outside this repository. The
[current suite](#reproduce-the-current-suite) runs locally and measures
different workloads. It cannot reproduce the historical ratios.

The comparison used a Rust release build with bundled DuckDB 2.0.1 and
a Python 3.11.13 virtual environment with `dlt` 1.29.1 and DuckDB 1.4.4.

The reduced replay below describes the timing boundaries. It used a fresh
directory on local storage for each trial. Both implementations shared the
same manifest, ledger, raw database, and compiled DAG within that trial.
The replay used synthetic orders and made no provider requests.

1. **Prepare the cache.** A Python sync merged four synthetic orders by
   ID with `DECIMAL(18,2)` amounts of 10.25, 20.50, 30.75, and 67.25.
   A stand-in compiler emitted two fixed dbt models. A staging view
   selected order IDs and amounts, and a table counted orders and summed
   amounts. After adding a fifth order for 25.00, the setup ran a forced
   Rust sync with the warm pool, then another forced Python sync.
2. **Time process startup.** For each implementation, the harness timed
   ten fresh processes for CLI help and ten for the health check. Both
   health checks used a maximum lag of 21,600 seconds. The harness used
   `time.perf_counter()` around each subprocess, captured output, and
   required a successful exit. It did not flush the OS file cache.
3. **Time cached transforms.** Five pairs alternated the Rust `transform`
   command with a fresh Python process that loaded the manifest and
   called the compiled transform directly. The harness checked for Rust
   success with a stable cache key, Python cache hits, and exactly one
   compiler invocation across setup and timing. It compared process wall
   time, internal transform time (`elapsed_ms`), and DAG execution time
   (`dag_elapsed_ms`) separately.
4. **Time Python workers.** The Rust supervisor ran five `dlt_source`
   jobs with `bench-worker --warm-pool`, then five with `--subprocess`.
   All jobs had to succeed. The first pool job started a worker and the
   next four reused its process ID. Each one-shot job ran in a separate
   subprocess. The two comparisons use per-job `wall_ms`, first with
   all five pool jobs, then with the four reused jobs. Both use all five
   one-shot jobs as the baseline.

The harness compared medians before rounding. A read-only query verified
five orders totaling 153.75 after the merges. The original interoperability
run also checked store views and reconciliation. These small samples do
not establish production throughput or performance against other products.

## Milestone 3 benchmark suite (historical)

The following medians come from one full run of the four original sections
on synthetic fixtures. They compare configurations of the M3 code. The
current suite also measures manifest scale and worker startup.

```sh
cargo run --release --locked -p archway-data-bench -- --json
```

| Run detail | Value |
| --- | --- |
| Host | Apple M6, 12 cores (`available_parallelism` 12), 32 GiB RAM, macOS 27.3 (26C62), local SSD |
| Toolchain | rustc 1.100.1, release profile (thin LTO, `codegen-units = 1`), bundled `duckdb` crate 1.20001.0 |
| Trials | 5 per variant, competing variants interleaved, every sample retained in the report |
| Result | Exit `0` with `parity_ok: true` in all four sections and `parity_failures: []` |

Ratios divide the baseline median by the candidate median, so values above
one favor the candidate. The suite labels `faster` (≥ 1.05×), `flat`
(0.95× to 1.05×) and `slower` (< 0.95×). All results are kept below, including
the slower ones.

### Compiled DAG

`baseline_legacy` replays the pre-M3 profile in the current crate. It verifies SQL
twice and uses one DuckDB thread and per-statement auto-commit.
`optimized` runs one transaction with 4 DuckDB threads. The
`single_transaction_1_thread` ablation pins the optimized build to one thread.
`optimized_with_stamp` adds hashing the raw database, its WAL and the
published output to write the skip stamp. `skip_if_unchanged` is a tick on
unchanged inputs, including loading and verifying `compiled-dag.json`.
`engine-only` is the engine's own wall time for that skip tick.

| Workload | Legacy | Optimized | Single txn, 1 thread | Optimized + stamp | Skip tick | Skip, engine-only |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 3 models, 50,000 orders | 11.072 ms | 11.667 ms (0.949×, slower) | 10.782 ms (1.027×, flat) | 19.075 ms (0.580×, slower) | 0.865 ms (12.795×) | 0.750 ms |
| 30 models, 50,000 orders | 36.376 ms | 39.287 ms (0.926×, slower) | 34.887 ms (1.043×, flat) | 48.295 ms (0.753×, slower) | 2.815 ms (12.921×) | 2.385 ms |
| 30 models, 500,000 orders | 133.306 ms | 61.266 ms (2.176×, faster) | 153.213 ms (0.870×, slower) | 76.067 ms (1.752×, faster) | 5.594 ms (23.829×) | 5.153 ms |

| Workload | Verify, double parse | Verify, single parse | Ratio |
| --- | ---: | ---: | ---: |
| 3 models, 50,000 orders | 0.061 ms | 0.038 ms | 1.596× |
| 30 models, 50,000 orders | 0.608 ms | 0.322 ms | 1.889× |
| 30 models, 500,000 orders | 0.606 ms | 0.321 ms | 1.887× |

On small DAGs the optimized build is slightly slower than the legacy profile
(0.95× and 0.93×). The median difference between the stamped and unstamped
runs puts the stamp at about +7.4 ms and +9.0 ms, less than the 11.7 ms and
39.3 ms unstamped builds. These are estimates from separate medians, not
isolated stamp timings. Together, a stamped run is 0.58× and 0.75× of legacy.
The optimized build wins only on the 500,000-order workload (2.18×). There
the one-thread ablation is slower than legacy (0.87×), so the gain comes from
DuckDB threads, not single-transaction batching. Skip is on by default, so
a run whose inputs changed pays the stamped cost (`optimized_with_stamp`),
and a run on unchanged inputs pays the skip-tick cost. The skip tick took
0.87 ms, 2.8 ms and 5.6 ms. It grows with database size because the stamp
check hashes the files. Use `--no-skip-unchanged` where inputs change on
every tick and the DAG is small.

### Warm worker pool

Five jobs per trial. `time.sleep` in the worker stands in for `dlt` and
provider import cost. `job1` is the first job's critical path and
`jobs_total` covers all five. The prewarmed pool's `job1` excludes the
prewarm call, which the daemon makes before its first tick. The prewarm
call is reported separately and in `prewarm + jobs`.

| Scenario | Variant | Job 1 | 5 jobs | Prewarm | Prewarm + 5 jobs | Cold spawns per trial |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Interpreter only | Cold subprocess | 11.111 ms | 53.743 ms | | | 5 |
| Interpreter only | Lazy warm pool | 12.681 ms (0.876×, slower) | 12.997 ms (4.135×) | | | 1 |
| Interpreter only | Prewarmed pool | 0.186 ms (59.695×) | 0.453 ms (118.519×) | 12.931 ms | 13.384 ms (4.015×) | 0 (1 prewarm) |
| 250 ms simulated import | Cold subprocess | 299.681 ms | 1,505.141 ms | | | 5 |
| 250 ms simulated import | Lazy warm pool | 303.828 ms (0.986×, flat) | 306.064 ms (4.918×) | | | 1 |
| 250 ms simulated import | Prewarmed pool | 1.269 ms (236.086×) | 3.104 ms (484.949×) | 297.306 ms | 300.410 ms (5.010×) | 0 (1 prewarm) |

Ratios compare against the cold subprocess. A lazily warmed pool's first
job is no faster than a cold subprocess, because it pays the same spawn. The
pool pays off from the second job on. Prewarming moves that spawn before the
tick and keeps the total about the same. Every job's status, row count and
touched tables matched in both scenarios.

### Store views and Iceberg export

| Measurement | Median | Notes |
| --- | ---: | --- |
| Store views, `bootstrap_sql` (3 connectors × 20,000 orders) | 15.982 ms | 1.058× vs `snapshot_copy`, 798,720-byte catalog |
| Store views, `snapshot_copy` | 16.913 ms | 3,158,016-byte snapshot |
| Local Iceberg export, 10,000 rows | 151.223 ms | 115,467 bytes, 66,128 rows/s |
| Local Iceberg export, 50,000 rows | 148.161 ms | 464,279 bytes, 337,471 rows/s |
| Iceberg parity re-read, 10,000 / 50,000 rows | 53.508 / 52.293 ms | Untimed in the export figure |

Both store-view modes produced identical row counts and revenue sums for
every relation. The Iceberg export has no pre-M3 baseline. Its time is
mostly fixed per publish, so throughput rises with row count. These figures
exclude `publish --live` against remote warehouses and object stores.
