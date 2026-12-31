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
version differences. Single-transaction batching is an upcoming experiment.

### Reproduce the workload

Use the M1 source at `dea7d55`. The comparison requires a separate
`archway-sync` v2 installation at `2b06cf4544a2` and its
`deploy/healthcheck.py`. These Python reference files are outside this
repository. Use a Python 3.11.13 virtual environment with that CLI,
`dlt` 1.29.1, and DuckDB 1.4.4. Rust bundled DuckDB 2.0.1. Run on an
idle machine with local storage. Record CPU, OS, toolchain, and free memory.
Use a fresh directory per trial and keep the same directory within a trial.

From the M1 checkout, activate the reference environment and set
`REFERENCE_ROOT` to the directory containing its `deploy` folder. Run the
following blocks in one shell. The replay uses synthetic orders and a
stand-in compiler that writes two fixed dbt nodes. No provider is contacted.

```sh
cargo build --release --locked -p archway-data-cli
export RUST_CLI="$PWD/target/release/archway-data"
export HEALTH_SCRIPT="${REFERENCE_ROOT:?}/deploy/healthcheck.py"
export ARCHWAY_HEALTH_MAX_LAG_SECONDS=21600
trial=$(mktemp -d)
cd "$trial" || exit 1
python -I -B - <<'PY'
from pathlib import Path
import json, sys

root = Path.cwd()
for folder in ("state", "work", "receipts", "repo/e2e_orders/models", "bin"):
    Path(folder).mkdir(parents=True)
Path("orders.json").write_text('["10.25","20.50","30.75","67.25"]')
Path("source.py").write_text("""
import json, os, sys, tempfile, dlt
from pathlib import Path
from decimal import Decimal
db, dataset, state, result = sys.argv[1:]
values = json.loads(Path(__file__).with_name("orders.json").read_text())
rows = [dict(id=f"o{i}", amount=Decimal(v)) for i,v in enumerate(values, 1)]
pipe = dlt.pipeline(pipeline_name="e2e_orders", pipelines_dir=state,
    destination=dlt.destinations.duckdb(db), dataset_name=dataset)
info = pipe.run(rows, table_name="orders", write_disposition="merge", primary_key="id",
    columns={"amount": {"data_type":"decimal", "precision":18, "scale":2}})
with tempfile.NamedTemporaryFile("w", dir=Path(result).parent, delete=False) as f:
    json.dump(dict(schema="archway.worker-result/1", provider="dlt_source",
        status="native_loaded", diagnostic_code="native_loaded", rows_loaded=len(rows),
        native_load_ids=list(info.loads_ids), tables_touched=["orders"], wall_ms=1), f)
os.replace(f.name, result)
""")
def model(name, kind, parent, sql):
    return dict(resource_type="model", name=name, alias=name, database="e2e_analytics",
        schema="main", config=dict(enabled=True, materialized=kind),
        depends_on=dict(nodes=[parent]), compiled_code=sql)

nodes = {
    "model.e2e_orders.stg_orders": model("stg_orders", "view", "source.e2e_orders.raw.orders",
        'SELECT id, amount FROM "raw_src"."src_e2e"."orders"'),
    "model.e2e_orders.fct_orders": model("fct_orders", "table", "model.e2e_orders.stg_orders",
        'SELECT count(*) AS cnt, sum(amount) AS total FROM "e2e_analytics"."main"."stg_orders"'),
}
package = json.dumps(dict(metadata=dict(adapter_type="duckdb"), nodes=nodes))
compiler = root / "bin/python"
compiler.write_text(f"""#!{sys.executable} -I
from pathlib import Path
Path("target").mkdir(exist_ok=True)
Path("target/manifest.json").write_text({package!r})
with open({str(root / 'calls')!r}, "a") as log:
    print("compile", file=log)
""")
compiler.chmod(0o755)
Path("repo/e2e_orders/dbt_project.yml").write_text("name: e2e_orders\\nversion: '1.0.0'\\n")
Path("repo/e2e_orders/models/stg_orders.sql").write_text("select * from {{ source('raw','orders') }}")
connector = dict(name="orders_feed", kind="dlt_source", provider="dlt_source",
    consumer_id="example", account_id="orders-1", pipeline_name="e2e_orders",
    dataset_name="src_e2e", database_filename="orders_raw.duckdb", required_env=["ORDER_FIXTURE"],
    schedule=dict(interval_seconds=900), timeout_seconds=300, incremental=dict(lookback_days=1),
    source=dict(entrypoint=dict(mode="script", path=str(root/"source.py")),
        args_template=["{database_path}", "{dataset_name}", "{state_root}", "{result_path}"],
        readonly_asserted=True),
    transform=dict(dbt_package="e2e_orders", analytics_database_filename="e2e_analytics.duckdb",
        use_compiled_dag=True, raw_attach_alias="raw_src"))
Path("manifest.json").write_text(json.dumps(dict(schema="archway.sync-manifest/2",
    merchant_id="example", store_timezone="UTC", work_root=str(root/"work"),
    state_root=str(root/"state"), receipt_dir=str(root/"receipts"),
    dbt_packages_repo=str(root/"repo"), dbt_python=str(compiler), default_venv_python=sys.executable,
    max_parallel_connectors=1, destination=dict(kind="duckdb", raw_subdir="duckdb",
        analytics_subdir="analytics"), connectors=[connector])))
PY
export ORDER_FIXTURE=synthetic
archway-sync sync --manifest "$PWD/manifest.json" --force
printf '%s\n' '["10.25","20.50","30.75","67.25","25.00"]' > orders.json
"$RUST_CLI" sync --manifest "$PWD/manifest.json" --force --warm-pool
archway-sync sync --manifest "$PWD/manifest.json" --force
```

### Measure the warm cache

Stop if setup fails. The harness captures child output, checks exit codes,
and alternates the transform commands. Retain the raw milliseconds and
compare medians before rounding. Cold refers to a new process with no
attempt to flush the OS file cache.

```sh
python -I -B - <<'PY'
import json, os, subprocess, sys, time
from pathlib import Path
from statistics import median
from decimal import Decimal
import duckdb

rust, py = os.environ["RUST_CLI"], sys.executable
manifest = str(Path("manifest.json").absolute())
args = ["--manifest", manifest]
source = args + ["--connector", "orders_feed"]
def run(cmd):
    start = time.perf_counter()
    p = subprocess.run(cmd, capture_output=True, text=True, check=True)
    return (time.perf_counter()-start)*1000, p.stdout

def report(label, a, b):
    print(label, a, b, median(a), median(b), round(median(b)/median(a), 1))

for label, left, right in [
    ("help", [rust, "--help"], ["archway-sync", "--help"]),
    ("health", [rust, "healthcheck", *args], [py, "-I", "-B", os.environ["HEALTH_SCRIPT"], *args]),
]:
    report(label, [run(left)[0] for _ in range(10)], [run(right)[0] for _ in range(10)])

code = """
import json, sys
from pathlib import Path
from archway_sync.manifest import load_manifest
from archway_sync.transform import run_compiled_transform
m = load_manifest(sys.argv[1])
r = run_compiled_transform(m, m.connectors[0], Path("work/duckdb/orders_raw.duckdb").absolute())
print(json.dumps({k:r[k] for k in ("transform_mode","elapsed_ms","dag_elapsed_ms")}))
"""
left, right = [], []
for _ in range(5):
    wall, out = run([rust, "transform", *source])
    result = json.loads(out)["transform"]
    assert result["status"] == "ok"
    left.append(dict(result, wall=wall))
    wall, out = run([py, "-I", "-B", "-c", code, manifest])
    result = json.loads(out)
    assert result["transform_mode"] == "compiled_dag_cache_hit"
    right.append(dict(result, wall=wall))
assert len({r["cache_key"] for r in left}) == 1
assert Path("calls").read_text().splitlines() == ["compile"]
for key in ("wall", "elapsed_ms", "dag_elapsed_ms"):
    report(key, [r[key] for r in left], [r[key] for r in right])

def workers(mode):
    runs = json.loads(run([rust, "bench-worker", *source, "--runs", "5", mode])[1])["runs"]
    assert len(runs) == 5 and all(r["success"] for r in runs)
    return runs

pool, once = workers("--warm-pool"), workers("--subprocess")
assert pool[0]["cold_spawn"] and all(r["worker_reused"] for r in pool[1:])
assert len({r["worker_pid"] for r in pool}) == 1
assert all(r["engine_used"] == "subprocess" for r in once)
for start in (0, 1):
    report(f"worker {start+1}-5", [r["wall_ms"] for r in pool[start:]], [r["wall_ms"] for r in once])
with duckdb.connect("work/duckdb/orders_raw.duckdb", read_only=True) as db:
    assert db.execute("select count(*), sum(amount) from src_e2e.orders").fetchone() == (5, Decimal("153.75"))
PY
```

This reduced replay omits the original store-view and reconciliation checks.
It reproduces the timing boundaries, not identical machine conditions.
Do not extrapolate five rows to production throughput or other products.

## Milestone 3 benchmark suite (historical)

The following medians come from one full run of the four original sections
at the revision listed below. They compare configurations of the M3 code
on synthetic fixtures. The current suite also measures manifest scale and
worker startup.

```sh
cargo run --release --locked -p archway-data-bench -- --json
```

| Run detail | Value |
| --- | --- |
| Host | Apple M6, 12 cores (`available_parallelism` 12), 32 GiB RAM, macOS 27.3 (26C62), local SSD |
| Toolchain | rustc 1.100.1, release profile (thin LTO, `codegen-units = 1`), bundled `duckdb` crate 1.20001.0 |
| Revision | Base `0f5c0a9`; the commit adding this section changes none of the crates the benchmark links |
| Trials | 5 per variant, competing variants interleaved, every sample retained in the report |
| Result | Exit `0`; `parity_ok: true` in all four sections; `parity_failures: []` |

Ratios divide the baseline median by the candidate median, so values above
one favor the candidate. The suite labels `faster` (≥ 1.05×), `flat`
(0.95×–1.05×) and `slower` (< 0.95×). All results are kept below, including
the slower ones.

### Compiled DAG

`baseline_legacy` replays the pre-M3 profile through the current crate: a
second SQL verification, one DuckDB thread and per-statement auto-commit.
`optimized` is the M3 build: one transaction, 4 DuckDB threads. The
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
| Store views, `bootstrap_sql` (3 connectors × 20,000 orders) | 15.982 ms | 1.058× vs `snapshot_copy`; 798,720-byte catalog |
| Store views, `snapshot_copy` | 16.913 ms | 3,158,016-byte snapshot |
| Local Iceberg export, 10,000 rows | 151.223 ms | 115,467 bytes; 66,128 rows/s |
| Local Iceberg export, 50,000 rows | 148.161 ms | 464,279 bytes; 337,471 rows/s |
| Iceberg parity re-read, 10,000 / 50,000 rows | 53.508 / 52.293 ms | Untimed in the export figure |

Both store-view modes produced identical row counts and revenue sums for
every relation. The Iceberg export has no pre-M3 baseline. Its time is
mostly fixed per publish, so throughput rises with row count. These figures
exclude network transports: `publish --live` against remote warehouses and
object stores is not benchmarked here.
