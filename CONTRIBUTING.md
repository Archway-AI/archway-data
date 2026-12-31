# Contributing to Archway Data

Read the [code of conduct](CODE_OF_CONDUCT.md). Report vulnerabilities
through the [private reporting process](SECURITY.md).

## Build and test

Use Linux or macOS with Git, a C++ compiler, Python 3.11, and
[rustup](https://rustup.rs/). The workspace uses Rust 2024 and builds
bundled DuckDB. Allow time and memory for the first native build.

Run these commands from the repository root.

```sh
rustup toolchain install stable --component rustfmt --component clippy
cargo +stable build --locked -p archway-data-cli
./target/debug/archway-data --help
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
(cd python && python3 -B -m unittest archway_data_worker.test_server)
```

The checks assume stable is your active toolchain. Set
`CARGO_BUILD_JOBS=2` in your environment if native compilation exhausts
memory. The Python worker tests use the standard library. Live sources need
a separate Python environment with their connector dependencies.

## Find the implementation

Each directory under `crates/` has the prefix `archway-data-`.

| Crate suffix | Responsibility |
| --- | --- |
| core | Shared schemas, cron, locks, atomic files, and redaction |
| manifest | Versioned input validation and provider bindings |
| ledger | SQLite state and backfill chunks |
| worker | Python pool and subprocess supervision |
| engine | DuckDB transforms, store views, and reconciliation |
| rest | Declarative REST and GraphQL ingestion, built-in packs, and Connector Studio |
| sql-source | Native PostgreSQL and MySQL/MariaDB snapshots and PostgreSQL CDC |
| ops | Health, probes, metrics, alerts, and scaffolding |
| destinations | Publication routing and writers |
| transports | Live database, warehouse, and object-storage network transports |
| lakehouse | S3/R2/MinIO and GCS object-store clients, Iceberg REST Catalog v1 client, and remote Iceberg publisher |
| ui | Read-only dashboard |
| mcp | Agent tools over stdio and HTTP |
| bench | Release benchmark suite with value-level parity checks |
| cli | Commands, scheduling, and daemon lifecycle |

The Python RPC server lives in `python/archway_data_worker/`. Check the
[architecture guide](docs/architecture.md) before changing a shared format.

## Add a source

Start with an offline scaffold in a temporary directory.

```sh
sandbox=$(mktemp -d)
./target/debug/archway-data new-source orders_feed --output-dir "$sandbox"
python3 -I -B -m unittest discover -s "$sandbox/orders_feed" -p 'test_*.py'
```

Replace the fixture in `source.py` and extend `test_source.py` with mocked
responses. Follow the [connector guide](docs/connectors.md) to integrate
the generated manifest snippet and verify read-only access.

## Submit a pull request

- [ ] Describe the behavior change, compatibility impact, and test results.
- [ ] Add a regression test with synthetic data. Keep live calls out of CI.
- [ ] Run the checks above and update documentation and the changelog.
- [ ] Check the diff for credentials, database files, local paths, and raw rows.
- [ ] Sign off each commit with `git commit -s`.

By signing off, you certify the [Developer Certificate of Origin 1.1](https://developercertificate.org/).
Contributions are licensed under [Apache-2.0](LICENSE). Preserve applicable
attributions in [NOTICE](NOTICE).
