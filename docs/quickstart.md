# Quickstart

Run an offline commerce sync, then connect a Shopify store and query its orders in DuckDB.

## 1. Install Archway Data

Choose one installation method. The native binary runs the demo and the built-in REST packs without Python.

**Homebrew.** If the Archway tap carries the release, run `brew install archway-ai/tap/archway-data`. Homebrew installs formulae only from taps. To use the formula from the [GitHub release](https://github.com/Archway-AI/archway-data/releases/tag/v0.5.0), download `archway-data.rb` and install it through a local tap.

```sh
brew tap-new --no-git "$USER/local"
cp archway-data.rb "$(brew --repository "$USER/local")/Formula/"
brew install "$USER/local/archway-data"
```

**Release archive.** Pick `x86_64-unknown-linux-gnu` for Intel or AMD Linux, `aarch64-unknown-linux-gnu` for Arm Linux, or `aarch64-apple-darwin` for Apple silicon. Linux binaries require glibc 2.36 or later. This example checks the selected archive against the release checksum before extracting the binary.

```sh
(
  set -eu
  cd "$(mktemp -d)"
  target=x86_64-unknown-linux-gnu
  archive="archway-data-v0.5.0-${target}.tar.gz"
  release=https://github.com/Archway-AI/archway-data/releases/download/v0.5.0
  curl -fLO "$release/$archive"
  curl -fLO "$release/SHA256SUMS.txt"
  awk -v f="$archive" '$2 == f {print; found=1} END {exit !found}' SHA256SUMS.txt > selected.sha256
  shasum -a 256 -c selected.sha256
  tar -xzf "$archive" archway-data
  mkdir -p "$HOME/.local/bin"
  install -m 755 archway-data "$HOME/.local/bin/archway-data"
)
export PATH="$HOME/.local/bin:$PATH"
```

**Source.** From the v0.5.0 repository root, use stable Rust with edition 2024 support, a C++ compiler, CMake and pkg-config.

```sh
cargo install --locked --path crates/archway-data-cli
```

Check the installed binary with `archway-data --version`. It should print `archway-data 0.5.0`.

**Docker.** With Docker Compose and a source checkout, use the Compose command in step 2. The first image build downloads dependencies and compiles DuckDB.

## 2. Try the offline demo in five seconds

Start the demo in a writable directory. It creates `archway-demo/` there.

```sh
archway-data demo --serve
```

For Docker, start the same demo from the repository root.

```sh
docker compose -f docker-compose.quickstart.yml up
```

The demo reads 30 days of synthetic responses over loopback. It needs no provider credentials or internet connection after installation. Five connectors load 557 rows. Four parity checks pass and the Parquet Lake export writes 55 files.

Check the four tabs in [the dashboard](http://127.0.0.1:4120).

| Tab | What to look for |
| --- | --- |
| Overview | Five enabled connectors, zero failures and a completed sync. |
| Connectors & Schema Drift | Each connector's drift policy, changes and Parquet Lake target. |
| Publish Receipts | Select the sync receipt to see rows and tables published for each connector. |
| Doctor Preflight | Fourteen checks pass, with zero warnings or failures. |

Press Ctrl+C to stop the dashboard. The native run leaves its files in `archway-demo/`. The container stores its demo on tmpfs and discards it when stopped.

## 3. Create a store project

Run one of these commands. Choose the growth bundle for `shopify`, `klaviyo`, `meta_ads`, `google_ads`, and `stripe`.

```sh
archway-data init --dir shop --bundle shopify-growth
```

The subscription bundle adds Recharge to those five sources.

```sh
archway-data init --dir shop --bundle shopify-subs
```

The Plus bundle adds [five preview packs](connectors.md#connector-certification-matrix) to the subscription bundle for 11 connectors.

```sh
archway-data init --dir shop --bundle shopify-plus
```

The DTC bundle adds [five more previews](fivetran-erd-packs.md#shopify-dtc-previews) to Plus for 16 connectors. Verify each preview against a live account before production use.

```sh
archway-data init --dir shop --bundle shopify-dtc
```

For a smaller stack, pass `--pack` once per source.

```sh
archway-data init --dir shop --pack shopify --pack stripe
```

Open `shop/store-manifest.json` to see the enabled connectors and their hourly schedules. Each bundle source has a spec and a `compat_views.sql` file under `shop/sources/<name>/`. The native loader creates the DuckDB compatibility views during sync.

## 4. Connect, sync and reconcile

Enter the project directory and make a private copy of the credential template.

```sh
cd shop
umask 077
cp .env.example .env
```

Edit `.env` with a text editor. Use shell-quoted values and a read-only credential scoped to each account. For Shopify, fill in `SHOPIFY_SHOP_DOMAIN` and the access token the generated source expects. For a client credentials app, change the auth block and the required environment names first. See the [Shopify guide](shopify-guide.md). Keep `.env` out of version control.

Load the variables into your shell. Check the local setup before contacting the providers.

```sh
set -a
. ./.env
set +a
archway-data doctor --manifest store-manifest.json
archway-data connect --manifest store-manifest.json --live-probe
archway-data sync --manifest store-manifest.json
```

Resolve any missing credential names or failed probes before syncing. Each successful connector writes a file in `work/duckdb/`. Shopify writes `shopify_raw.duckdb` with the physical `src_shopify` tables and `shopify_fivetran` views.

Shopify projects include three reconciliation checks. To compare the order counts in the raw table and the view, append this object to `reconcile.checks` in `store-manifest.json`.

```json
{
  "name": "shopify_view_order_count",
  "connector": "shopify",
  "kind": "row_count_parity",
  "duckdb_sql": "SELECT count(*) FROM src_shopify.orders",
  "reference_sql": "SELECT count(*) FROM shopify_fivetran.\"order\""
}
```

```sh
archway-data reconcile --manifest store-manifest.json
```

Look for `"status":"ok"` on the check itself. A project with reconciliation disabled reports `skipped` and exits successfully. For a money check, see the [Shopify accounting example](shopify-guide.md).

## 5. Build a dbt model over the synced orders

The [commerce smoke project](../examples/dbt_commerce_smoke/) compares dbt results with the native executor. To read orders from your own store, create a small dbt project under `shop/`. Run it between syncs so the loader can get its write lock. Use a virtual environment for dbt Core and its DuckDB adapter.

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install 'dbt-core<2' dbt-duckdb
mkdir -p reporting/models
cd reporting
```

Name the project and its profile in `dbt_project.yml`.

```yaml
name: commerce
version: "1.0"
config-version: 2
profile: commerce
```

Create `profiles.yml` in the same directory. Models go into a separate analytics file. A read-only attachment gives the adapter access to the synced orders.

```yaml
commerce:
  target: local
  outputs:
    local:
      type: duckdb
      path: reporting.duckdb
      attach:
        - path: ../work/duckdb/shopify_raw.duckdb
          alias: raw_db
          read_only: true
```

Save the order count query as `models/order_count.sql`.

```sql
{{ config(materialized='table') }}
select count(*) as orders
from raw_db.shopify_fivetran."order"
```

```sh
dbt build --profiles-dir .
cd ..
```

The model writes one row to `reporting/reporting.duckdb`. For recurring transforms without a Python process, follow the [commerce smoke project](../examples/dbt_commerce_smoke/) to compile the models and export the [compiled DAG](../scripts/export_compiled_dag.py). Configure the manifest's `dbt_packages_repo`, `dbt_python`, and Shopify `transform` block for that project. Once the DAG exists at `state/dbt-manifest-cache/shopify/<cache_key>/compiled-dag.json`, run the native transform.

```sh
archway-data transform --manifest store-manifest.json --connector shopify
```

A matching artifact returns `transform_mode` set to `compiled_dag_cache_hit`. Regenerate the DAG after editing model SQL or the dbt project configuration.

## 6. Schedule syncs and monitor the store

Start the scheduler in `shop/` with the scoped environment still loaded.

```sh
archway-data daemon --manifest store-manifest.json
```

From another terminal in `shop/`, load the same environment as in step 4. Read the health and Prometheus endpoints, then start the read-only dashboard.

```sh
curl -fsS http://127.0.0.1:9108/healthz
curl -fsS http://127.0.0.1:9108/metrics
archway-data ui --manifest store-manifest.json
```

Open [the store dashboard](http://127.0.0.1:4120). Its Overview tab reports the last successful sync and lag for each connector.
