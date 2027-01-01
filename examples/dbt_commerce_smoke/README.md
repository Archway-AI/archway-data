# Build the commerce demo with dbt

Run these commands from the repository root with Python 3.12 and `archway-data` on your path.
Start with an empty demo directory.

```bash
python3.12 -m venv .venv
source .venv/bin/activate
export DBT_PROJECT_DIR="$PWD/examples/dbt_commerce_smoke"
export DBT_PROFILES_DIR="$DBT_PROJECT_DIR"
export DBT_SEND_ANONYMOUS_USAGE_STATS=false DO_NOT_TRACK=1
python3 -m pip install -r "$DBT_PROJECT_DIR/requirements.txt"

archway-data demo --dir ./archway-demo
export DEMO_WORK_DIR="$PWD/archway-demo/work"
export DBT_TARGET_DUCKDB="$PWD/archway-demo/commerce.duckdb"
dbt build
python3 "$DBT_PROJECT_DIR/check_views.py"
```

The profile attaches five raw files read-only. The event fact uses each sale or refund's
processing date and falls back to its own creation date. The daily mart groups by
`event_date` and `currency`. Group by `event_month` and `currency` for monthly totals.
Use `mart_shopify_orders` for the lifetime balance. The demo refund lines already
exclude the $2 retained per return. Shipping and tax credits reduce total sales separately.

UTC is the default. To report in store time, pass the same
`--vars '{"store_timezone":"America/New_York"}'` to build, run, and compile.
For non-UTC stores, dbt exports UTC offsets for 1970 through 2100. Recompile after
timezone rule changes. This lets the native transform use the same local dates
without loading a timezone extension.

The [independent ledger](financial_reference.sql) covers a January sale and February
return, test orders, gift cards, multiple currencies, shipping, taxes, fees, and an edit.
Run `cargo test --locked -p archway-data-rest --test shopify_certification` to check the
model SQL against the expected daily, monthly, and lifetime amounts.

ROAS divides attributed ad revenue by spend. MER divides net
sales by spend. The 30 days total $1,639 in net sales, with ROAS of 3.86 and MER of 4.68.
The demo charges no tax. The view check tests the two empty Shopify tax views
with a tax line in a temporary copy.

## Compare the Shopify models with the native transform

```bash
dbt run --select tag:shopify_only
dbt compile --select tag:shopify_only
python3 scripts/export_compiled_dag.py --project-dir "$DBT_PROJECT_DIR" \
  --manifest "$DBT_PROJECT_DIR/target/manifest.json" \
  --dbt-package dbt_commerce_smoke --select-tag shopify_only \
  --duckdb-version "$(python3 -c 'import duckdb; print(duckdb.__version__)')" \
  --output archway-demo/state/dbt-manifest-cache/shopify/smoke/compiled-dag.json
python3 "$DBT_PROJECT_DIR/shopify_manifest.py"
archway-data transform --no-skip-unchanged --connector shopify --manifest archway-demo/shopify-manifest.json \
  | python3 "$DBT_PROJECT_DIR/check_parity.py"
```

The exporter keeps dbt's SQL intact. Select all dependencies and use `source()`
for raw tables in one catalog. The manifest copy attaches Shopify as `raw_shopify`
and writes `work/analytics/commerce.duckdb`. Its filename matches dbt's target so
`ref()` resolves to the same catalog in each run. All five models must match on
column names, types, column order, and rows, including duplicate rows.
