# Run the upstream Shopify, Stripe and Klaviyo packages on DuckDB

This example builds the unmodified `fivetran/shopify` 1.12.0 package against
the `shopify_fivetran` REST views. dbt writes its reporting models into a copy
of the demo database. Some optional entities have no rows in the demo.

The demo has no sales tax. `prepare_shopify.py` adds 5% tax to the $24 sale
on order 1006 in the reporting copy. The script replaces that copy each run.
The original demo database stays unchanged.

From the repository root, with Python 3.12 and `archway-data` on your path,
start with a new demo directory.

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r examples/dbt_commerce_smoke/requirements.txt
export DBT_SEND_ANONYMOUS_USAGE_STATS=false DO_NOT_TRACK=1
archway-data demo --dir ./archway-demo
export SHOPIFY_DUCKDB="$PWD/archway-demo/shopify_reporting.duckdb"
export DEMO_WORK_DIR="$PWD/archway-demo/work"
export DBT_PROJECT_DIR="$PWD/examples/dbt_upstream_shopify"
export DBT_PROFILES_DIR="$DBT_PROJECT_DIR"
python "$DBT_PROJECT_DIR/prepare_shopify.py"
dbt deps
dbt build
python "$DBT_PROJECT_DIR/check_results.py" shopify "$DBT_PROJECT_DIR/target/run_results.json"
```

The check reads dbt's build results and requires 103 successful upstream models
and 104 passing upstream data tests. It queries `shopify__orders`,
`shopify__order_lines` and `shopify__refunds` independently. For 24 orders and 12 customers, expect
$1,844 gross sales, $43 discounts, $162 returns, $1,639 net sales, $120
shipping, $1.20 tax and three restocked units across three refunds.

## Build Stripe

The Stripe project runs unmodified `fivetran/stripe` 1.12.0 against
`stripe_fivetran`. Using the same demo and Python environment, run the
following commands from the repository root.

```bash
export STRIPE_DUCKDB="$PWD/archway-demo/stripe_reporting.duckdb"
cp ./archway-demo/work/duckdb/stripe_raw.duckdb "$STRIPE_DUCKDB"
export DBT_PROJECT_DIR="$PWD/examples/dbt_upstream_shopify/stripe"
export DBT_PROFILES_DIR="$DBT_PROJECT_DIR"
dbt deps
dbt build
python "$DBT_PROJECT_DIR/../check_results.py" stripe "$DBT_PROJECT_DIR/target/run_results.json"
```

Expect 63 successful models and 48 passing data tests.

## Build Klaviyo

Use the same demo to run unmodified `fivetran/klaviyo` 1.6.0 against
`klaviyo_fivetran`. Its event view converts epoch seconds to timestamps.

```bash
export KLAVIYO_DUCKDB="$PWD/archway-demo/klaviyo_reporting.duckdb"
cp "$DEMO_WORK_DIR/duckdb/klaviyo_raw.duckdb" "$KLAVIYO_DUCKDB"
export DBT_PROJECT_DIR="$PWD/examples/dbt_upstream_shopify/klaviyo"
export DBT_PROFILES_DIR="$DBT_PROJECT_DIR"
dbt deps
dbt build
python "$DBT_PROJECT_DIR/../check_results.py" klaviyo "$DBT_PROJECT_DIR/target/run_results.json"
```

Expect 18 successful models and 20 passing data tests.
