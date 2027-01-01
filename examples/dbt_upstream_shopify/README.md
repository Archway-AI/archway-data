# Run the upstream Shopify and Stripe packages on DuckDB

This example builds the unmodified `fivetran/shopify` 1.12.0 package against
the `shopify_fivetran` REST views. dbt writes its reporting models into a copy
of the demo database. Some optional entities have no rows in the demo.

CI currently excludes `fivetran/klaviyo` 1.6.0 because `stg_klaviyo__event.sql`
casts `event.timestamp` from `BIGINT` directly to `TIMESTAMP` in DuckDB.
We track the compatibility view fix for the next wave.

From the repository root, with Python 3.12 and `archway-data` on your path,
start with a new demo directory.

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r examples/dbt_commerce_smoke/requirements.txt
export DBT_SEND_ANONYMOUS_USAGE_STATS=false DO_NOT_TRACK=1
archway-data demo --dir ./archway-demo
export SHOPIFY_DUCKDB="$PWD/archway-demo/shopify_reporting.duckdb"
cp ./archway-demo/work/duckdb/shopify_raw.duckdb "$SHOPIFY_DUCKDB"
export DBT_PROJECT_DIR="$PWD/examples/dbt_upstream_shopify"
export DBT_PROFILES_DIR="$DBT_PROJECT_DIR"
dbt deps
dbt build
python "$DBT_PROJECT_DIR/check_results.py" shopify "$DBT_PROJECT_DIR/target/run_results.json"
```

The check reads dbt's build results and requires 103 successful upstream models
and 104 passing upstream data tests.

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
