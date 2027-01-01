# Test two sync cycles with Shopify, Stripe and Klaviyo on DuckDB

Run the unmodified Fivetran packages against the demo's compatibility views.
Use Python 3.12, Bash and an `archway-data` binary on your path.
Start in the repository root with a new demo directory.

```bash
set -euo pipefail
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r examples/dbt_commerce_smoke/requirements.txt
export DBT_SEND_ANONYMOUS_USAGE_STATS=false DO_NOT_TRACK=1
archway-data demo --dir ./archway-demo
export DEMO_WORK_DIR="$PWD/archway-demo/work"
export SHOPIFY_DUCKDB="$PWD/archway-demo/shopify_reporting.duckdb"
export STRIPE_DUCKDB="$PWD/archway-demo/stripe_reporting.duckdb"
export KLAVIYO_DUCKDB="$PWD/archway-demo/klaviyo_reporting.duckdb"
root="$PWD/examples/dbt_upstream_shopify"
python "$root/prepare_shopify.py"
cp "$DEMO_WORK_DIR/duckdb/stripe_raw.duckdb" "$STRIPE_DUCKDB"
cp "$DEMO_WORK_DIR/duckdb/klaviyo_raw.duckdb" "$KLAVIYO_DUCKDB"

for cycle in 1 2; do
  if [[ "$cycle" == 2 ]]; then python "$root/evolve.py"; fi
  for package in shopify stripe klaviyo; do
    export DBT_PROJECT_DIR="$root"
    if [[ "$package" != shopify ]]; then export DBT_PROJECT_DIR="$root/$package"; fi
    export DBT_PROFILES_DIR="$DBT_PROJECT_DIR"
    if [[ "$cycle" == 1 ]]; then dbt deps; fi
    dbt build
    python "$root/check_results.py" "$package" "$DBT_PROJECT_DIR/target/run_results.json" "$cycle"
  done
done
```

Each cycle must pass every upstream model and test.

| Package | Models | Data tests | Cycle 1 | Cycle 2 |
| --- | ---: | ---: | --- | --- |
| `fivetran/shopify` 1.12.0 | 103 | 104 | $1,639 net sales, 3 restocks | $1,591.50 net sales, 4 restocks |
| `fivetran/stripe` 1.12.0 | 63 | 48 | $1,696.05 net before payouts, 3 active subscriptions | $1,647.10 net before payouts, 3 active subscriptions |
| `fivetran/klaviyo` 1.6.0 | 18 | 20 | 24 events worth $1,801 | 25 events worth $1,840.50 |

Cycle 1 uses reporting copies. `prepare_shopify.py` adds $1.20 tax to order
1006 in the Shopify copy. The original demo files stay unchanged.

The demo uses test data, so [the Stripe project](stripe/dbt_project.yml)
sets `stripe__using_livemode: false` to select test rows. The native `stripe`
pack does not yet extract `livemode`, and the demo omits it. Stripe staging
excludes rows with a `NULL` value in either mode. To keep the demo rows,
two views add `false as livemode` to charges and subscription history in
the reporting copy only.

Cycle 2 simulates a second sync by changing raw rows in the same copies.
`evolve.py` adds a $39.50 shirt to order 1003 and refunds $87 for one
restocked pack from order 1002. Stripe records the charge, a $1.45 fee and
the refund. Klaviyo records a $39.50 event for an existing profile. The two
campaigns and 12 people stay in the marts.

Shopify's REST package defaults to tables. The local `dbt_project.yml` selects
incremental `delete+insert` writes for `shopify__orders` and
`shopify__order_lines` using their upstream unique keys. The upstream SQL
still reads all input rows. The second check verifies that both tables kept
their cycle 1 comments and the edited rows appear exactly once. A full
refresh would lose those comments.
