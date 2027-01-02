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

The native `stripe` pack extracts Boolean `livemode` for charges and
subscriptions. Unmodified `fivetran/dbt_stripe` reads `stripe_fivetran.charge`
and `stripe_fivetran.subscription_history` directly with its default
`stripe__using_livemode: true`. Cycle 2 verifies that `stg_stripe__charge`
keeps all 25 live charges and excludes `ch_test_excluded`, which has
`livemode = false`.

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

## Read the machine-readable contract

[`docs/upstream-dbt-contract.json`](../../docs/upstream-dbt-contract.json) states
what these three packages can rely on. Its schema is
`archway.upstream-dbt-contract/1`. Each package entry records:

| Field | Content |
| --- | --- |
| `package` | Package name, pinned version, lockfile hash and dependencies from `package-lock.yml` |
| `fivetran_schema` | The schema the package reads, such as `shopify_fivetran` |
| `tested_models`, `tested_data_tests` | The counts `check_results.py` requires in both cycles |
| `required_feature_flags` | Every var in `dbt_project.yml`, and the default of every Boolean `*using*` switch in the installed package |
| `required_provider_permissions` | The provider scopes or read endpoints the native pack needs |
| `relations` | Every view in the schema with its DuckDB column types and nullability, `populated` or `intentionally_empty` status, and history and deletion behavior |
| `unsupported_fivetran_tables` | Upstream tables the pack does not provide, each with a `reason` and an `impact` |
| `known_semantic_differences` | Behavior that differs from Fivetran, with the file that documents it |

Column types, nullability and status come from the built reporting databases.
History and deletion behavior comes from the
[compatibility matrix](../../docs/compatibility-matrix.json). All 49 views are
populated by the demo, and every view column is nullable. No view emits
`_fivetran_deleted`. A child view refreshed with its parent reports
`replace_by_parent`.

The unsupported tables come from the package's own source definitions in
`target/manifest.json`. Shopify lists 32, including `metafield`, and the
Shopify Payments tables `payout` and `balance_transaction`. Stripe lists 12.
Klaviyo lists none.

Check the contract after the loop above, with the three `*_DUCKDB` variables
still set:

```bash
python -B "$root/upstream_contract.py" --verify
```

It exits nonzero on a package version change, a missing view, a column, type
or nullability change, an empty view, or an upstream table that the contract
does not list. After an intended change, regenerate the file and commit it:

```bash
python -B "$root/upstream_contract.py" --update
```

`--verify-static` needs no database and no installed module. It checks the
file against `packages.yml`, `package-lock.yml`, `dbt_project.yml`,
`check_results.py` and the compatibility matrix. The unit tests use it:

```bash
python3 -B "$root/upstream_contract.py" --verify-static
python3 -B -m unittest examples/dbt_upstream_shopify/test_upstream_contract.py
```
