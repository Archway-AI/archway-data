# Move Shopify reporting from Fivetran to Archway in seven days

Keep Fivetran and the production dbt job running until the new reports pass their checks.
Dual-run for 7 days. Days 1 and 2 connect and backfill. Days 3 through 6 run four consecutive daily shadow-diff parity gates. Day 7 is cutover.
This plan requires four consecutive daily `ready_to_cutover` certificates with `coverage.complete` set to `true`.
Extend the comparison period if a day fails or a snapshot is stale.
`archway-data migrate --assess` prints the same schedule in its cutover checklist.

## Day 1. Assess the inventory and create the project

Export the Fivetran connector inventory to `connectors.json`. Remove credentials before you save the file.
Run these commands from a private working directory.

```sh
umask 077
archway-data migrate --assess --from fivetran --input connectors.json --format text
archway-data init --bundle shopify-growth --dir shop
```

Review the assessment for unsupported sources and backfill needs.
Match the Shopify history window in `shop/sources/shopify/source.rest.json` to the Fivetran export.
List the tables and money columns your dbt models need.
Save the current production dbt target and source settings for rollback.
These steps cover only the Shopify connector in the bundle.

## Day 2. Check read access

Supply `SHOPIFY_SHOP_DOMAIN` and `SHOPIFY_ACCESS_TOKEN` through your secret manager.
Use a dedicated app with the [required read scopes](shopify-guide.md#authorize-the-shopify-app).

```sh
archway-data connect --live-probe --require-readonly \
  --manifest shop/store-manifest.json --connector shopify
```

Stop if the scope request fails, any scope is missing, or the app has write access.
The Shopify probe reads grants with GET, but the sync sends GraphQL queries with POST.
The strict check therefore returns `readonly_scope_violation` and exit code 2 even for read-only grants.
If your policy requires automated proof, stop here.
If it permits manual review, verify the app grants in Shopify and inspect the configured queries for mutations.
Record approval only when `probe.ok` is true and both `probe.missing_scopes` and `probe.write_scopes` are empty.

Complete the historical load before the first daily comparison.
For more than 10,000 orders, follow the [Shopify backfill steps](shopify-guide.md#backfill-more-than-10000-orders).
If you combine bulk and incremental data, compare the combined reporting file in the next step.

## Days 3 through 6. Run both syncs and compare each day

Run the Shopify sync alongside the scheduled Fivetran sync. Wait for both jobs to finish.
Stop on a failed or truncated sync.

```sh
archway-data sync --manifest shop/store-manifest.json --connector shopify --force
```

Export the Fivetran destination tables to the `shopify` schema in a local `fivetran.duckdb`.
Use the same store, UTC cutoff, history window, and deletion rules as Archway.
Keep the snapshots private. Checkpoint both databases and close their writers before comparison.
Create a fresh directory for each run so an old certificate cannot pass for today's result.

```sh
(
  umask 077
  run=$(mktemp -d "./cutover-$(date -u +%F)-XXXXXXXX") || exit 2
  cd "$run" || exit 2
  archway-data shadow-diff --preset shopify-fivetran --format markdown --out-md cutover-cert.md \
    --table order:id --money-col order:total_price \
    --date-col order:created_at --currency-col order:currency \
    --archway-db ../shop/work/duckdb/shopify_raw.duckdb \
    --reference-db ../fivetran.duckdb
)
```

Check the certificate against your Day 1 list.
The preset checks `order`, `order_line`, `refund`, `customer`, `product`, and `transaction` in `shopify_fivetran` and `shopify`.
The preset compares `id` values. It uses the digits in `gid://shopify/<Type>/<digits>` when the type matches the table.
For example, `gid://shopify/Refund/501` matches numeric ID `501`. Custom comparisons without the preset keep the original keys.
Use distinct snapshots or distinct tables or schemas in one file. The command rejects a table or view compared with itself.

Read the `coverage` object before you count the day.
It lists `requested_tables`, `compared_tables`, `omitted_tables`, and `one_sided_money_columns`, each with the side that holds the column.
`mode` is `full_preset` when the preset ran and `custom_tables` for a custom subset.
The verdict is `incomplete` whenever a requested table is missing from either snapshot or a preset money column exists on only one side.
Only a complete comparison can return `ready_to_cutover`.
Use `--allow-partial` (MCP `allow_partial`) to accept a matching subset for investigation. That run returns `ready_to_cutover_partial` and exit code 0, and it never counts toward the four days.
Markdown lists every omission. The example requires orders and their daily totals even if both snapshots lack them.
Repeat `--table` and `--money-col` for every other table and amount your models require.
For a renamed table with a composite key, use `--table order_line=lines:order_id,id`.

Review row counts, duplicate keys, keys unique to each side, and totals by date and currency.
For money comparisons, the preset groups `created_at` by UTC day. If either side has this column, both need it. It treats timestamps without an offset as UTC.
It looks for a shared `currency` column first, then `presentment_currency`, then `currency_code`.
In the date column, `ALL` means all days. In the currency column, `ALL` means Albanian lek and `UNSCOPED` means no currency grouping.
`UNKNOWN` marks a null date or currency.
If a table contains several currencies, require its currency column before accepting the result.
The command sums amounts at six decimal places and compares non-null counts for each group.
Two all-null groups match. A null amount and a recorded zero differ even with a positive tolerance.
Keep the default zero tolerance. Test other fields in dbt.

| Exit code | Action |
| --- | --- |
| 0 | Archive the `ready_to_cutover` certificate with the cutoff and both database digests. Count one result per distinct daily snapshot. A `ready_to_cutover_partial` result from `--allow-partial` does not count. |
| 1 | For `unverified_empty`, check why both exports have no rows. For `mismatch` or `incomplete`, check delayed updates, `coverage.omitted_tables`, `coverage.one_sided_money_columns`, and currency mapping. Restart the four-day count after the fix. |
| 2 | Fix the arguments, permissions, or snapshot files. Repeat the check before counting that day. |

The report excludes customer rows and raw keys. Treat SHA-256 key samples as sensitive because someone can guess short IDs.
Use `--sample-limit 0` to omit all key hashes and keep the difference counts.
The default is 10 samples per side per table. The maximum is 50.

## Day 7. Switch the dbt source without downtime

1. Confirm four consecutive daily passes from Days 3 through 6 and a current Archway sync. Keep serving the existing production models.
2. Configure a separate `shadow` dbt target with its own output schema. For [dbt-duckdb](shopify-guide.md#run-the-upstream-shopify-dbt-package), point it at a private reporting copy of the checkpointed Archway file.
3. In the dbt project, build the replacement models against the compatibility views.

   ```sh
   dbt deps --profiles-dir .
   dbt build --profiles-dir . --target shadow --vars '{"shopify_schema":"shopify_fivetran","shopify_api":"rest"}'
   ```

4. Verify the dbt tests, report freshness, and daily sales by currency. Configure the scheduled job to use the tested source settings and refresh the reporting copy after each sync.
5. Switch the reporting views to the new models in one transaction. Check the live dashboards and the next scheduled build. Only then pause the Fivetran connector.

If a check fails, keep or resume Fivetran and confirm it has caught up.
Restore the saved dbt settings and switch the reporting views back together.
Keep both sets of models until the rollback window closes.
