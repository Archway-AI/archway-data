# Declarative REST sources

`archway-data-rest` reads REST responses over HTTP and writes directly to DuckDB. The Rust library needs no Python worker. Use [a native project](connectors.md#create-a-native-project) with the CLI.

## Source file

Save this as `source.rest.json`. Replace the example host before live use.

```json
{
  "schema": "archway.rest-source/1",
  "name": "example_store",
  "base_url": "https://api.example.com/v1",
  "auth": {"type": "bearer", "env": "STORE_ACCESS_TOKEN"},
  "streams": [{
    "name": "orders",
    "path": "/orders",
    "records_path": "results",
    "primary_key": ["shop.id", "id"],
    "write_disposition": "merge",
    "pagination": {"type": "cursor", "next_path": "paging.next", "param": "after"},
    "incremental": {
      "cursor_field": "updated_at", "cursor_param": "since",
      "cursor_format": "iso8601", "lookback_seconds": 300
    }
  }]
}
```

Save this response as `fixtures/page1.json`.

```json
{"results":[{"shop":{"id":1},"id":42,"updated_at":"2025-01-02T03:04:05Z"}]}
```

Run this example from a Rust caller with Tokio and the crate as dependencies.

```rust
use archway_data_rest::{Result, test_rest_source_offline};
use std::path::Path;

#[tokio::main]
async fn main() -> Result<()> {
    let report = test_rest_source_offline(
        Path::new("source.rest.json"), Path::new("fixtures")
    ).await?;
    assert!(report.passed);
    assert_eq!(report.streams[0].rows_after_second, 1);
    Ok(())
}
```

## Execution

Deserialize with `serde_json::from_slice::<RestSourceSpec>` and call `spec.validate()?`. The caller supplies a scoped `BTreeMap<String, String>` containing the available values named by `spec.all_env_names()`. Keep credentials out of the spec, fixtures, and logs.

```rust
use archway_data_rest::{ExecutionOptions, RestSourceExecutor, RestSourceSpec, RestSyncReceipt, Result};
use std::{collections::BTreeMap, path::Path};

async fn ingest(spec: &RestSourceSpec, env: &BTreeMap<String, String>) -> Result<RestSyncReceipt> {
    let options = ExecutionOptions::default();
    RestSourceExecutor::probe(spec, env, options).await?;
    RestSourceExecutor::sync(spec, env, Path::new("store.duckdb"), "raw", options).await
}
```

- Source names match `^[a-z][a-z0-9_]{1,48}$`. Stream and dataset names are ASCII SQL identifiers of at most 64 characters. The engine reserves the `_archway_` prefix.
- Paths extend the base URL path. Put query values in `query_params`. Stream `headers` override `default_headers`. The default method is `get`. Use `post` only with read-only search endpoints or GraphQL queries. Restrict the credential to read access. The library cannot verify a remote endpoint's side effects.
- The probe reads one page of the first stream without opening DuckDB. An explicit `probe` accepts `path`, `method`, `query_params`, `body`, and `records_path`. The records path must select an array of objects. Use an empty path for a root array.
- HTTPS is required. The client filters private addresses, refuses redirects, and follows only same-origin links. Tests can enable `allow_loopback_http` for `127.0.0.1`, `[::1]`, or `localhost`. Defaults limit each response to 32 MiB and allow four retries for 429, 500, 502, 503, and 504. The default wait cap is 60 seconds. For Meta throttles, the client also reads the longest positive `estimated_time_to_regain_access` in `x-business-use-case-usage`. It converts minutes to seconds and applies the same wait cap.
- By default, each stream commits its rows and any child tables as it finishes. Incremental cursors in `_archway_rest_state` advance together only after every stream finishes without truncation, so a failed or truncated sync advances none. Earlier streams' rows remain committed if a later stream fails, and the retry reloads them from the old cursor. `merge` and `insert_only` absorb that replay, but an `append` stream in a multi-stream source can duplicate rows when a sibling stream fails, so prefer `merge` or `insert_only` there. `merge` keeps the last row for each supported scalar key tuple. In both versions, `append` is the default and adds every row, including repeated keys on later pages or runs. Version 2 also supports `insert_only` for immutable events. It keeps the first row for each key. Choose it explicitly when a replay should skip existing keys. `replace` reloads the snapshot.
- Tables retain `_archway_raw_json`, `_archway_pk`, `_archway_cursor`, and `_archway_extracted_at`. Each table can promote up to 512 scalar fields with valid column names across all syncs. Metadata columns do not count toward this limit. Additional fields remain in `_archway_raw_json`. Type conflicts in inferred columns widen to `VARCHAR`. Receipt bytes count the UTF-8 record JSON after deduplication. Request counts include retries and token exchanges.

## Authentication and pagination

| Auth type | Fields |
| --- | --- |
| `none` | Default |
| `bearer` | `env` |
| `api_key_header` | `header`, `env`, optional literal `prefix` including any space |
| `basic` | `username_env`, `password_env` |
| `oauth2_client_credentials` | `token_url`, `client_id_env`, `client_secret_env`, optional `scope` |
| `oauth2_refresh_token` | Same client fields plus `refresh_token_env`, without `scope` |

The OAuth2 cache lasts for one execution. It uses `expires_in` as the token lifetime, or five minutes if omitted. The client refreshes on the next request once the remaining lifetime falls to 60 seconds or half the lifetime, whichever is shorter.

| Pagination type | Fields |
| --- | --- |
| `none` | One response by default |
| `cursor` | `next_path`, `param`, optional `location` and `omit_incremental_on_next_page` (v2 only) |
| `next_link` | `link_path` for a relative or absolute URL |
| `link_header` | `rel`, typically `next` |
| `offset` | `offset_param`, `limit_param`, `page_size`, optional `start_offset` |
| `page_number` | `page_param`, `page_size`, `start_page`, optional `page_size_param` |

Pagination `location` and incremental `cursor_location` default to `query_param`. For `json_body_placeholder`, use the parameter name in braces, such as `"variables":{"after":"{{after}}","since":"{{since}}"}`. A single cursor can use `{{cursor}}`. An absent cursor becomes JSON null. Numeric pagination also fills `{{page}}` or `{{offset}}` and `{{limit}}` in a POST body.

By default, cursor pagination sends the incremental query parameter on every page. In v2, set `pagination.omit_incremental_on_next_page` to `true` when the page cursor already includes the filter. Recharge uses this option to send `updated_at_min` only on the first request. Later requests send `limit` and `cursor`.

The incremental cursor starts at optional `initial_value`. The engine compares RFC 3339 timestamps for `iso8601`, integers for `epoch_seconds` and `epoch_millis`, and lexical values for `string`. For `iso8601` cursors and `timestamptz` columns, the engine treats timestamps such as `2026-01-01T12:00:00` without an offset as UTC. A `date` column keeps the calendar date as written. Lookback applies only to persisted time values. In v2, set `cursor_template` to wrap the outgoing incremental value. For example, `"cursor_param": "filter"` with `"cursor_template": "greater-or-equal(datetime,{{cursor}})"` binds a date filter while preserving the raw stored cursor.

### Stream limits and recovery

`max_pages` defaults to 1,000 and accepts 1 through 1,000,000. `max_records` is optional. Each stream receipt includes `truncated`, which defaults to `false`. It is `true` if a limit cuts a page short or stops a stream whose pagination indicates another page. For offset and page-number pagination, a full page indicates another page. Reaching a limit exactly at a known end leaves `truncated` false.

A truncated sync commits the selected rows to the database it loads and updates `rows_total` and `updated_at_utc` there. It preserves the incremental cursor in `_archway_rest_state.cursor_value`. On the first run the cursor stays `NULL`, even if the stream has an `initial_value`. For a `rest_source` connector, that database is the private working copy (`<stem>.resume.duckdb`) or, with `sync --allow-truncated`, a preview copy. The production raw database always stays untouched and is replaced only by a complete, accepted load. The working copy, and the truncated rows in it, is discarded at the end of the run unless the run left resumable fan-out progress in `<stem>.resume.duckdb`: a checkpointed child-stream worklist, or a truncated parent stream whose unvisited parents the next run must reach (see [resume a fan-out](connectors.md#resume-a-fan-out)). A preview copy keeps its rows under the preview directory. See [staging and previews](connectors.md#truncated-syncs-and-previews).

Raise the limits to cover the full window and run the sync again. The next run starts from the same cursor and can read the same rows again. Use `merge` with a stable primary key to avoid duplicates. A complete sync can advance the cursor to the highest value it read.

CLI and daemon syncs checkpoint `merge` and `insert_only` streams every 50 pages by default. Set `ARCHWAY_REST_CHECKPOINT_PAGES` to a positive page count to change the interval or to `0` to disable checkpoints. Rust callers can opt in through `ExecutionOptions::checkpoint_every_pages`. Each checkpoint commits the rows and child tables written so far. A retry starts from the previous completed cursor. The receipt sums writes across all checkpoints. Append, replace, `scd2`, `replace_window`, and `replace_by_parent` streams commit once per stream.

## Version 2

Set `schema` to `archway.rest-source/2` to use `parent_stream`, `async_job`, `child_tables`, or `column_map`. Version 1 rejects these fields even when they are empty or null. Both versions reject unknown configuration fields. Dotted paths in v1 traverse objects only. In v2, a numeric path segment also indexes an array, starting at zero. For example, `items.0.id` reads the first item's ID in v2.

### Tenant settings and column types

Declare tenant-specific settings in `vars`. For example, this source binds an account ID from the environment. Validation and fixture replay use the example.

```json
{
  "schema": "archway.rest-source/2",
  "name": "campaign_reports",
  "base_url": "https://example.com",
  "vars": {
    "account": {
      "env": "META_ADS_ACCOUNT_ID",
      "format": "prefixed_digits",
      "normalizers": ["trim", "strip_dashes", {"ensure_prefix": "act_"}],
      "example": "12345"
    }
  },
  "streams": [{"name": "campaigns", "path": "/{{var.account}}/campaigns"}]
}
```

A variable is required by default. A `default` supplies a runtime fallback. Set `required` to `false` for an optional header variable. The runtime drops a header that references an unset optional variable. Set `secret` to `true` to scrub its value from receipts. Public tenant IDs remain visible.

On a stream or child table, `column_types` maps output column names to `varchar`, `bigint`, `double`, `decimal`, `boolean`, `date`, `timestamptz`, or `json`. For example, `"column_types": {"amount": "decimal", "items": "json"}` creates a `DECIMAL(18,4)` column and a JSON column. A projected table uses the names from `column_map` and its injected foreign key. Blank strings become SQL null for all declared types except `varchar`. A value that cannot be converted fails the active transaction.

### Migration note for v2

In both v1 and v2, `"write_disposition": "append"` always appends every occurrence, including duplicates on replay. Upgrading the schema alone does not deduplicate rows. For immutable events, set `"write_disposition": "insert_only"` in v2 and declare a stable `primary_key`. The first row for each key wins, even across runs.

### Keep history or replace a reporting window

Set `write_disposition` to `scd2` to keep a history of changes. Give each table a primary key. The loader hashes the promoted values and opens a new version only when those values change. The last row for a key wins within a sync. A refreshed inline array closes any missing children.

Read current versions with `WHERE _archway_is_current`. Version times run from `_archway_valid_from` up to, but excluding, `_archway_valid_to`. Current versions have no end time. When you switch from `merge`, keep the same keys and projection. On the first sync, the loader hashes existing rows from their saved JSON and uses their extraction times as the initial start times.

For a report that omits zero values, use `merge` with `replace_window`. This example requires an endpoint that returns all rows for the past 30 days.

```json
{
  "name": "daily_spend",
  "path": "/reports/last_30_days",
  "records_path": "rows",
  "write_disposition": "merge",
  "primary_key": ["account_id", "day", "campaign_id"],
  "column_types": {"day": "date", "account_id": "bigint", "spend": "decimal"},
  "replace_window": {
    "date_column": "day",
    "lookback_days": 29,
    "timezone": "America/New_York",
    "partition_columns": ["account_id"]
  }
}
```

The loader stages all pages. On completion it deletes the rows dated in the half-open range `[start, end)` and merges the staged rows in the same transaction. A failed fetch or insert preserves the previous report.

- `end` is the day after the window's local today, so the local today is replaced.
- `start` is the local today minus `lookback_days`. The window covers `lookback_days + 1` days. Set `exact_window_days` to replace exactly that many days ending on the local today. In that case `start` is the local today minus `exact_window_days - 1`. `lookback_days` must still be positive.
- `include_today` is a boolean that defaults to `true`. Set it to `false` to end the window before the local today: `end` is the local today, so rows dated today are never deleted. With `exact_window_days`, `start` is then the local today minus `exact_window_days`, and the window is exactly that many days before today.
- The local today comes from `timezone`, an IANA name such as `America/New_York`. Without `timezone`, dates are UTC. An unknown name fails validation.
- Rows dated before `start` or on or after `end` are not deleted. They survive until a later sync returns them.

For example, at 03:00 UTC on 10 March 2026, `America/New_York` is still 9 March. With `exact_window_days: 3`, the loader deletes `[2026-03-07, 2026-03-10)` and keeps earlier and later dates. With `include_today: false` as well, it deletes `[2026-03-06, 2026-03-09)` and keeps 9 March.

Choose a window inside the provider's query range and set `timezone` to the zone that the provider uses for report dates. Google Ads and GA4 request the 30 days before today in the account or property time zone. Their built-in packs set `exact_window_days: 30`, `include_today: false`, and `timezone: "{{var.timezone}}"`, which defaults to `"UTC"`, so each sync replaces exactly the half-open local calendar range `[local_today - 30 days, local_today)`. Set the `timezone` variable to the account or property time zone. Older rows still merge by primary key when the provider returns them. The [compatibility matrix](compatibility-matrix.md) lists the window behavior of the built-in reporting packs.

Declare a `date` column, a positive lookback, and types for all partition columns. Each returned row needs a date and every partition value. Only partition tuples present in the report are replaced. Google Ads supplies its customer ID in the request path even when the report is empty. Omit `partition_columns` to replace the whole window, including on an empty response.

Use this setting on a standalone report without `incremental`, `parent_stream`, `child_tables`, `async_job`, or `max_records`. Set `max_pages` above the expected page count. Reaching that limit on a paginated report aborts the write because the loader cannot confirm that the report is complete.

### Parent requests and nested tables

This spec requests orders for each shop. It maps two source fields to SQL columns and writes each order's items to a sibling table.

```json
{
  "schema": "archway.rest-source/2",
  "name": "store",
  "base_url": "https://api.example.com/v1",
  "streams": [
    {
      "name": "shops",
      "path": "/shops",
      "primary_key": ["id"],
      "write_disposition": "merge"
    },
    {
      "name": "orders",
      "path": "/shops/{shop_id}/orders",
      "parent_stream": {
        "stream": "shops",
        "parent_key": "id",
        "placeholder": "shop_id",
        "inject_field": "shop_id"
      },
      "primary_key": ["id"],
      "write_disposition": "merge",
      "column_map": {"customer.id": "customer_id"},
      "child_tables": [{
        "name": "order_line_items",
        "array_path": "data.items",
        "parent_fk_column": "order_id",
        "primary_key": ["order_id", "_archway_array_index"],
        "column_map": {"product.code": "sku"}
      }]
    }
  ]
}
```

`parent_stream.stream` must name an earlier stream. The executor visits each distinct `parent_key` emitted in this run once, in first-seen order. Use a dot path for nested keys. A key must be a nonempty string, number, or boolean. With no parents, the child sends no requests.

Use `{shop_id}` in a path, a query value, or a POST body string. Double braces also work. The executor encodes path segments and query values. A whole JSON placeholder retains the key's type. Optional `inject_field` adds the key to every returned record before cursor and key lookup. A conflicting value fails the stream.

Pagination starts over for each parent, and `max_pages` is enforced per parent inside that parent's pagination loop, so a child stream can read more than `max_pages` pages in total across its parents. The stream shares one incremental cursor and one `max_records` budget across all parents in the window. `max_parents` is optional. When unset, the child visits every parent. When set, it accepts 1 through 1,000,000. An incomplete parent list or an exceeded limit marks the child stream as truncated and preserves its cursor. A `merge` or `insert_only` child keeps a durable worklist of parents and commits every 250 completed parents, so an interrupted run resumes with the unfinished parents (see [resume a fan-out](connectors.md#resume-a-fan-out)). Use a full parent listing when you need to revisit every parent. Each earlier stream commits independently. Validation rejects a `replace` stream with any incremental ancestor. A partial listing would erase rows for unvisited parents. Use `merge` with stable child keys, or refresh every ancestor in full.

### Replace children by parent

`merge` keeps a child row even after the source removes it. Set `"replace_by_parent": true` on a v2 child stream to replace each refreshed parent's child rows in one commit. The stream needs `parent_stream` with `inject_field`, `write_disposition: "merge"`, and a scalar type for the injected column in `column_types`:

```json
{
  "name": "variants",
  "path": "/products/{product_id}/variants",
  "parent_stream": {"stream": "products", "parent_key": "id", "placeholder": "product_id", "inject_field": "product_id"},
  "primary_key": ["product_id", "id"],
  "write_disposition": "merge",
  "column_types": {"product_id": "bigint"},
  "replace_by_parent": true
}
```

The loader keeps each parent's child pages until that parent's fan-out finishes. It then deletes the existing rows of that parent and inserts its current children, in the same transaction that marks the parent done in the durable worklist. An interrupted run resumes with the parents that are not done. A refreshed parent with no children loses all its child rows. Parents missing from an incremental parent listing keep their rows. A failed request stops the run and keeps the parents that are not done. A truncated fan-out merges the fetched rows without deleting anything. Validation rejects this setting in v1, on a root stream, with another write disposition, with `incremental`, `async_job`, `child_tables`, or `max_records`, or without a typed parent key column. The `shopify` pack sets it on `product_variants`, `inventory_levels`, `order_line_items`, and `order_shipping_lines`.

### Normalization and replay

- `column_map` maps scalar source paths to SQL identifiers before promotion. A mapped field keeps its original name in `_archway_raw_json`. The map reserves space within the 512-column limit. Duplicate targets, injected column conflicts, and reserved targets fail validation. Conflicts with unmapped scalar fields in a response fail the transaction. In a v2 stream with `projection`, mapped targets ending in `_at` use UTC timestamps. Empty and whitespace-only strings load as SQL `NULL`. A malformed nonempty timestamp fails the stream. An incremental request cursor still requires a value in its configured format. V1 retains its scalar field values.
- Each `child_tables` entry names an array of objects at `array_path`. Missing or null arrays count as empty. Names must be unique across streams and child tables, ignoring ASCII case.
- The parent needs a primary key. The child receives that value in `parent_fk_column`. A composite parent key becomes a JSON array string matching the parent's `_archway_pk`. The child also stores `_archway_parent_pk` and the zero-based `_archway_array_index`. Prefer stable item IDs if the source can reorder arrays.
- Each child inherits the stream's write disposition. With `merge`, supply a nonempty `primary_key` on every table. Keys can refer to source paths or mapped names. The last parent row for each key supplies the full child arrays. Replaying a shorter array removes stale items. The last child row wins for each child key.
- Version 2 `insert_only` keeps the first occurrence of each primary key, including across pages and runs. Without a key it uses serialized record JSON, including field order. Use `append` to retain every occurrence. `replace` reloads all tables in the stream. Receipt row and byte counts and the stream state describe the parent table. Connector Studio also checks child counts and duplicate merge keys across replays.

### Asynchronous reports

Use `async_job` for a read-only export. The stream can omit `path`. Job endpoints replace ordinary page requests. A job cannot share a stream with `parent_stream`, a stream-level `body`, or pagination.

```json
{
  "schema": "archway.rest-source/2",
  "name": "reports",
  "base_url": "https://api.example.com/v1",
  "streams": [{
    "name": "sales",
    "primary_key": ["id"],
    "write_disposition": "merge",
    "async_job": {
      "submit_path": "/reports",
      "submit_method": "POST",
      "submit_body": {"report": "sales"},
      "job_id_path": "job.id",
      "poll_path": "/reports/{job_id}",
      "status_path": "job.status",
      "done_values": ["ready"],
      "failed_values": ["failed", "cancelled"],
      "download_url_path": "result.url",
      "format": "csv"
    }
  }]
}
```

Submission accepts GET or POST. Only POST accepts `submit_body`. Stream query parameters and incremental bindings apply to submission. The executor polls with GET immediately. A pending status starts a 500 ms wait that doubles up to 60 seconds. A failed status ends the stream. Status matches are case-sensitive.

| Setting | Default | Allowed range |
| --- | --- | --- |
| `poll_interval_ms` | 500 | 1 to 60,000 |
| `max_polls` | 60 | 1 to 600 |
| `timeout_seconds` | 300 | 1 to 3,600 |

The timeout covers submission, polling, retry waits, and download. Choose exactly one download location. `download_path` extends the base URL and accepts `{job_id}`. `download_url_path` selects a URL in the completed poll response. Relative URLs resolve against the poll URL. A download on the source's own scheme, host, and port is sent with the source's authentication. A download on another host is allowed only when that exact lowercase DNS hostname is listed in `allowed_download_hosts` (for pre-signed storage URLs); it is fetched anonymously, without the source's credentials or headers. Any other host is refused as `cross-origin job download`. Redirects are refused throughout. Submission and poll responses keep the 32 MiB response limit. A decompressed download (JSON, NDJSON, or CSV) may reach `ExecutionOptions::max_async_download_bytes`, 1 GiB by default. Set `ARCHWAY_REST_MAX_ASYNC_DOWNLOAD_BYTES` to a byte count from 1 MiB to 16 GiB to change it for CLI and daemon runs. An out-of-range value is refused.

| Format | Record selection |
| --- | --- |
| `json` | An array of objects, optionally selected by `records_path`. |
| `ndjson` | One object per nonblank line. Omit `records_path`. |
| `csv` | UTF-8 with a unique, nonempty header for each column. Fields stay strings. Quoted commas, line breaks, and doubled quotes are supported. Omit `records_path`. |

CSV decoding rejects rows with the wrong field count. Its 512 MiB expansion budget covers field buffers, repeated column names, each row's JSON object and hash index, and spare capacity while building the result. The download counts as one page. `connect --live-probe` refuses a source that has an async-job stream and no explicit `probe` with `async_job_probe_unsafe`, because probing would submit a real export. Supply a lightweight `probe` for the connection check. The probe's read-only status follows the job's `submit_method`, not the stream's own method.

## Built-in packs

The registry contains 21 packs. The five below use the v1 REST spec. The [ERD pack reference](fivetran-erd-packs.md) covers the other 16, including both Shopify packs.

Use `list_builtin_packs()`, `builtin_pack(name)`, or `builtin_pack_with_base_url(name, base_url)`. Update the returned spec or generated file before live use.

| Pack | Credential | Setup and coverage |
| --- | --- | --- |
| `hubspot` | `HUBSPOT_ACCESS_TOKEN` | Contacts, companies, deals, and line items. Keep each [CRM search](https://developers.hubspot.com/docs/api-reference/latest/crm/search-the-crm) within 10,000 results. |
| `github` | `GITHUB_TOKEN` | Replace `OWNER/REPO`. [Issues](https://docs.github.com/en/rest/issues/issues?apiVersion=2022-11-28) and [commits](https://docs.github.com/en/rest/commits/commits) use `since`. Repositories and pull requests use full merges. |
| `linear` | `LINEAR_API_KEY` | Issues, projects, teams, and cycles use [GraphQL pagination](https://linear.app/developers/pagination) and an update filter. |
| `tiktok_ads` | `TIKTOK_ADS_ACCESS_TOKEN` | Replace `ADVERTISER_ID` for campaigns, ad groups, ads, and the [campaign report](https://business-api.tiktok.com/portal/docs/basic-reports/v1.3). |
| `posthog` | `POSTHOG_API_KEY` | Replace `PROJECT_ID` and set the regional host for events, persons, and cohorts. The [events API](https://posthog.com/docs/api/events) is deprecated and defaults to the last 24 hours. |

## Connector Studio

- `scaffold_rest_source("my_store", None, dir, false)` creates a source, sample page, manifest snippet, and README. Pass `Some("linear")` to start with a pack.
- `test_rest_source_offline` reads a spec up to 256 KiB, routes API and OAuth requests to loopback, probes once, and replays twice into temporary DuckDB. Supply `<stream>_page1.json`, `<stream>_page2.json`, or shared `page1.json` and `page2.json`. For an explicit probe, provide `probe.json` to keep its response separate from the first stream. Use relative next URLs. Link headers come from the presence of another fixture. Missing requested pages fail the run.
- For v2, number fixtures in request order within each stream. Continue numbering across parents. A job uses one file for submission, one per poll, and one for the download. Use `.json` for raw CSV. For NDJSON jobs with `download_url_path`, set the URL in a completed poll fixture to `{{mock_download_url}}`. The local server accepts raw NDJSON in `.jsonl`, `.ndjson`, or `.json` files. It also converts a `.json` array to one object per line.
- `scaffold_destination_plugin("warehouse", dir, false)` creates a config, checklist, and manifest snippet.
- `init_project(dir, "shop-1", &["github", "linear"], false)` writes a project manifest, empty credential assignments, source files, and a README. The snippets target the `rest_source` manifest kind.
- Generators create private directories and write files atomically with mode `0600`. Set `force` to replace existing generated files. Symlinks are refused even with `force`.
