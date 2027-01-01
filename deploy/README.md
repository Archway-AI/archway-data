# Deploy the Shopify webhook receiver

Run the receiver with
`archway-data webhook-serve --manifest /var/lib/archway-data/shop/store-manifest.json`.
`--manifest` is required to serve; `archway-data webhook-serve --help` lists the
other options. Build from the repository root with the supplied Dockerfile.

## Prepare one receiver per shop

1. Run one replica. Give each shop its own Shopify app secret and disk.
   The persistent deployments initialize the project once with
   `archway-data init --dir /var/lib/archway-data/shop --pack shopify`.
   They reuse its manifest on later starts.
2. Mount a persistent local volume at `/var/lib/archway-data` before startup.
   Start with 10 GB. Allow space for the raw database, checkpoints, delivery
   history, and peak traffic during a stalled merge. Monitor free space and inodes.
   Make the mount writable by the image user `65532:65532`. Keep the project
   and its `state` directory at `0700` and data files at `0600`. See
   [Volume ownership](#volume-ownership) for each platform.
3. Set `SHOPIFY_WEBHOOK_SECRET` in the platform's secret manager to the
   [Shopify app client secret](https://shopify.dev/docs/apps/build/webhooks/verify-deliveries).
   Keep it out of Git, image layers, command arguments, and logs. Restart the
   receiver after rotation. The receiver drops trailing `\r` and `\n` from the
   value and refuses to start when nothing else remains.

## Choose a platform

| Platform | Setup |
| --- | --- |
| [Fly.io](https://docs.fly.io/reference/configuration) | Choose a unique app name and region in [fly.toml](fly.toml). Create the app and an `archway_data` volume in that region. Prepare ownership for UID 65532. Run `fly deploy . --config deploy/fly.toml --ha=false`. |
| [Render](https://render.com/docs/blueprint-spec) | Create a Blueprint from [deploy/render.yaml](render.yaml). Enter the secret when prompted. The service uses a paid plan with a persistent disk. |
| [Railway](https://docs.railway.com/config-as-code) | Railway has retired TOML configuration. Copy the settings from [railway.toml](railway.toml) to the dashboard. Set `PORT=4122`, attach a [volume](https://docs.railway.com/volumes), and check write access as UID 65532. |
| [Coolify](https://coolify.io/docs/applications/builds/docker-compose) | Set the base directory to `/deploy` and Compose location to `/coolify-compose.yml`. Set `ARCHWAY_DATA_DIR` to an existing, persistent host directory owned by `65532:65532`. Route the domain to `webhooks` on port 4122. |
| DigitalOcean | Use [digitalocean-app.yaml](digitalocean-app.yaml) with synthetic data only. [App Platform loses local files on replacement](https://docs.digitalocean.com/products/app-platform/details/limits/). For durable delivery, use [Compose](coolify-compose.yml) on a Droplet with a persistent disk. |

For standalone Compose, set both environment variables and run
`docker compose -f deploy/coolify-compose.yml up -d`. Attach the TLS proxy
to the same Docker network.

### Volume ownership

Run each command once, after the volume is attached and before the first
delivery. The image runs as `65532:65532` and cannot change ownership itself.

- Fly.io: `fly ssh console` needs a running Machine, and on a brand-new
  root-owned volume the non-root receiver cannot start cleanly. Set ownership
  first from a one-shot root Machine that mounts the volume, for example
  `fly machine run busybox --app <app-name> --rm --volume archway_data:/var/lib/archway-data --region <region> -- chown -R 65532:65532 /var/lib/archway-data`,
  then run `fly deploy`. On a volume the receiver already uses, run
  `fly ssh console --app <app-name> -u root -C "chown -R 65532:65532 /var/lib/archway-data"`.
- Render: from a root shell on the service, run
  `chown -R 65532:65532 /var/lib/archway-data`. The Render Shell runs as the
  image user. If it cannot `chown`, deploy once from an image without the
  `USER` line, run the command in the Shell, then redeploy this image.
- Railway: set `RAILWAY_RUN_UID=0` for one deploy, run
  `railway ssh -- chown -R 65532:65532 /var/lib/archway-data`, then delete the
  variable and redeploy.
- Compose or Coolify: `sudo chown -R 65532:65532 "$ARCHWAY_DATA_DIR"` on the host.

Check with `ls -ldn /var/lib/archway-data`; it must show `65532 65532`.

## Route and verify deliveries

Terminate TLS at the proxy. Keep port 4122 private. The templates use
`--allow-non-loopback` so the proxy can reach the container. Forward
`POST /webhooks/shopify` without rewriting the body or the `X-Shopify-*`
headers. Allow bodies up to 1 MiB. Disable request body and header logging.
Subscribe to `orders/updated`, `orders/cancelled`, `refunds/create`, and
`customers/redact` at the HTTPS endpoint.

The receiver returns `400` for every other topic, including the
`customers/data_request` and `shop/redact` compliance topics. Shopify accepts
a separate subscription URI for each compliance topic. Route
`customers/redact` to this endpoint and route `customers/data_request` and
`shop/redact` to their own handlers. A `customers/redact` body must contain an
`orders_to_redact` array, even when empty. A signed `customers/data_request`
body replayed with a `customers/redact` topic header is rejected.

Check `GET /healthz` for HTTP 200. After a signed test delivery, confirm
`events_processed` increases and `spool_pending` drains. `status` becomes
`degraded` after a failed flush and returns to `ok` after the next
successful one. While degraded, `consecutive_flush_failures` counts the
failures, `last_flush_error` holds a fixed code (`connector_lock_unavailable`,
`raw_database_unavailable`, `schema_incompatible`, `merge_failed`, or
`queue_unavailable`), and `oldest_pending_age_seconds` shows how long the
oldest delivery has waited. Alert on `degraded` and on a growing age. A 200 on delivery
acknowledges the queue write. Alert on a growing backlog. The receiver
flushes every two seconds and drains the queue on SIGTERM. To drain it
offline, stop the receiver, keep the secret available, and run
`archway-data webhook-serve --once --manifest /var/lib/archway-data/shop/store-manifest.json`.

Keep `state/webhooks` with the raw database when moving the project. It
contains pending deliveries and one empty file per processed delivery,
named by the SHA-256 digest of its ID. The health counters reset on restart.
The pending count comes from the recovered queue.

## Customer redaction

One DuckDB transaction handles each `customers/redact` delivery. It deletes the
customer row. It clears email, phone, names, `note`, and `_archway_raw_json`
on the customer's orders and on every order in `orders_to_redact`. It also
clears `note` and `_archway_raw_json` on their `refunds`. When a `fulfillments`
table exists, it clears `tracking_number`, `tracking_url`, `tracking_numbers`,
`tracking_urls`, and `_archway_raw_json` on their fulfillments. The redacted
order IDs go in `_archway_redacted_orders`. Later order and refund deliveries
for those orders, or for an erased customer, are cleared the same way.

`_archway_erasure_log` stores an HMAC-SHA256 of the customer ID, keyed with
`SHOPIFY_WEBHOOK_SECRET`. Without the secret, the log cannot be matched back to
a customer ID by hashing candidate IDs. After a secret rotation, new
deliveries for customers erased earlier no longer match their receipts.
Orders already recorded in `_archway_redacted_orders` stay protected.

DuckDB `DELETE`, `UPDATE`, and `CHECKPOINT` mark old pages free inside the
database file. They do not overwrite those pages, and the old bytes can remain
in the file until DuckDB reuses them. Two different steps address this:

- Database-file compaction: export the data to a fresh DuckDB file and replace
  the old one. The new file holds no dead pages. It does not erase the blocks
  the old file used on disk, and file systems, SSD wear levelling, and volume
  snapshots can keep copies.
- Physical storage sanitization: if your policy requires verified removal from
  the medium, use storage-layer sanitization such as NIST SP 800-88 methods,
  for example by destroying the key of an encrypted volume. This receiver
  cannot perform or verify it.

Redaction applies only to this raw database. Handle backups, published
copies, snapshots, and later connector imports separately.
