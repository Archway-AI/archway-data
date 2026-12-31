# Warehouse transports

Use the destination crate's existing transport injection points. Build the client from
the same trusted, scoped configuration passed to the destination. Both constructors
return the destination crate's closed `TransportError` type.

- Pass `Box::new(LivePostgresTransport::connect(dsn, PostgresLiveConfig::default())?)`
  to `PostgresDestination::from_spec`. The connection stays open for the full
  transaction. Discard a transport after connection loss or client timeout. Use the
  original publish ID to reconcile an uncertain commit on a fresh connection.
- Pass `Box::new(LiveBigQueryTransport::new(credentials)?)` to
  `BigQueryDestination::from_spec`. The input is the parsed credential JSON value.
  The caller is responsible for securely reading a credential file. No ambient
  credential discovery occurs.

The trait calls are synchronous. Inside Tokio, run long publishes on a blocking
worker to keep unrelated tasks moving. The adapters use a dedicated runtime and
do not require a caller runtime.

## Operational constraints

Postgres uses WebPKI roots and verifies both the chain and host for all secure
modes. Local plaintext requires explicit `sslmode=disable`. Use an IP literal for
IPv6 loopback. Source rows travel over COPY. The destination still constructs
bounded SQL batches for its existing receipt byte accounting.

Google credential documents control where credentials are sent. Treat them and
all endpoint overrides as trusted operator input. Redirects are disabled. External
accounts need an inline subject token or a file or HTTPS source in text or JSON
format. The client does not execute credential helpers. Impersonation requires
the IAM generateAccessToken endpoint and permission to use it.

BigQuery replay depends on retained job history. Restrict write access to staging
tables to the publisher. The transport checks creation time before loading,
after loading and before copying. Job submission and generation checks are separate
requests. A privileged concurrent writer could replace a stage during that interval.
Cleanup checks creation time and sends the current etag in If-Match. The offline
tests model conditional deletion and do not establish that a deployed endpoint
honors that header. Validate that behavior before allowing competing writers.
