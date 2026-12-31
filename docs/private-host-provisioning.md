# Run Archway Data on a private Linux host

This example runs one `archway-data daemon` under systemd. It uses local
DuckDB storage, a SQLite ledger, and a private network for administration.
For multiple tenants, give each one a separate Unix account, service,
environment file, data directory, and loopback metrics port.

## Restrict network access

Start with a host that has a recovery console and no public inbound rules.
Allow outbound access to the sources, destinations, and update services
you use. Keep SSH, metrics, and any UI off the public internet.

For Tailscale SSH, restrict the network and SSH policies to approved
operators and a non-root account on the tagged host. Install Tailscale,
then enroll the host from the recovery console.

```sh
sudo tailscale up --ssh --advertise-tags=tag:server
tailscale status
```

Keep enrollment keys and login links out of cloud-init data and logs.
Confirm the tag in the admin console. Test a new SSH session over the
private network before disabling any existing access path. Keep the
recovery console open while you reconnect. Check listening sockets with
`sudo ss -lntup` and verify the firewall rules. Other private networks
can use the same service configuration below.

## Prepare the service account and storage

Install a verified release binary at `/usr/local/bin/archway-data`, owned
by root and executable by the service account. Create a non-login system
user and group named `archway-data`. On a new host, run the following
commands as root.

```sh
useradd --system --user-group --home-dir /var/lib/archway-data --no-create-home \
  --shell /usr/sbin/nologin archway-data
install -d -o root -g archway-data -m 0750 /etc/archway-data
install -d -o archway-data -g archway-data -m 0700 /var/lib/archway-data \
  /var/lib/archway-data/work /var/lib/archway-data/state /var/lib/archway-data/receipts
```

Save the [manifest](connectors.md) as `/etc/archway-data/store-manifest.json`.
Copy its source specs alongside it, preserving their relative paths.
Use root ownership, group `archway-data`, and mode `0640` for these files.
Set the three manifest paths to separate directories.

| Field | Path |
| --- | --- |
| `work_root` | `/var/lib/archway-data/work` |
| `state_root` | `/var/lib/archway-data/state` |
| `receipt_dir` | `/var/lib/archway-data/receipts` |

Reserve space for a second analytics database during staged rebuilds.
Native REST and SQL sources need no Python installation. For a custom
Python source, install its virtual environment outside home directories
and give the service account read and execute access.

## Supply credentials and install the unit

Keep only environment variable names in the manifest and specs. Use a
secret manager to write `/etc/archway-data/service.env` as root with
mode `0600`. Use one `NAME=value` assignment per line. Grant only the
access each connector needs. Keep values out of the unit, command line,
logs, and version control. Restart the service after rotating credentials.

Save the following unit as `/etc/systemd/system/archway-data.service`.
Adjust `TimeoutStopSec` to allow the longest in-flight tick to finish.
`KillMode=mixed` sends the initial termination signal to the daemon so
it can drain workers before systemd enforces the timeout.

```ini
[Unit]
Description=Archway Data scheduler
Wants=network-online.target
After=network-online.target

[Service]
Type=exec
User=archway-data
Group=archway-data
WorkingDirectory=/var/lib/archway-data
EnvironmentFile=/etc/archway-data/service.env
ExecStartPre=/usr/local/bin/archway-data validate --manifest /etc/archway-data/store-manifest.json
ExecStart=/usr/local/bin/archway-data daemon --manifest /etc/archway-data/store-manifest.json
Restart=on-failure
RestartSec=10s
KillMode=mixed
TimeoutStopSec=30min
UMask=0077
NoNewPrivileges=yes
PrivateTmp=yes
PrivateDevices=yes
ProtectHome=yes
ProtectSystem=strict
ReadWritePaths=/var/lib/archway-data
ProtectKernelTunables=yes
ProtectKernelModules=yes
ProtectControlGroups=yes
CapabilityBoundingSet=

[Install]
WantedBy=multi-user.target
```

## Start and monitor the daemon

Review the enabled connectors and schedules first. Starting the daemon
can immediately run due syncs and backfills. Run these commands as root.

```sh
systemd-analyze verify /etc/systemd/system/archway-data.service
systemctl daemon-reload
systemctl enable --now archway-data.service
systemctl status archway-data.service
curl -fsS --retry 5 --retry-connrefused http://127.0.0.1:9108/readyz
```

Readiness confirms startup. After the first due run, check the ledger,
connector freshness, and receipts. Run the following commands on the host.

```sh
manifest=/etc/archway-data/store-manifest.json
sudo -u archway-data /usr/local/bin/archway-data status --manifest "$manifest"
curl -fsS http://127.0.0.1:9108/healthz
```

Scrape `/metrics` on the same loopback address. The default health policy
flags three consecutive failures. Set `ARCHWAY_HEALTH_MAX_FAILURES` to
change that limit. Set `ARCHWAY_HEALTH_MAX_LAG_SECONDS` to enable a
freshness limit that fits your schedule.

If you disable the HTTP server with `--no-metrics`, run
`archway-data healthcheck --manifest "$manifest"` with the service
environment. For configured parity checks, run
`archway-data reconcile --manifest "$manifest"` in that environment.
A skipped check gives no evidence of parity.

## Back up and recover

Stop the service with `systemctl stop archway-data.service`. Confirm that
the daemon and workers have drained and no other writer is active. Take
an encrypted snapshot of the manifest, specs, compiled DAG, and all three
data directories. Include SQLite WAL sidecars, DuckDB files, connector
state, publish journals, and receipts. Test restoration in isolation.

Before restarting a restored service, verify ownership and permissions,
compare cursors and backfill counts with the last checkpoint, and check
for writes that reached the destination after the snapshot. Resolve any
uncertain writes before replaying a job. Keep the original writer stopped
during recovery.
