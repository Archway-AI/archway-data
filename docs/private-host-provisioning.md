# Provision a private DigitalOcean host for Archway Data

Get approval for the cost and production change. Use Bash with `doctl` authenticated to the intended account. Stop on any error, unexpected account, existing host or conflicting firewall. If creation times out, check inventory before retrying.

## Check the target and cost

Export `DO_VPC_UUID` and a unique `DO_NODE` name such as `data-host-01`. The example uses `DO_REGION=nyc2`. Override it to match the VPC. Run the provisioning blocks in the same shell.

```bash
set -euo pipefail
: "${DO_VPC_UUID:?set the target VPC UUID}"
: "${DO_NODE:?set a unique host name}"
DO_REGION=${DO_REGION:-nyc2}
DO_SIZE=${DO_SIZE:-s-2vcpu-4gb-amd}
doctl account get
doctl vpcs get "$DO_VPC_UUID" --format Name,Region,ID
doctl compute size list --format Slug,PriceMonthly | grep -E '^s-(2vcpu-4gb|4vcpu-8gb)-amd[[:space:]]'
doctl compute droplet list --format Name,ID,Region,VPCUUID
doctl compute firewall list
```

Confirm the [VPC](https://docs.digitalocean.com/reference/doctl/reference/vpcs/get/) is in `$DO_REGION` and the chosen size is available there. Check the [account price](https://docs.digitalocean.com/reference/doctl/reference/compute/size/list/) against the budget estimate. Get fresh approval if the price differs.

| Size | Monthly budget | Use |
| --- | ---: | --- |
| `s-2vcpu-4gb-amd` | $24/mo | Start here for serial syncs and small transforms |
| `s-4vcpu-8gb-amd` | $48/mo | Choose for concurrent backfills or memory pressure during DuckDB transforms |

## Create with no inbound rules

First configure the tailnet to allow only approved operators to reach `tag:server` on TCP 22 and to use [Tailscale SSH](https://tailscale.com/kb/1193/tailscale-ssh). Set `BOOTSTRAP` to a reviewed, secret-free cloud-init file that installs Tailscale and provides private console access. Set `SSH_KEY_ID` to the approved DO public key ID to prevent password email. Never put enrollment keys, tokens or login URLs in user data or logs.

```bash
test -r "${BOOTSTRAP:?set the bootstrap path}"
: "${SSH_KEY_ID:?set the registered key ID}"
doctl compute tag create "$DO_NODE"
doctl compute firewall create --name "$DO_NODE-egress" --tag-names "$DO_NODE" \
  --outbound-rules 'protocol:tcp,ports:1-65535,address:0.0.0.0/0 protocol:udp,ports:1-65535,address:0.0.0.0/0 protocol:icmp,address:0.0.0.0/0'
```

Verify the [firewall](https://docs.digitalocean.com/reference/doctl/reference/compute/firewall/create/) has the dedicated tag, no inbound rules and no pending changes. Confirm no other policy grants inbound access. Keep outbound connectivity for enrollment, package updates and syncs.

```bash
doctl compute droplet create "$DO_NODE" --region "$DO_REGION" --vpc-uuid "$DO_VPC_UUID" \
  --image ubuntu-24-04-x64 --size "$DO_SIZE" --tag-name "$DO_NODE" \
  --ssh-keys "$SSH_KEY_ID" --user-data-file "$BOOTSTRAP" --wait \
  --format ID,Name,Region,VPCUUID,Tags,Status
```

Check the [Droplet](https://docs.digitalocean.com/reference/doctl/reference/compute/droplet/create/) is attached to the firewall. From the private recovery console, enroll the host interactively. Follow the login link in a trusted browser. Never open public SSH.

```bash
set -euo pipefail
sudo cloud-init status --wait
sudo tailscale up --ssh --advertise-tags=tag:server
tailscale status
```

Verify the host name and tag in the Tailscale admin console. From your workstation, set `OPERATOR` to the approved non-root account. Test `tailscale ssh "$OPERATOR@$DO_NODE"` using the registered host name. Keep the recovery console open. Disable ordinary SSH with `sudo systemctl disable --now ssh.socket ssh.service`. Reconnect over Tailscale and inspect `sudo ss -lntup`. Keep metrics and any UI on loopback. Confirm zero public inbound rules.

## Switch one tenant from `archway-sync` v2 to `archway-data` without migration

1. Stage the verified Linux x64 binary, worker and matching Python connector virtual environment. Give each tenant a separate Unix account, service, private directories (0700) and Doppler service token scoped read-only to that tenant's config. Use a protected credential store to supply the token to the tenant's `doppler run --` launcher. Never share an environment between tenants.
2. Pause the Python v2 scheduler and drain all workers. Take a verified, encrypted, consistent backup of the complete stopped state including SQLite WAL sidecars, DuckDB, dlt state, receipts, manifest and compiled DAG. For a host move, restore that snapshot privately at the same paths and preserve ownership and 0600 file modes. Keep the original writer stopped.
3. Inside the tenant launcher, set `ARCHWAY_SYNC_MANIFEST` to the existing v2 manifest path. Compare status, cursors and backfill counts with the last Python checkpoint. Do not initialize a new ledger, migrate schemas or reset cursors.

```bash
set -euo pipefail
manifest=${ARCHWAY_SYNC_MANIFEST:?existing v2 manifest required}
archway-data validate --manifest "$manifest"
archway-data status --manifest "$manifest"
archway-data healthcheck --manifest "$manifest"
archway-data reconcile --manifest "$manifest"
```

4. Require healthy output and passing configured parity checks. A skipped check provides no parity evidence. Start only the Rust service with `archway-data daemon --manifest "$ARCHWAY_SYNC_MANIFEST" --no-metrics` under the same launcher. After the first due run, repeat the checks and confirm freshness, receipt status and checkpoint continuity before switching another tenant.
5. On mismatch or regression, stop Rust with SIGTERM and wait for drain. Check for completed writes before restarting Python against the latest consistent v2 state. If the host changed, transfer the stopped state back first. If writes are ambiguous or you need to restore a backup, consult the incident lead before restarting to avoid replay. Record the host ID, approved cost, release revision, check outcomes and rollback decision without tenant data.
