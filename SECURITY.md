# Security policy

## Supported versions

During the 0.1 preview, report issues against the current main branch. Once
0.1.0 ships, the latest patch in the 0.1 series receives security fixes.
Older patches, forks, and third-party connector packages have no backport
commitment.

## Report a vulnerability privately

Email [security@archwayai.com](mailto:security@archwayai.com) or use GitHub
Private Vulnerability Reporting under **Security → Report a vulnerability**
when available. Keep details out of public issues and pull requests until
maintainers coordinate disclosure with you.

Include the version or commit, operating system, affected command, expected
behavior, impact, and a minimal reproduction with synthetic inputs. Remove
credentials, request headers, private paths, database files, and customer
records. Ask for a secure transfer method if the reproduction needs sensitive
material.

Our response targets are acknowledgment within three business days, an
initial assessment within seven business days, and weekly updates while
remediation is active. We will coordinate a fix, advisory, disclosure date,
and optional credit with the reporter. Fix timing depends on severity and
the scope of affected deployments.

## Threat model and guarantees

Treat manifest bytes, compiled SQL, provider replies, and browser requests
as untrusted. Trust the operator, the OS account, its private directories,
the Python environment, connector code, and the compiler that produces the
DAG. Review scripts before enabling them. A worker can access files and the
network with its OS user's privileges.

- **Memory safety.** First-party Rust crates forbid unsafe code. Native
  dependencies such as SQLite and DuckDB have their own safety boundaries.
- **Files.** Manifest opens use `O_NOFOLLOW` to reject final-component
  symlinks. The loader caps input at 256 KiB and rejects duplicate keys,
  non-finite numbers, unknown fields, and disallowed provider URLs. Keep
  parent directories private. State files, lock sidecars, receipts, and
  compiled DAGs use owner-only permissions (`0600`).
- **Queries.** The engine checks compiled SQL hashes, validates read-only
  query syntax trees with `sqlparser`, and disables DuckDB external access
  during guarded execution. A hash checks consistency. It cannot authenticate
  a package if an attacker can replace both the SQL and its hash.
- **Local access.** UI and MCP HTTP default to loopback only. Host and
  Origin checks in loopback mode defend against DNS rebinding and cross-site
  requests. MCP defaults to stdio and requires explicit permission for
  scaffolding. Keep `--allow-non-loopback` off. Local users can reach
  loopback services, and header checks do not authenticate them.
- **Credentials.** Workers start with a cleared environment and receive
  allowlisted variables, excluding `DOPPLER_*` and interpreter overrides.
  Remote publication fails closed when required credentials or transports
  are unavailable. Use scoped credentials and separate OS accounts for
  mutually untrusted workloads.
- **Output.** Secret scrubbing protects receipts, health responses, alerts,
  and errors while preserving protocol fields and JSON framing. MCP stdio
  reserves stdout for JSON-RPC. Destination failures expose controlled
  diagnostics and must never relay raw driver text. Report any leakage
  privately. Third-party scripts must keep secrets out of their own logs.
