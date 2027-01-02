## Why

Explain the problem this change solves or link the related issue (for example, `Closes #123`).

## What changed

- Summarize the code, manifest/protocol schema, connector, or documentation changes.
- Note any breaking changes, migrations, or compatibility impacts.

## Verification

List the commands you ran and their results (for example, `cargo test --locked --workspace`, `cargo clippy --locked --workspace --all-targets -- -D warnings`, or `cargo deny check`).

## Checklist

- [ ] Commits are signed off with the Developer Certificate of Origin (`git commit -s`) under Apache-2.0 Section 5.
- [ ] Local checks pass (`cargo test --locked --workspace` and `cargo clippy --locked --workspace --all-targets -- -D warnings`).
- [ ] Clean-room check: no secrets, personal paths, private registry URLs, internal hostnames, or proprietary third-party fixtures.
- [ ] `#![forbid(unsafe_code)]` and public wire/file format invariants in `AGENTS.md` are preserved.
- [ ] Added or updated GitHub Actions use full 40-character commit SHAs and `persist-credentials: false`.
