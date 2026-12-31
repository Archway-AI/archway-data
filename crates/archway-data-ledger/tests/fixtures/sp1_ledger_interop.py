"""Cross-engine interop harness: Python stdlib sqlite3 side of the ledger parity test.

`_SCHEMA_SQL`, `_V2_COLUMNS` and the init sequence are verbatim from Python SP1
`archway_sync.ledger` (sp1-merged-main). Run with `python3 -I -B`.
"""
import json
import os
import sqlite3
import sys

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS backfill_chunks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    connector_name TEXT NOT NULL,
    phase TEXT NOT NULL,
    chunk_start TEXT NOT NULL,
    chunk_end TEXT NOT NULL,
    order_index INTEGER NOT NULL,
    status TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error_code TEXT,
    last_load_ids_json TEXT,
    updated_at_utc TEXT NOT NULL,
    UNIQUE(connector_name, phase, chunk_start, chunk_end)
);

CREATE TABLE IF NOT EXISTS connector_state (
    connector_name TEXT PRIMARY KEY,
    last_sync_started_utc TEXT,
    last_sync_completed_utc TEXT,
    last_sync_status TEXT,
    consecutive_failures INTEGER NOT NULL DEFAULT 0,
    next_due_utc TEXT,
    last_reference_sync_utc TEXT,
    last_history_cursor_date TEXT,
    last_transform_completed_utc TEXT,
    last_transform_ms INTEGER,
    last_manifest_cache_key TEXT,
    last_receipt_sha256 TEXT,
    backfill_anchor_end_date TEXT,
    initialized INTEGER NOT NULL DEFAULT 0,
    updated_at_utc TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS sync_runs (
    run_id TEXT PRIMARY KEY,
    mode TEXT NOT NULL,
    started_at_utc TEXT NOT NULL,
    finished_at_utc TEXT NOT NULL,
    connectors_ok INTEGER NOT NULL,
    connectors_failed INTEGER NOT NULL,
    total_wall_seconds REAL NOT NULL,
    receipt_path TEXT
);
"""

_V2_COLUMNS = {
    "connector_state": {
        "backfill_anchor_end_date": "TEXT",
        "initialized": "INTEGER NOT NULL DEFAULT 0",
        "connector_kind": "TEXT NOT NULL DEFAULT 'archway_package'",
        "destination_kind": "TEXT NOT NULL DEFAULT 'duckdb'",
        "last_worker_wall_ms": "INTEGER",
        "last_rows_loaded": "INTEGER",
        "last_parity_status": "TEXT",
        "last_parity_checked_utc": "TEXT",
        "last_sync_ok_utc": "TEXT",
    },
    "sync_runs": {"schema_version": "INTEGER NOT NULL DEFAULT 2"},
}


def init(state_root):
    os.makedirs(state_root, exist_ok=True)
    db = os.path.join(state_root, "archway-sync-ledger.sqlite3")
    fd = os.open(db, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    os.fchmod(fd, 0o600)
    os.close(fd)
    con = sqlite3.connect(db, timeout=30.0, isolation_level=None)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA synchronous=FULL")
    con.execute("PRAGMA busy_timeout=30000")
    con.executescript("BEGIN IMMEDIATE;\n" + _SCHEMA_SQL)
    for table, additions in _V2_COLUMNS.items():
        columns = {row[1] for row in con.execute(f"PRAGMA table_info({table})")}
        for column, definition in additions.items():
            if column not in columns:
                con.execute(f"ALTER TABLE {table} ADD COLUMN {column} {definition}")
    if con.execute("PRAGMA user_version").fetchone()[0] < 2:
        con.execute("PRAGMA user_version = 2")
    con.execute("COMMIT")
    return con


def seed(state_root):
    con = init(state_root)
    con.execute("BEGIN IMMEDIATE")
    con.execute(
        "INSERT INTO connector_state (connector_name, last_sync_started_utc, last_sync_completed_utc, "
        "last_sync_status, consecutive_failures, next_due_utc, initialized, last_sync_ok_utc, updated_at_utc) "
        "VALUES ('py_conn', '2026-01-01T00:00:00+00:00', '2026-01-01T00:05:00.123456+00:00', 'ok', 0, "
        "'2026-01-01T01:00:00+00:00', 1, '2026-01-01T00:05:00.123456+00:00', '2026-01-01T00:05:00+00:00')"
    )
    con.execute(
        "INSERT INTO backfill_chunks (connector_name, phase, chunk_start, chunk_end, order_index, status, "
        "attempts, updated_at_utc) VALUES ('py_conn', 'primary', '2025-01-01', '2025-01-10', 0, 'pending', 0, "
        "'2026-01-01T00:00:00+00:00')"
    )
    con.execute(
        "INSERT INTO sync_runs (run_id, mode, started_at_utc, finished_at_utc, connectors_ok, connectors_failed, "
        "total_wall_seconds, receipt_path) VALUES ('py-run', 'tick', '2025-12-31T23:00:00+00:00', "
        "'2025-12-31T23:01:00+00:00', 1, 0, 60.0, NULL)"
    )
    con.execute("COMMIT")
    con.close()


def dump(db):
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    con.row_factory = sqlite3.Row
    out = {
        "master": [list(r) for r in con.execute("SELECT type, name, tbl_name, sql FROM sqlite_master ORDER BY name")],
        "user_version": con.execute("PRAGMA user_version").fetchone()[0],
        "journal_mode": con.execute("PRAGMA journal_mode").fetchone()[0],
        "states": [dict(r) for r in con.execute("SELECT * FROM connector_state ORDER BY connector_name")],
        "chunks": [dict(r) for r in con.execute("SELECT * FROM backfill_chunks ORDER BY id")],
        "runs": [dict(r) for r in con.execute("SELECT * FROM sync_runs ORDER BY run_id")],
        "expected_load_ids_json": json.dumps(["load-a", "load-\u00e9"]),
    }
    con.close()
    print(json.dumps(out, sort_keys=True))


if __name__ == "__main__":
    cmd, arg = sys.argv[1], sys.argv[2]
    if cmd == "seed":
        seed(arg)
    elif cmd == "dump":
        dump(arg)
    else:
        raise SystemExit(f"unknown command {cmd!r}")
