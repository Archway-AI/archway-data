"""Read Iceberg v2 tables published by the real `archway-data` binary with PyIceberg.

The reader is PyIceberg's `StaticTable.from_metadata` on the table directory. It follows
`metadata/version-hint.text` to `v<N>.metadata.json`, the Avro manifest list, the Avro
manifests and the Parquet data files. Nothing here parses Avro or reads an `archway.*`
property, `current.json` or an Archway receipt to decide what to read.

Scenarios:
  1. current snapshot: row count, column names, Iceberg and Arrow types, exact Decimal sum
  2. time travel: scan(snapshot_id=...) for generation 1 and generation 2
  3. schema evolution: generation 3 adds a nullable column; field ids are preserved
  4. interrupted publication: an uncommitted v<N>.metadata.json written by the publisher
     stopped before its commit point is ignored, and the next publish recovers

Usage:
  python verify_iceberg.py --archway-data target/debug/archway-data \
      --fixture target/debug/examples/iceberg_external_fixture [--work-dir DIR]

All rows are synthetic.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import stat
import subprocess
import sys
import tempfile
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
from pyiceberg.table import StaticTable
from pyiceberg.types import (
    BooleanType,
    DecimalType,
    IntegerType,
    LongType,
    StringType,
    TimestampType,
)

NAMESPACE = "shop"
TABLE = "orders"

GEN1_COLUMNS = ["order_id", "customer", "quantity", "total_price", "created_at", "is_test"]
GEN3_COLUMNS = GEN1_COLUMNS + ["channel_tag"]
ICEBERG_TYPES = {
    "order_id": (LongType(), True),
    "customer": (StringType(), False),
    "quantity": (IntegerType(), False),
    "total_price": (DecimalType(12, 2), False),
    "created_at": (TimestampType(), False),
    "is_test": (BooleanType(), False),
    "channel_tag": (StringType(), False),
}
ARROW_TYPES = {
    "order_id": pa.int64(),
    "customer": (pa.string(), pa.large_string()),
    "quantity": pa.int32(),
    "total_price": pa.decimal128(12, 2),
    "created_at": pa.timestamp("us"),
    "is_test": pa.bool_(),
    "channel_tag": (pa.string(), pa.large_string()),
}
EXPECTED = {
    1: {"rows": 3, "sum": Decimal("60.75"), "ids": [1001, 1002, 1003]},
    2: {"rows": 5, "sum": Decimal("155.00"), "ids": [1001, 1002, 1003, 1004, 1005]},
    3: {"rows": 5, "sum": Decimal("155.00"), "ids": [1001, 1002, 1003, 1004, 1005]},
    4: {"rows": 7, "sum": Decimal("999.99")},
}


class VerificationError(AssertionError):
    pass


def check(condition: bool, message: str) -> None:
    if not condition:
        raise VerificationError(message)


def run(cmd: list[str], *, expect_json: bool = True) -> dict | None:
    proc = subprocess.run(cmd, capture_output=True, text=True, env={"PATH": os.defpath})
    if proc.returncode != 0:
        raise VerificationError(
            f"{Path(cmd[0]).name} {cmd[1]} exited {proc.returncode}: {proc.stderr.strip()[:2000]}"
        )
    return json.loads(proc.stdout) if expect_json else None


def write_manifest(root: Path, warehouse: Path) -> Path:
    python = root / "stub-python"
    python.write_text("#!/bin/sh\nexit 9\n")
    python.chmod(0o755)
    (root / "sources").mkdir()
    script = root / "sources" / "source.py"
    script.write_text("raise SystemExit(9)\n")
    doc = {
        "schema": "archway.sync-manifest/2",
        "merchant_id": "iceberg-external-verify",
        "store_timezone": "UTC",
        "work_root": str(root / "work"),
        "state_root": str(root / "state"),
        "receipt_dir": str(root / "receipts"),
        "default_venv_python": str(python),
        "max_parallel_connectors": 1,
        "destination": {"kind": "duckdb", "raw_subdir": "duckdb", "analytics_subdir": "analytics"},
        "connectors": [
            {
                "name": NAMESPACE,
                "kind": "dlt_source",
                "provider": "dlt_source",
                "consumer_id": "iceberg-external-verify",
                "account_id": "synthetic-1",
                "pipeline_name": "p_shop",
                "dataset_name": "main",
                "database_filename": "shop.duckdb",
                "required_env": [],
                "schedule": {"interval_seconds": 900},
                "timeout_seconds": 60,
                "source": {
                    "entrypoint": {"mode": "script", "path": str(script)},
                    "args_template": ["--db", "{database_path}", "--result", "{result_path}"],
                    "probe_args": ["--probe"],
                    "readonly_asserted": True,
                },
                "destination": {
                    "kind": "iceberg",
                    "catalog_uri": f"file://{warehouse}",
                    "warehouse": str(warehouse),
                    "credential_env": "ICEBERG_EXTERNAL_VERIFY_UNUSED",
                },
            }
        ],
    }
    path = root / "manifest.json"
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, stat.S_IRUSR | stat.S_IWUSR)
    with os.fdopen(fd, "w") as handle:
        json.dump(doc, handle, indent=2)
    return path


def table_dir(warehouse: Path) -> Path:
    return warehouse / NAMESPACE / TABLE


def load(warehouse: Path) -> StaticTable:
    # A directory (not a *.metadata.json path) makes PyIceberg follow version-hint.text.
    return StaticTable.from_metadata(str(table_dir(warehouse)))


def summarize(arrow: pa.Table) -> dict:
    total = pc.sum(arrow.column("total_price")).as_py()
    ids = sorted(arrow.column("order_id").to_pylist())
    return {"rows": arrow.num_rows, "sum": total, "ids": ids, "columns": arrow.column_names}


def check_generation(label: str, arrow: pa.Table, generation: int) -> dict:
    got = summarize(arrow)
    want = EXPECTED[generation]
    check(got["rows"] == want["rows"], f"{label}: {got['rows']} rows, expected {want['rows']}")
    check(isinstance(got["sum"], Decimal), f"{label}: total_price sum is {type(got['sum'])}, not Decimal")
    check(got["sum"] == want["sum"], f"{label}: sum(total_price) = {got['sum']}, expected {want['sum']}")
    if "ids" in want:
        check(got["ids"] == want["ids"], f"{label}: order ids {got['ids']}, expected {want['ids']}")
    return got


def check_types(label: str, table: StaticTable, arrow: pa.Table, schema, columns: list[str]) -> None:
    check(arrow.column_names == columns, f"{label}: columns {arrow.column_names}, expected {columns}")
    check([f.name for f in schema.fields] == columns, f"{label}: Iceberg schema fields differ")
    for field in schema.fields:
        want_type, want_required = ICEBERG_TYPES[field.name]
        check(field.field_type == want_type, f"{label}: {field.name} is {field.field_type}, expected {want_type}")
        check(field.required == want_required, f"{label}: {field.name} required={field.required}")
        arrow_type = arrow.schema.field(field.name).type
        allowed = ARROW_TYPES[field.name]
        allowed = allowed if isinstance(allowed, tuple) else (allowed,)
        check(arrow_type in allowed, f"{label}: Arrow {field.name} is {arrow_type}, expected {allowed}")


def publish(binary: str, manifest: Path, source: Path, publish_id: str) -> dict:
    receipt = run(
        [binary, "publish", "--manifest", str(manifest), "--connector", NAMESPACE,
         "--source-db", str(source), "--publish-id", publish_id, "--live"]
    )
    check(receipt.get("destination_kind") == "iceberg", f"publish {publish_id}: not an iceberg receipt")
    check(receipt.get("tables_published") == [TABLE], f"publish {publish_id}: tables {receipt.get('tables_published')}")
    return receipt


def verify(binary: str, fixture: str, root: Path) -> dict:
    warehouse = root / "warehouse"
    warehouse.mkdir(mode=0o700)
    manifest = write_manifest(root, warehouse)
    sources = root / "source-dbs"
    sources.mkdir(mode=0o700)

    receipts = {}
    for generation in (1, 2, 3):
        source = sources / f"gen{generation}.duckdb"
        run([fixture, "source", str(source), str(generation)], expect_json=False)
        receipts[generation] = publish(binary, manifest, source, f"ext-verify-gen{generation}")

    # Scenario 1: the current snapshot.
    table = load(warehouse)
    check(table.metadata.format_version == 2, f"format-version {table.metadata.format_version}, expected 2")
    snapshots = table.snapshots()
    check(len(snapshots) == 3, f"{len(snapshots)} snapshots, expected 3")
    ids = [s.snapshot_id for s in snapshots]
    check(
        [str(i) for i in ids] == [receipts[g]["snapshot_id"] for g in (1, 2, 3)],
        "snapshot history does not match the three publishes",
    )
    check(snapshots[1].parent_snapshot_id == ids[0] and snapshots[2].parent_snapshot_id == ids[1],
          "snapshot parent chain is broken")
    check(table.metadata.current_snapshot_id == ids[2], "current snapshot is not generation 3")
    current = table.scan().to_arrow()
    check_types("current", table, current, table.schema(), GEN3_COLUMNS)
    results = {"current": check_generation("current", current, 3)}

    # Scenario 2: time travel to generations 1 and 2.
    gen1 = table.scan(snapshot_id=ids[0]).to_arrow()
    gen1_schema = table.schemas()[snapshots[0].schema_id]
    check_types("gen1", table, gen1, gen1_schema, GEN1_COLUMNS)
    results["gen1"] = check_generation("gen1", gen1, 1)
    gen2 = table.scan(snapshot_id=ids[1]).to_arrow()
    results["gen2"] = check_generation("gen2", gen2, 2)
    updated = gen2.filter(pc.equal(gen2.column("order_id"), 1002)).column("total_price").to_pylist()
    check(updated == [Decimal("40.50")], f"gen2: order 1002 total {updated}, expected 40.50")
    original = gen1.filter(pc.equal(gen1.column("order_id"), 1002)).column("total_price").to_pylist()
    check(original == [Decimal("20.25")], f"gen1: order 1002 total {original}, expected 20.25")

    # Scenario 3: schema evolution keeps field ids and adds an optional column.
    current_schema = table.schema()
    check(current_schema.schema_id != gen1_schema.schema_id, "generation 3 did not add a schema")
    for field in gen1_schema.fields:
        check(current_schema.find_field(field.name).field_id == field.field_id,
              f"field id of {field.name} changed across schemas")
    tag = current_schema.find_field("channel_tag")
    check(not tag.required, "channel_tag must be optional")
    check(tag.field_id > max(f.field_id for f in gen1_schema.fields), "channel_tag reused a field id")
    tags = dict(zip(current.column("order_id").to_pylist(), current.column("channel_tag").to_pylist()))
    check(tags == {1001: "web", 1002: "pos", 1003: None, 1004: "web", 1005: None},
          f"channel_tag values {tags}")
    check(current.select(GEN1_COLUMNS).sort_by("order_id").equals(gen2.select(GEN1_COLUMNS).sort_by("order_id")),
          "generation 3 did not preserve the generation 2 rows")

    # Scenario 4: a publish stopped before its commit point leaves an orphan metadata file.
    metadata_dir = table_dir(warehouse) / "metadata"
    hint_before = (metadata_dir / "version-hint.text").read_text().strip()
    interrupted_source = sources / "gen4.duckdb"
    run([fixture, "source", str(interrupted_source), "4"], expect_json=False)
    interrupted = run([fixture, "interrupt", str(warehouse), NAMESPACE, str(interrupted_source)])
    check(interrupted.get("verification_mode") == "no_visible_change",
          f"interrupted publish verification {interrupted}")
    hint_after = (metadata_dir / "version-hint.text").read_text().strip()
    check(hint_after == hint_before, "the interrupted publish moved version-hint.text")
    orphan = metadata_dir / f"v{int(hint_before) + 1}.metadata.json"
    check(orphan.is_file(), f"expected the uncommitted {orphan.name}")
    highest = max(int(p.name[1:].split(".")[0]) for p in metadata_dir.glob("v*.metadata.json"))
    check(highest > int(hint_before), "the orphan is not the highest metadata version")

    after = load(warehouse)
    check(after.metadata.current_snapshot_id == ids[2], "the hint no longer resolves generation 3")
    check(len(after.snapshots()) == 3, "the orphan snapshot leaked into the committed history")
    results["after_interrupt"] = check_generation("after interrupt", after.scan().to_arrow(), 3)
    committed_files = {task.file.file_path for task in after.scan().plan_files()}
    # A reader that picks the highest metadata file instead of the hint reads the orphan.
    naive = StaticTable.from_metadata(str(orphan))
    naive_files = {task.file.file_path for task in naive.scan().plan_files()}
    check(naive_files.isdisjoint(committed_files), "the orphan snapshot references committed files")
    results["orphan_if_misread"] = check_generation("orphan", naive.scan().to_arrow(), 4)

    # Recovery: the next real publish commits past the orphan.
    recovered = publish(binary, manifest, sources / "gen3.duckdb", "ext-verify-recovery")
    table = load(warehouse)
    check(len(table.snapshots()) == 4, "recovery publish did not add exactly one snapshot")
    check(str(table.metadata.current_snapshot_id) == recovered["snapshot_id"], "recovery snapshot is not current")
    check(naive.metadata.current_snapshot_id not in {s.snapshot_id for s in table.snapshots()},
          "the orphan snapshot entered the history")
    results["recovered"] = check_generation("recovered", table.scan().to_arrow(), 3)
    check((metadata_dir / "version-hint.text").read_text().strip() == str(int(hint_before) + 2),
          "recovery publish did not skip the orphan metadata version")

    for label, summary in results.items():
        summary["sum"] = str(summary["sum"])
    return {
        "schema": "archway.iceberg-external-verify/1",
        "reader": "pyiceberg.table.StaticTable",
        "snapshots": [str(s.snapshot_id) for s in table.snapshots()],
        "scenarios": ["current_snapshot", "time_travel", "schema_evolution", "interrupted_publication"],
        "results": results,
        "status": "ok",
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--archway-data", required=True, help="path to the archway-data binary")
    parser.add_argument("--fixture", required=True, help="path to the iceberg_external_fixture example binary")
    parser.add_argument("--work-dir", help="keep artifacts in this new directory")
    args = parser.parse_args()
    binary = str(Path(args.archway_data).resolve())
    fixture = str(Path(args.fixture).resolve())
    import pyiceberg

    if args.work_dir:
        root = Path(args.work_dir).resolve()
        root.mkdir(mode=0o700)
        cleanup = False
    else:
        root = Path(tempfile.mkdtemp(prefix="iceberg-external-verify-")).resolve()
        cleanup = True
    try:
        report = verify(binary, fixture, root)
        report["pyiceberg"] = pyiceberg.__version__
        report["pyarrow"] = pa.__version__
        print(json.dumps(report, indent=2, sort_keys=True))
        return 0
    except VerificationError as error:
        print(f"iceberg external verification FAILED: {error}", file=sys.stderr)
        return 1
    finally:
        if cleanup:
            shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
