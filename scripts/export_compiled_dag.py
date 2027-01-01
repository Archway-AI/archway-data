#!/usr/bin/env python3
"""Export compiled dbt models for one raw DuckDB catalog to archway.compiled-dag/1."""

import argparse
import json
import os
from contextlib import suppress
from graphlib import TopologicalSorter
from hashlib import sha256
from pathlib import Path
from tempfile import NamedTemporaryFile


# Match dbt_package_sha256 in crates/archway-data-cli/src/transform.rs.
IGNORED_DIRS = {
    ".git", "target", "dbt_packages", "logs", "__pycache__", ".pytest_cache",
    ".ruff_cache", ".venv", "venv", "examples",
}
IGNORED_SUFFIXES = (".duckdb", ".duckdb.wal", ".pyc", ".pyo")


def package_files(directory):
    if directory.is_symlink():
        raise SystemExit(f"Refusing symlinked dbt directory: {directory}")
    for path in directory.iterdir():
        if path.is_dir():
            if path.name not in IGNORED_DIRS:
                yield from package_files(path)
        elif path.name != ".DS_Store" and not path.name.endswith(IGNORED_SUFFIXES):
            if path.is_symlink():
                raise SystemExit(f"Refusing symlinked dbt file: {path}")
            yield path


def package_hash(root):
    digest = sha256()
    for name in sorted(path.relative_to(root).as_posix() for path in package_files(root)):
        checksum = sha256((root / name).read_bytes()).hexdigest()
        digest.update(f"{name}:{checksum}\n".encode())
    return digest.hexdigest()


def compile_nodes(manifest, package, tag):
    models = {
        uid: node for uid, node in sorted(manifest["nodes"].items())
        if node["resource_type"] == "model" and node["package_name"] == package
        and (tag is None or tag in node["tags"])
    }
    if not models:
        raise SystemExit("No models matched the package and tag")

    sources = manifest["sources"]
    catalogs = set()
    graph = TopologicalSorter()
    for uid, model in models.items():
        deps = set(model["depends_on"]["nodes"])
        if missing := deps - sources.keys() - models.keys():
            raise SystemExit(f"{uid} needs unselected dependencies: {sorted(missing)}")
        catalogs.update(sources[key]["database"] for key in deps & sources.keys())
        graph.add(uid, *sorted(deps & models.keys()))
    if len(catalogs) != 1 or not all(catalogs):
        raise SystemExit("Select models reading exactly one attached source catalog")

    nodes = []
    for uid in graph.static_order():
        model = models[uid]
        materialized = model["config"]["materialized"]
        sql = model.get("compiled_code")
        if materialized not in ("view", "table") or not sql or not sql.strip():
            raise SystemExit(f"{uid} must be a compiled view or table")
        reads_raw = any(key in sources for key in model["depends_on"]["nodes"])
        nodes.append({
            "unique_id": uid, "name": model["name"], "alias": model["alias"],
            "schema": model["schema"], "materialized": materialized,
            "promote_to_table": materialized == "view" and reads_raw,
            "compiled_sql": sql, "sql_sha256": sha256(sql.encode()).hexdigest(),
        })
    return catalogs.pop(), nodes


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project-dir", type=Path, required=True)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--dbt-package", required=True)
    parser.add_argument("--output", type=Path, required=True, help="<cache-key>/compiled-dag.json")
    parser.add_argument("--select-tag")
    parser.add_argument("--duckdb-version", required=True)
    args = parser.parse_args()
    manifest = json.loads(args.manifest.read_bytes())
    alias, nodes = compile_nodes(manifest, args.dbt_package, args.select_tag)
    output = args.output.absolute()
    dag = {
        "schema": "archway.compiled-dag/1", "cache_key": output.parent.name,
        "dbt_package": args.dbt_package, "dbt_package_sha256": package_hash(args.project_dir),
        "duckdb_version": args.duckdb_version, "raw_attach_alias": alias,
        "standalone_analytics_db": True, "nodes": nodes,
    }
    output.parent.mkdir(parents=True, exist_ok=True)
    temp = NamedTemporaryFile("w", dir=output.parent, delete=False)
    try:
        with temp:
            json.dump(dag, temp, indent=2)
            temp.flush()
            os.fsync(temp.fileno())
        os.replace(temp.name, output)
    except BaseException:
        Path(temp.name).unlink(missing_ok=True)
        raise
    with suppress(OSError):  # Some platforms cannot open or fsync directories.
        directory_fd = os.open(output.parent, os.O_RDONLY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)


if __name__ == "__main__":
    main()
