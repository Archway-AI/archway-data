"""Compare every dbt Shopify model with the standalone Rust transform."""

import json
import os
import sys
from pathlib import Path

import duckdb

models = (
    "stg_shopify_orders", "stg_shopify_order_lines", "stg_shopify_refunds",
    "fct_shopify_financial_events", "mart_shopify_orders",
)
report = json.load(sys.stdin)["transform"]
assert report["status"] == "ok" and report["engine"] == "archway-data-native", report
assert report["models_executed"] == report["tables_created"] == len(models), report
assert set(report["model_names"]) == set(models), report

with duckdb.connect(os.environ["DBT_TARGET_DUCKDB"], read_only=True) as db:
    raw = Path(os.environ["DEMO_WORK_DIR"]) / "duckdb/shopify_raw.duckdb"
    db.execute("attach ? as raw_shopify (read_only)", [str(raw)])
    db.execute("attach ? as native (read_only)", [report["output_db"]])
    for model in models:
        expected = f"select * from main.{model}"
        actual = f"select * from native.main.{model}"
        expected_schema = [row[:2] for row in db.execute(f"describe {expected}").fetchall()]
        actual_schema = [row[:2] for row in db.execute(f"describe {actual}").fetchall()]
        assert expected_schema == actual_schema, (model, expected_schema, actual_schema)
        rows = db.execute(f"select count(*) from ({expected})").fetchone()[0]
        missing = db.execute(f"select count(*) from ({expected} EXCEPT ALL {actual})").fetchone()[0]
        extra = db.execute(f"select count(*) from ({actual} EXCEPT ALL {expected})").fetchone()[0]
        print(f"{model}: column names and types match, {rows} dbt rows, "
              f"EXCEPT ALL missing={missing} extra={extra}")
        assert rows > 0 and missing == extra == 0, model
