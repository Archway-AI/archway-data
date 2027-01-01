"""Query all demo compatibility views, including the two tax views on a taxed order."""

import os
import shutil
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb

raw = Path(os.environ["DEMO_WORK_DIR"]) / "duckdb"
tax_views = {"tax_line": "order_line_items", "order_shipping_tax_line": "order_shipping_lines"}
view_counts = {"shopify": 25, "meta_ads": 6, "google_ads": 9, "klaviyo": 7, "stripe": 15}
for provider, expected in view_counts.items():
    schema = provider + "_fivetran"
    with duckdb.connect(raw / f"{provider}_raw.duckdb", read_only=True) as db:
        views = db.execute(
            "select table_name from information_schema.tables "
            "where table_schema = ? and table_type = 'VIEW' order by table_name",
            [schema],
        ).fetchall()
        if provider == "klaviyo":
            # Wave 4A merges campaigns_email and campaigns_sms into campaigns for Klaviyo 2026-10-15.
            assert len(views) >= expected, (schema, len(views))
        else:
            assert len(views) == expected, (schema, len(views))
        empty = set()
        for (name,) in views:
            if not db.execute(f'select * from {schema}."{name}"').fetchall():
                empty.add(name)
        print(f"{schema}: {len(views)} views, empty={sorted(empty)}")
        assert empty <= (set(tax_views) | {"refund_shipping_line"} if provider == "shopify" else set()), schema

# The demo supplies empty tax arrays. Exercise both existing views on a private copy.
with TemporaryDirectory() as directory:
    copy = shutil.copyfile(raw / "shopify_raw.duckdb", Path(directory) / "shopify_raw.duckdb")
    with duckdb.connect(copy) as db:
        tax = '[{"title":"Tax","rate":0.05,"priceSet":{"shopMoney":{"amount":"1.25"}}}]'
        for view, table in tax_views.items():
            db.execute(
                f"update src_shopify.{table} set tax_lines = ? "
                f"where id = (select min(id) from src_shopify.{table})",
                [tax],
            )
            rows = db.execute(f"select * from shopify_fivetran.{view} where price = 1.25").fetchall()
            assert len(rows) == 1, view
            print(f"shopify_fivetran.{view}: 1 taxed row in copy")
