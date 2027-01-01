"""Verify upstream dbt builds and Shopify reporting totals."""

import json
import os
import sys
from collections import Counter
from decimal import Decimal
from pathlib import Path

import duckdb

package, result_path = sys.argv[1:]
package_counts = {"shopify": (103, 104), "stripe": (63, 48), "klaviyo": (18, 20)}
if package not in package_counts:
    raise SystemExit(f"Unknown package {package!r}. Choose one of {', '.join(package_counts)}.")
model_count, test_count = package_counts[package]
results = json.loads(Path(result_path).read_text())["results"]
counts = Counter()
for result in results:
    kind, source_package, _ = result["unique_id"].split(".", 2)
    if kind in {"model", "test"}:
        counts[kind, source_package, result["status"]] += 1

expected = {
    ("model", package, "success"): model_count,
    ("test", package, "pass"): test_count,
}
if counts != expected:
    raise SystemExit(f"Expected {expected}, got {dict(counts)}")
print(f"{package}: {model_count}/{model_count} models built, {test_count}/{test_count} data tests passed")


def check_values(db, table, query, expected):
    result = db.execute(query)
    actual = dict(zip((col[0] for col in result.description), result.fetchone(), strict=True))
    if actual != expected:
        raise SystemExit(f"{table} expected {expected}, got {actual}")


if package == "shopify":
    # Each upstream model has its own grain. Joining them would repeat order amounts.
    with duckdb.connect(os.environ["SHOPIFY_DUCKDB"], read_only=True) as db:
        check_values(
            db,
            "shopify__orders",
            """
            select count(*) as row_count, count(distinct order_id) as orders,
                   count(distinct customer_id) as customers,
                   sum(gross_sales) as gross_sales, sum(discounts) as discounts,
                   sum(returns) as returns, sum(net_sales) as net_sales,
                   sum(total_tax) as taxes, sum(cast(shipping_cost as decimal(18,4))) as shipping
            from main_shopify.shopify__orders
            """,
            {
                "row_count": 24, "orders": 24, "customers": 12,
                "gross_sales": 1844, "discounts": 43, "returns": 162, "net_sales": 1639,
                "taxes": Decimal("1.20"), "shipping": 120,
            },
        )
        check_values(
            db,
            "shopify__refunds",
            """
            select count(*) as row_count, count(distinct refund_id) as refunds,
                   sum(total_refunded) as total_refunded, sum(quantity_restocked) as restocked,
                   count(*) filter (where has_restock) as refunds_with_restock
            from main_shopify.shopify__refunds
            """,
            {
                "row_count": 3, "refunds": 3, "total_refunded": 162,
                "restocked": 3, "refunds_with_restock": 3,
            },
        )
        check_values(
            db,
            "shopify__order_lines",
            """
            select sum(order_line_tax) as taxes, sum(refunded_subtotal) as refunded_subtotal
            from main_shopify.shopify__order_lines
            """,
            {"taxes": Decimal("1.20"), "refunded_subtotal": 162},
        )
    print("Shopify totals match for 24 orders, 12 customers, 3 refunds and 3 restocked units.")
