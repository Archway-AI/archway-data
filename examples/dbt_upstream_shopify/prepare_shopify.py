"""Add a taxable sale to the upstream test copy, leaving the offline demo intact."""

import os
import shutil
from pathlib import Path

import duckdb

source = Path(os.environ["DEMO_WORK_DIR"]) / "duckdb" / "shopify_raw.duckdb"
reporting = Path(os.environ["SHOPIFY_DUCKDB"])
shutil.copyfile(source, reporting)

# Order 1006 contains one $24 item with no discounts or refunds. Apply 5% tax.
with duckdb.connect(reporting, config={"storage_compatibility_version": "v1.4.0"}) as db:
    db.execute("BEGIN")
    db.execute(
        """
        update src_shopify.order_line_items
        set taxable = true,
            tax_lines = '[{"title":"Tax","rate":0.05,"priceSet":{"shopMoney":{"amount":"1.20"}}}]'
        where order_id = 1006 and price * quantity = 24
        """
    )
    db.execute(
        """
        update src_shopify.orders
        set total_tax = 1.20, current_total_tax = 1.20,
            total_price = total_price + 1.20, current_total_price = current_total_price + 1.20
        where id = 1006 and total_tax = 0
        """
    )
    db.execute(
        """
        update src_shopify.transactions
        set amount = amount + 1.20
        where order_id = 1006 and kind = 'SALE'
        """
    )
    db.execute("COMMIT")
