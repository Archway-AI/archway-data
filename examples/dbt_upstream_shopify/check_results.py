"""Verify upstream dbt results and exact reporting totals for each sync cycle."""

import argparse
import json
import os
from collections import Counter
from decimal import Decimal
from pathlib import Path

import duckdb

package_counts = {"shopify": (103, 104), "stripe": (63, 48), "klaviyo": (18, 20)}
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("package", choices=package_counts)
parser.add_argument("result_path", type=Path)
parser.add_argument("cycle", type=int, choices=[1, 2], nargs="?", default=1)
args = parser.parse_args()
package = args.package
second = args.cycle == 2
model_count, test_count = package_counts[package]
results = json.loads(args.result_path.read_text())["results"]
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
        raise SystemExit(f"Cycle {args.cycle} {table} expected {expected}, got {actual}")
    print(f"Cycle {args.cycle} {table} matched {actual}")


if package == "shopify":
    refund_count = 4 if second else 3
    returns = 249 if second else 162
    # Each upstream model has its own grain. Joining them would repeat order amounts.
    with duckdb.connect(os.environ["SHOPIFY_DUCKDB"], read_only=True) as db:
        if second:
            # A full refresh replaces the tables and loses their cycle 1 comments.
            check_values(
                db,
                "incremental tables",
                """
                select count(*) as retained
                from duckdb_tables()
                where schema_name = 'main_shopify' and comment = 'cycle 1'
                  and table_name in ('shopify__orders', 'shopify__order_lines')
                """,
                {"retained": 2},
            )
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
                "gross_sales": Decimal("1883.50") if second else 1844,
                "discounts": 43, "returns": returns,
                "net_sales": Decimal("1591.50") if second else 1639,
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
                "row_count": refund_count, "refunds": refund_count, "total_refunded": returns,
                "restocked": refund_count, "refunds_with_restock": refund_count,
            },
        )
        check_values(
            db,
            "shopify__order_lines",
            """
            select count(*) as row_count, count(distinct order_line_id) as lines,
                   sum(quantity) filter (where order_id = 1003) as edited_units,
                   sum(refunded_quantity) filter (where order_id = 1002) as returned_units,
                   sum(order_line_tax) as taxes, sum(refunded_subtotal) as refunded_subtotal
            from main_shopify.shopify__order_lines
            """,
            {
                "row_count": 24, "lines": 24,
                "edited_units": 2 if second else 1, "returned_units": 1 if second else 0,
                "taxes": Decimal("1.20"), "refunded_subtotal": returns,
            },
        )
elif package == "stripe":
    with duckdb.connect(os.environ["STRIPE_DUCKDB"], read_only=True) as db:
        check_values(
            db,
            "stg_stripe__charge",
            """
            select count(*) as row_count,
                   count(*) filter (where charge_id = 'ch_test_excluded') as excluded_test_charges
            from main_stg_stripe.stg_stripe__charge
            """,
            {"row_count": 25 if second else 24, "excluded_test_charges": 0},
        )
        check_values(
            db,
            "stripe__balance_transactions",
            """
            select count(*) as row_count, count(distinct balance_transaction_id) as transactions,
                   count(distinct charge_id) as charges, count(distinct refund_id) as refunds,
                   sum(balance_transaction_amount) filter (where balance_transaction_type = 'charge') as charge_cents,
                   sum(balance_transaction_amount) filter (where balance_transaction_type = 'refund') as refund_cents,
                   sum(balance_transaction_fee) as fee_cents,
                   sum(balance_transaction_net) filter (where balance_transaction_type != 'payout') as net_cents
            from main_stripe.stripe__balance_transactions
            """,
            {
                "row_count": 30 if second else 28, "transactions": 30 if second else 28,
                "charges": 25 if second else 24, "refunds": 4 if second else 3,
                "charge_cents": 196050 if second else 192100,
                "refund_cents": -24900 if second else -16200,
                "fee_cents": 6440 if second else 6295,
                "net_cents": 164710 if second else 169605,
            },
        )
        check_values(
            db,
            "stripe__subscription_details",
            """
            select count(*) as row_count, count(distinct subscription_id) as subscriptions,
                   count(*) filter (where status = 'active') as active,
                   count(distinct customer_id) as customers
            from main_stripe.stripe__subscription_details
            """,
            {"row_count": 3, "subscriptions": 3, "active": 3, "customers": 3},
        )
elif package == "klaviyo":
    with duckdb.connect(os.environ["KLAVIYO_DUCKDB"], read_only=True) as db:
        check_values(
            db,
            "campaign message and audience links",
            """
            select count(*) as links, count(distinct c.campaign_id) as campaigns,
                   count(distinct m.id) as messages, count(distinct a.id) as audiences
            from main_klaviyo.klaviyo__campaigns c
            join klaviyo_fivetran.campaign_message m on m.campaign_id = c.campaign_id
            join klaviyo_fivetran.campaign_audience a
              on a.campaign_id = c.campaign_id and a.id = m.audience_id
            """,
            {"links": 2, "campaigns": 2, "messages": 2, "audiences": 2},
        )
        check_values(
            db,
            "klaviyo__events",
            """
            select count(*) as row_count, count(distinct event_id) as events,
                   count(distinct person_id) as people, count(person_email) as linked_people,
                   sum(cast(numeric_value as decimal(18,4))) as event_value,
                   count(*) filter (where person_id = 'profile_203'
                       and last_touch_campaign_id = 'campaign_demo') as new_touches
            from main_klaviyo.klaviyo__events
            """,
            {
                "row_count": 25 if second else 24, "events": 25 if second else 24,
                "people": 12, "linked_people": 25 if second else 24,
                "event_value": Decimal("1840.50") if second else 1801,
                "new_touches": 1 if second else 0,
            },
        )
        check_values(
            db,
            "klaviyo__persons",
            """
            select count(*) as row_count, count(distinct person_id) as people,
                   sum(count_total_campaigns) as campaigns_per_person
            from main_klaviyo.klaviyo__persons
            """,
            {"row_count": 12, "people": 12, "campaigns_per_person": 7 if second else 6},
        )
        check_values(
            db,
            "klaviyo__campaigns",
            """
            select count(*) as row_count, count(distinct campaign_id) as campaigns,
                   sum(total_count_unique_people) as people_per_campaign
            from main_klaviyo.klaviyo__campaigns
            """,
            {"row_count": 2, "campaigns": 2, "people_per_campaign": 7 if second else 6},
        )
