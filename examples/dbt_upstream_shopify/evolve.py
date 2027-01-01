"""Apply a second batch to the three reporting copies after their first dbt build."""

import os

import duckdb


def apply_batch(package, statements):
    with duckdb.connect(
        os.environ[f"{package}_DUCKDB"], config={"storage_compatibility_version": "v1.4.0"}
    ) as db:
        db.execute("begin")
        db.execute("set timezone = 'UTC'")
        db.execute(statements)
        db.execute("commit")


# A second shirt on order 1003 adds $39.50. Order 1002 returns one of two
# $89 packs, with $2 retained. Both orders were placed in early January.
apply_batch(
    "SHOPIFY",
    """
    comment on table main_shopify.shopify__orders is 'cycle 1';
    comment on table main_shopify.shopify__order_lines is 'cycle 1';

    update src_shopify.order_line_items
    set quantity = 2, _archway_extracted_at = now()
    where order_id = 1003 and quantity = 1 and price = 39.50;

    update src_shopify.orders
    set subtotal_price = 79, current_subtotal_price = 79,
        total_price = 84, current_total_price = 84,
        updated_at = '2026-01-31 12:00:00+00', _archway_extracted_at = now()
    where id = 1003;

    update src_shopify.orders
    set total_refunded = 87, current_subtotal_price = 91, current_total_price = 96,
        financial_status = 'PARTIALLY_REFUNDED',
        updated_at = '2026-01-31 12:00:00+00', _archway_extracted_at = now()
    where id = 1002;

    insert into src_shopify.refunds
        (id, order_id, created_at, processed_at, total_refunded, _archway_extracted_at)
    values ('gid://shopify/Refund/1002', 1002, '2026-01-31 12:00:00+00',
            '2026-01-31 12:00:00+00', 87, now());

    insert into src_shopify.order_line_refunds
        (id, refund_id, order_line_id, quantity, restock_type, subtotal, total_tax, _archway_extracted_at)
    values ('gid://shopify/RefundLineItem/1002', 'gid://shopify/Refund/1002',
            'gid://shopify/LineItem/1002', 1, 'RETURN', 87, 0, now());

    insert into src_shopify.transactions
        (id, order_id, parent_id, kind, status, gateway, amount, currency, test,
         created_at, processed_at, _archway_extracted_at)
    values ('gid://shopify/OrderTransaction/81003', 1003, null, 'SALE', 'SUCCESS',
            'stripe', 39.50, 'USD', false, '2026-01-31 12:00:00+00', '2026-01-31 12:00:00+00', now()),
           ('gid://shopify/OrderTransaction/91002', 1002, 'gid://shopify/OrderTransaction/1002',
            'REFUND', 'SUCCESS', 'stripe', 87, 'USD', false,
            '2026-01-31 12:00:00+00', '2026-01-31 12:00:00+00', now());
    """,
)

# Stripe records cents. The extra charge incurs a $1.45 fee.
apply_batch(
    "STRIPE",
    """
    insert into src_stripe.payment_intents
        (id, customer_id, amount, amount_received, currency, status, capture_method,
         created_at, _archway_extracted_at)
    values ('pi_edit', 'cus_203', 3950, 3950, 'usd', 'succeeded', 'automatic',
            '2026-01-31 12:00:00+00', now());

    insert into src_stripe.charges
        (id, customer_id, payment_intent_id, balance_transaction_id, amount, amount_refunded,
         currency, status, paid, captured, refunded, livemode, created_at, _archway_extracted_at)
    values ('ch_edit', 'cus_203', 'pi_edit', 'txn_edit', 3950, 0, 'usd', 'succeeded',
            true, true, false, true, '2026-01-31 12:00:00+00', now()),
           ('ch_test_excluded', 'cus_203', null, null, 1000, 0, 'usd', 'succeeded',
            true, true, false, false, '2026-01-31 12:00:00+00', now());

    update src_stripe.charges
    set amount_refunded = 8700, _archway_extracted_at = now()
    where id = 'ch_1002';

    insert into src_stripe.refunds
        (id, charge_id, payment_intent_id, balance_transaction_id, amount, currency,
         status, reason, created_at, _archway_extracted_at)
    values ('re_1002', 'ch_1002', 'pi_1002', 'txn_refund_1002', 8700, 'usd', 'succeeded',
            'requested_by_customer', '2026-01-31 12:00:00+00', now());

    insert into src_stripe.balance_transactions
        (id, source, txn_type, reporting_category, status, currency, amount, fee, net,
         created_at, available_on, _archway_extracted_at)
    values ('txn_edit', 'ch_edit', 'charge', 'charge', 'available', 'usd', 3950, 145, 3805,
            '2026-01-31 12:00:00+00', '2026-01-31 12:00:00+00', now()),
           ('txn_refund_1002', 're_1002', 'refund', 'refund', 'available', 'usd', -8700, 0, -8700,
            '2026-01-31 12:00:00+00', '2026-01-31 12:00:00+00', now());
    """,
)

apply_batch(
    "KLAVIYO",
    """
    insert into src_klaviyo.events
        (id, uuid, profile_id, metric_id, occurred_at, "timestamp", "value", campaign_id,
         event_properties, _archway_extracted_at)
    values ('event_edit', 'placed_edit', 'profile_203', 'metric_demo',
            '2026-01-31 12:00:00+00', epoch(timestamptz '2026-01-31 12:00:00+00'), 39.50,
            'campaign_demo', '{"$value":"39.50","order_id":1003,"$attributed_message":"campaign_demo"}',
            now());
    """,
)
