-- Independent ledger in shop money. The USD sale was created in December.
create schema src_shopify;
create table src_shopify.orders (
    id bigint, created_at timestamptz, processed_at timestamptz, test boolean,
    currency varchar, taxes_included boolean, total_tax decimal(18,4),
    total_shipping_price decimal(18,4), total_discounts decimal(18,4),
    subtotal_price decimal(18,4), current_subtotal_price decimal(18,4),
    updated_at timestamptz
);
insert into src_shopify.orders values
    (1, '2025-12-30', '2026-01-31 12:00:00+00', false, 'USD', false, 2, 5, 0, 100, 60, '2026-02-04'),
    (2, '2026-01-31', null, true,  'USD', false, 0, 0, 0, 500, 500, '2026-01-31'),
    (3, '2026-01-31', null, false, 'USD', false, 0, 0, 0, 50, 50, '2026-01-31'),
    (4, '2026-01-31', null, false, 'CAD', false, 0, 0, 0, 80, 0, '2026-02-10 14:23:00+00'),
    (5, '2026-01-31', null, false, 'EUR', true, 12, 0, 0, 112, 56, '2026-02-02'),
    (6, '2026-03-01', null, false, 'USD', false, 0, 0, 5, 45, 27, '2026-03-05'),
    -- Exchange for the unit returned under r4 on order 5. Both prices include 12% tax.
    (8, '2026-02-28', '2026-03-01 00:05:00+00', false, 'EUR', true, 6.9975, 0, 0, 65.31, 65.31, '2026-03-01 00:05:00+00');

create table src_shopify.order_line_items (
    id varchar, order_id bigint, price decimal(18,4), quantity bigint, current_quantity bigint,
    gift_card boolean,
    total_discount decimal(18,4), discount_allocations json, tax_lines json
);
insert into src_shopify.order_line_items values
    ('a', 1, 100, 1, 0, false, 0, '[]', '[{"priceSet":{"shopMoney":{"amount":"2"}}}]'),
    ('b', 2, 500, 1, 1, false, 0, '[]', '[]'),
    ('c', 3, 50, 1, 1, true, 0, '[]', '[]'),
    ('d', 4, 80, 1, 0, false, 0, '[]', '[]'),
    ('e', 5, 56, 2, 1, false, 0, '[]', '[{"priceSet":{"shopMoney":{"amount":"12"}}}]'),
    ('f', 6, 25, 2, 1, false, 5, '[{"allocatedAmountSet":{"shopMoney":{"amount":"5"}}}]', '[]'),
    ('exchange-r4', 8, 65.31, 1, 1, false, 0, '[]', '[{"priceSet":{"shopMoney":{"amount":"6.9975"}}}]');

create table src_shopify.refunds (
    id varchar, order_id bigint, created_at timestamptz, processed_at timestamptz,
    total_refunded decimal(18,4)
);
insert into src_shopify.refunds values
    ('r1', 1, '2026-01-31', '2026-02-02', 40),
    ('r2', 1, '2026-02-03', '2026-02-03', 5),
    ('r3', 1, '2026-02-04', '2026-02-04', 2),
    ('r4', 5, '2026-02-02', '2026-02-02', 56),
    ('r5', 6, '2026-03-03', '2026-03-03', 18),
    ('r6', 6, '2026-03-04', '2026-03-04', 5.00),
    ('r7', 6, '2026-03-05', '2026-03-05', 1.25);

create table src_shopify.order_line_refunds (
    refund_id varchar, order_line_id varchar, quantity bigint,
    subtotal decimal(18,4), total_tax decimal(18,4)
);
insert into src_shopify.order_line_refunds values
    ('r1', 'a', 1, 40, 0), ('r4', 'e', 1, 56, 6), ('r5', 'f', 1, 20, 0);
create table src_shopify.refund_shipping_lines (
    refund_id varchar, subtotal decimal(18,4), total_tax decimal(18,4)
);
insert into src_shopify.refund_shipping_lines values ('r2', 5, 0);
create table src_shopify.order_adjustments (
    refund_id varchar, reason varchar, amount decimal(18,4), tax_amount decimal(18,4)
);
insert into src_shopify.order_adjustments values
    ('r3', 'REFUND_DISCREPANCY', 0, -2), ('r5', 'RETURN_FEE', -2, 0),
    ('r5', 'DAMAGE', 1, 0), ('r5', 'REFUND_DISCREPANCY', -1, 0),
    ('r6', 'REFUND_DISCREPANCY', -5.00, 0),
    ('r7', 'DAMAGE', -1.25, 0);

-- The marketing sources are empty in this store.
create view stg_meta_ads_daily as
    select current_date as commerce_date, 0.00 as spend, 0 as conversions, 0.00 as revenue where false;
create view stg_google_ads_daily as select * from stg_meta_ads_daily;
create view stg_klaviyo_events as select current_date as commerce_date, 0 as attributed_revenue where false;
create view stg_stripe_charges as select current_date as commerce_date, 0 as settled_amount where false;
