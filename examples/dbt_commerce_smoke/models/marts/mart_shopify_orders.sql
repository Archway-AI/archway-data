{{ config(tags=['shopify_only']) }}

-- Lifetime summary per order. Use the event fact for period reporting.
select
    e.order_id,
    o.created_at,
    e.currency,
    sum(e.gross_sales) as gross_sales,
    sum(e.discounts) as discounts,
    sum(e.order_edit_adjustment) as order_edit_adjustment,
    cast(sum(e.gross_sales - e.discounts) as decimal(18,4)) as subtotal_price,
    sum(e.gift_card_sales) as gift_card_sales,
    sum(e.gift_card_returns) as gift_card_returns,
    sum(e.refunds) as refunds,
    sum(e.merchandise_returns) as merchandise_returns,
    sum(e.return_fees) as return_fees,
    sum(e.shipping_refunds) as shipping_refunds,
    sum(e.tax_refunds) as tax_refunds,
    sum(e.refund_discrepancy) as refund_discrepancy,
    sum(e.other_adjustments) as other_adjustments,
    sum(e.net_sales) as net_sales,
    sum(e.total_sales) as total_sales,
    sum(e.line_count) as line_count
from {{ ref('fct_shopify_financial_events') }} e
join {{ ref('stg_shopify_orders') }} o on e.order_id = o.id
group by e.order_id, o.created_at, e.currency
