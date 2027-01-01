{{ config(tags=['shopify_only']) }}

with lines as (
    select
        order_id,
        sum(price * quantity) as gross_sales,
        count(*) as line_count
    from {{ ref('stg_shopify_order_lines') }}
    group by order_id
),

refunds as (
    select
        order_id,
        sum(total_refunded) as amount,
        sum(merchandise_returns) as merchandise_returns,
        sum(shipping_refunds) as shipping_refunds,
        sum(tax_refunds) as tax_refunds
    from {{ ref('stg_shopify_refunds') }}
    group by order_id
)

select
    o.id as order_id,
    o.created_at,
    l.gross_sales,
    o.discounts,
    o.subtotal_price,
    coalesce(r.amount, 0) as refunds,
    coalesce(r.merchandise_returns, 0) as merchandise_returns,
    coalesce(r.shipping_refunds, 0) as shipping_refunds,
    coalesce(r.tax_refunds, 0) as tax_refunds,
    l.gross_sales - o.discounts - coalesce(r.merchandise_returns, 0) as net_sales,
    l.line_count
from {{ ref('stg_shopify_orders') }} o
left join lines l on o.id = l.order_id
left join refunds r on o.id = r.order_id
