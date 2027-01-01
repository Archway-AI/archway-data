{{ config(tags=['shopify_only']) }}

-- Aggregate each child separately to avoid multiplying amounts on a multi-line refund.
with merchandise as (
    select
        refund_id,
        sum(quantity) as refunded_units,
        sum(subtotal) as merchandise_returns,
        sum(total_tax) as line_tax
    from {{ source('src_shopify', 'order_line_refunds') }}
    group by refund_id
),

shipping as (
    select
        refund_id,
        sum(subtotal) as shipping_refunds,
        sum(total_tax) as shipping_tax
    from {{ source('src_shopify', 'refund_shipping_lines') }}
    group by refund_id
),

adjustments as (
    select refund_id, -sum(tax_amount) as adjustment_tax
    from {{ source('src_shopify', 'order_adjustments') }}
    group by refund_id
)

select
    r.id,
    r.order_id,
    r.total_refunded,
    coalesce(m.refunded_units, 0) as refunded_units,
    coalesce(m.merchandise_returns, 0) as merchandise_returns,
    coalesce(s.shipping_refunds, 0) as shipping_refunds,
    coalesce(m.line_tax, 0) + coalesce(s.shipping_tax, 0)
        + coalesce(a.adjustment_tax, 0) as tax_refunds
from {{ source('src_shopify', 'refunds') }} r
left join merchandise m on m.refund_id = r.id
left join shipping s on s.refund_id = r.id
left join adjustments a on a.refund_id = r.id
