{{ config(tags=['shopify_only']) }}

-- Each child contributes once, even when several adjustments share a refund.
with returned as (
    select
        r.refund_id,
        sum(r.quantity) as refunded_units,
        sum(case when l.is_gift_card then r.subtotal else 0 end) as gift_card_returns,
        sum(case when l.is_gift_card then 0 else r.subtotal end) as merchandise,
        sum(coalesce(r.total_tax, 0)) as tax
    from {{ source('src_shopify', 'order_line_refunds') }} r
    left join {{ ref('stg_shopify_order_lines') }} l on l.id = r.order_line_id
    group by r.refund_id
),

shipping as (
    select refund_id, sum(subtotal) as shipping, sum(total_tax) as tax
    from {{ source('src_shopify', 'refund_shipping_lines') }}
    group by refund_id
),

classified as (
    select
        refund_id,
        case upper(reason)
            when 'RESTOCK' then 'restocking_fee'
            when 'PENDING_REFUND_DISCREPANCY' then 'refund_discrepancy'
            when 'FULL_RETURN_BALANCING_ADJUSTMENT' then 'refund_discrepancy'
            else lower(replace(reason, ' ', '_'))
        end as kind,
        amount, coalesce(tax_amount, 0) as tax_amount
    from {{ source('src_shopify', 'order_adjustments') }}
),

adjustments as (
    select
        refund_id,
        sum(case when kind in ('restocking_fee', 'return_fee') then amount else 0 end) as fees,
        sum(case when kind = 'shipping_refund' then amount else 0 end) as shipping,
        sum(case when kind = 'tax_refund' then coalesce(nullif(tax_amount, 0), amount)
                 when kind = 'refund_discrepancy' then -tax_amount
                 else tax_amount end) as tax,
        sum(case when kind = 'refund_discrepancy' then amount else 0 end) as discrepancy,
        sum(case when kind in ('refund_discrepancy', 'tax_refund', 'shipping_refund',
                              'restocking_fee', 'return_fee') then 0 else amount end) as other
    from classified
    group by refund_id
)

select
    r.id,
    r.order_id,
    coalesce(r.processed_at, r.created_at) as processed_at,
    r.total_refunded,
    coalesce(m.refunded_units, 0) as refunded_units,
    coalesce(m.gift_card_returns, 0) as gift_card_returns,
    coalesce(m.merchandise, 0) - case when o.taxes_included then coalesce(m.tax, 0) else 0 end
        as merchandise_returns,
    coalesce(s.shipping, 0) - case when o.taxes_included then coalesce(s.tax, 0) else 0 end
        + coalesce(a.shipping, 0) as shipping_refunds,
    coalesce(m.tax, 0) + coalesce(s.tax, 0) + coalesce(a.tax, 0) as tax_refunds,
    coalesce(a.fees, 0) as return_fees,
    coalesce(a.discrepancy, 0) as refund_discrepancy,
    coalesce(a.other, 0) as other_adjustments
from {{ source('src_shopify', 'refunds') }} r
join {{ ref('stg_shopify_orders') }} o on o.id = r.order_id
left join returned m on m.refund_id = r.id
left join shipping s on s.refund_id = r.id
left join adjustments a on a.refund_id = r.id
