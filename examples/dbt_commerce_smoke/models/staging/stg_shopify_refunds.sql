{{ config(tags=['shopify_only']) }}

-- The refund total includes restocking adjustments. The line subtotal does not.
select
    r.id,
    r.order_id,
    r.total_refunded,
    sum(l.quantity) as refunded_units
from {{ source('src_shopify', 'refunds') }} r
left join {{ source('src_shopify', 'order_line_refunds') }} l on r.id = l.refund_id
group by r.id, r.order_id, r.total_refunded
