{{ config(tags=['shopify_only']) }}

select
    l.id,
    l.order_id,
    l.price,
    l.quantity,
    l.current_quantity,
    l.current_quantity - l.quantity as edited_quantity_delta,
    coalesce(l.gift_card, false) as is_gift_card,
    coalesce((
        select sum(cast(json_extract_string(d.value, '$.allocatedAmountSet.shopMoney.amount') as decimal(18,4)))
        from json_each(l.discount_allocations) as d
    ), l.total_discount, 0) as discount,
    coalesce((
        select sum(cast(json_extract_string(t.value, '$.priceSet.shopMoney.amount') as decimal(18,4)))
        from json_each(l.tax_lines) as t
    ), 0) as tax
from {{ source('src_shopify', 'order_line_items') }} l
