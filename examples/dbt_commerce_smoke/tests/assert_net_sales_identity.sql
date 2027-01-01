select m.order_id
from {{ ref('mart_shopify_orders') }} m
left join {{ source('src_shopify', 'orders') }} o on o.id = m.order_id
where m.net_sales is null
   or m.subtotal_price is null
   or m.refunds is null
   or m.shipping_refunds is null
   or m.tax_refunds is null
   or m.merchandise_returns is null
   or m.net_sales is distinct from m.subtotal_price + m.order_edit_adjustment - m.merchandise_returns - m.return_fees
   or (not coalesce(o.taxes_included, false) and m.net_sales + m.gift_card_sales - m.gift_card_returns is distinct from o.current_subtotal_price)
   or m.gross_sales - m.discounts is distinct from m.subtotal_price

union all

select null
where not exists (select 1 from {{ ref('mart_shopify_orders') }})
