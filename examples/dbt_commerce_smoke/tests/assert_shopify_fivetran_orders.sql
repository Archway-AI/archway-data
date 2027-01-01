select o.order_id, f.id
from {{ ref('mart_shopify_orders') }} o
full join (select * from {{ source('shopify_fivetran', 'order') }} where not coalesce(test, false)) f on o.order_id = f.id
where o.order_id is null
   or f.id is null
   or (not coalesce(f.taxes_included, false) and o.net_sales + o.gift_card_sales - o.gift_card_returns is distinct from f.current_subtotal_price)
   or typeof(o.subtotal_price) <> 'DECIMAL(18,4)'
   or typeof(o.created_at) <> 'TIMESTAMP WITH TIME ZONE'
