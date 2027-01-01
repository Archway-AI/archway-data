select o.order_id, f.id
from {{ ref('mart_shopify_orders') }} o
full join {{ source('shopify_fivetran', 'order') }} f on o.order_id = f.id
where o.order_id is null
   or f.id is null
   or o.net_sales is distinct from f.current_subtotal_price
   or typeof(o.subtotal_price) <> 'DECIMAL(18,4)'
   or typeof(o.created_at) <> 'TIMESTAMP WITH TIME ZONE'
