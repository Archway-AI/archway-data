select order_id
from {{ ref('mart_shopify_orders') }}
where net_sales is null
   or subtotal_price is null
   or refunds is null
   or net_sales is distinct from subtotal_price - refunds
   or gross_sales - discounts is distinct from subtotal_price

union all

select null
where not exists (select 1 from {{ ref('mart_shopify_orders') }})
