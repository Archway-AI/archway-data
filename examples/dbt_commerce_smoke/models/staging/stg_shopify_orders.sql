{{ config(tags=['shopify_only']) }}

select
    id,
    created_at,
    total_discounts as discounts,
    subtotal_price
from {{ source('src_shopify', 'orders') }}
