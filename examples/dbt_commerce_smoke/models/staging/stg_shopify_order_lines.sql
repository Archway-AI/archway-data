{{ config(tags=['shopify_only']) }}

select
    id,
    order_id,
    price,
    quantity
from {{ source('src_shopify', 'order_line_items') }}
