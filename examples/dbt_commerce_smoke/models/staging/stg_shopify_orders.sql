{{ config(tags=['shopify_only']) }}

select
    id,
    created_at,
    updated_at,
    coalesce(processed_at, created_at) as processed_at,
    coalesce(test, false) as test,
    currency,
    coalesce(taxes_included, false) as taxes_included,
    coalesce(total_tax, 0) as total_tax,
    coalesce(total_shipping_price, 0) as shipping,
    total_discounts as discounts,
    subtotal_price
from {{ source('src_shopify', 'orders') }}
