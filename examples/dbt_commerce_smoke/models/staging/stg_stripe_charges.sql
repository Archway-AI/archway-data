select
    id,
    (created_at at time zone 'UTC')::date as commerce_date,
    (amount - amount_refunded) * 0.01 as settled_amount
from {{ source('src_stripe', 'charges') }}
where paid and captured and status = 'succeeded'
