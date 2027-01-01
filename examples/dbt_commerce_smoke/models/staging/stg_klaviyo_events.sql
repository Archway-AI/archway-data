select
    id,
    (occurred_at at time zone 'UTC')::date as commerce_date,
    case when campaign_id is not null or flow_id is not null then value else 0 end as attributed_revenue
from {{ source('src_klaviyo', 'events') }}
