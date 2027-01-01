select
    e.id,
    (e.occurred_at at time zone 'UTC')::date as commerce_date,
    case
        when m.name = 'Placed Order' and (e.campaign_id is not null or e.flow_id is not null)
        then e.value else 0
    end as attributed_revenue
from {{ source('src_klaviyo', 'events') }} e
left join {{ source('src_klaviyo', 'metrics') }} m on e.metric_id = m.id
