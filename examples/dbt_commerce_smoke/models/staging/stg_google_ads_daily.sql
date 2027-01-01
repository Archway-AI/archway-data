select
    date as commerce_date,
    (sum(cost_micros) / 1000000.0)::decimal(18,4) as spend,
    sum(conversions::decimal(18,4)) as conversions,
    sum(conversions_value::decimal(18,4)) as revenue
from {{ source('src_google_ads', 'campaign_stats') }}
group by commerce_date
