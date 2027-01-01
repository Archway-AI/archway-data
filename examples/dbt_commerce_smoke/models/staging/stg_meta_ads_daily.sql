-- Read each array independently so multiple action types cannot multiply spend.
with ads as (
    select
        date as commerce_date,
        spend,
        (select sum((a.value ->> 'value')::bigint)
         from json_each(i.actions) a
         where (a.value ->> 'action_type') = 'purchase') as conversions,
        (select sum((v.value ->> 'value')::decimal(18,4))
         from json_each(i.action_values) v
         where (v.value ->> 'action_type') = 'purchase') as revenue
    from {{ source('src_meta_ads', 'insights') }} i
)

select
    commerce_date,
    sum(spend) as spend,
    coalesce(sum(conversions), 0) as conversions,
    coalesce(sum(revenue), 0) as revenue
from ads
group by commerce_date
