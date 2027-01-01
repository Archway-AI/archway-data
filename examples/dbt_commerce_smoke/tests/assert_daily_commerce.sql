with daily as (
    select * from {{ ref('fct_daily_commerce') }}
)

select commerce_date
from daily
where total_ad_spend is distinct from meta_ads_spend + google_ads_spend
   or blended_roas is distinct from round(attributed_ad_revenue / total_ad_spend, 2)::decimal(18,2)
   or blended_mer is distinct from round(net_sales / total_ad_spend, 2)::decimal(18,2)

union all

-- The demo reports ratios of monthly totals, not averages of daily ratios.
select null
from daily
having count(*) <> 30
    or sum(net_sales) is distinct from 1639.00
    or sum(meta_ads_spend) is distinct from 191.25
    or sum(google_ads_spend) is distinct from 159.06
    or sum(meta_ads_conversions) is distinct from 8
    or sum(google_ads_conversions) is distinct from 8
    or sum(klaviyo_attributed_revenue) is distinct from 1513.00
    or sum(stripe_settled_charges) is distinct from 1759.00
    or sum(attributed_ad_revenue) is distinct from 1350.75
    or sum(total_ad_spend) is distinct from 350.31
    or round(sum(attributed_ad_revenue) / sum(total_ad_spend), 2) is distinct from 3.86
    or round(sum(net_sales) / sum(total_ad_spend), 2) is distinct from 4.68
