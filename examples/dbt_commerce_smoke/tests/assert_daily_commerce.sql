with daily as (
    select * from {{ ref('fct_daily_commerce') }}
)

select commerce_date
from daily
where total_ad_spend is distinct from meta_ads_spend + google_ads_spend
   or typeof(google_ads_spend) <> 'DECIMAL(18,4)'
   or typeof(blended_roas) <> 'DECIMAL(18,2)'
   or typeof(blended_mer) <> 'DECIMAL(18,2)'
   or (blended_roas is null) <> (total_ad_spend = 0)
   or (blended_mer is null) <> (total_ad_spend = 0)
   or abs(attributed_ad_revenue - blended_roas * total_ad_spend) > 0.005 * abs(total_ad_spend)
   or abs(net_sales - blended_mer * total_ad_spend) > 0.005 * abs(total_ad_spend)

union all

-- The demo reports ratios of monthly totals, not averages of daily ratios.
select null
from daily
where currency = 'USD'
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
    or decimal_division(sum(attributed_ad_revenue)::decimal(36,4), sum(total_ad_spend), 2) is distinct from 3.86
    or decimal_division(sum(net_sales)::decimal(36,4), sum(total_ad_spend), 2) is distinct from 4.68

union all

select event_date from daily group by event_date, currency having count(*) > 1
