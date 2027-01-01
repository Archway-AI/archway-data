with sales as (
    select
        (created_at at time zone 'UTC')::date as commerce_date,
        sum(net_sales) as net_sales
    from {{ ref('mart_shopify_orders') }}
    group by commerce_date
),

klaviyo as (
    select commerce_date, sum(attributed_revenue) as revenue
    from {{ ref('stg_klaviyo_events') }}
    group by commerce_date
),

stripe as (
    select commerce_date, sum(settled_amount) as charges
    from {{ ref('stg_stripe_charges') }}
    group by commerce_date
),

daily as (
    select
        commerce_date,
        coalesce(s.net_sales, 0) as net_sales,
        coalesce(m.spend, 0) as meta_ads_spend,
        coalesce(m.conversions, 0) as meta_ads_conversions,
        coalesce(g.spend, 0) as google_ads_spend,
        coalesce(g.conversions, 0) as google_ads_conversions,
        coalesce(m.revenue, 0) + coalesce(g.revenue, 0) as attributed_ad_revenue,
        coalesce(k.revenue, 0) as klaviyo_attributed_revenue,
        coalesce(p.charges, 0) as stripe_settled_charges
    from sales s
    full join {{ ref('stg_meta_ads_daily') }} m using (commerce_date)
    full join {{ ref('stg_google_ads_daily') }} g using (commerce_date)
    full join klaviyo k using (commerce_date)
    full join stripe p using (commerce_date)
)

select
    *,
    meta_ads_spend + google_ads_spend as total_ad_spend,
    -- decimal_division rounds the exact ratio to two places, with ties to even.
    decimal_division(attributed_ad_revenue::decimal(36,4), nullif(total_ad_spend, 0), 2)
        ::decimal(18,2) as blended_roas,
    decimal_division(net_sales::decimal(36,4), nullif(total_ad_spend, 0), 2)
        ::decimal(18,2) as blended_mer
from daily
