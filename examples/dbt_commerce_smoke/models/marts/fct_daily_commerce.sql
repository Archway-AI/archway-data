with sales as (
    select
        event_date as commerce_date, currency,
        sum(gross_sales) as gross_sales,
        sum(discounts) as discounts,
        sum(order_edit_adjustment) as order_edit_adjustment,
        sum(gift_card_sales - gift_card_returns) as gift_cards,
        sum(merchandise_returns) as merchandise_returns,
        sum(return_fees) as return_fees,
        sum(refund_discrepancy) as refund_discrepancy,
        sum(other_adjustments) as other_adjustments,
        sum(shipping - shipping_refunds) as shipping,
        sum(taxes - tax_refunds) as taxes,
        sum(net_sales) as net_sales,
        sum(total_sales) as total_sales
    from {{ ref('fct_shopify_financial_events') }}
    group by event_date, currency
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

-- The other demo sources report USD. Join them only to that currency.
marketing as (
    select
        commerce_date,
        'USD' as currency,
        coalesce(m.spend, 0) as meta_ads_spend,
        coalesce(m.conversions, 0) as meta_ads_conversions,
        coalesce(g.spend, 0) as google_ads_spend,
        coalesce(g.conversions, 0) as google_ads_conversions,
        coalesce(m.revenue, 0) + coalesce(g.revenue, 0) as attributed_ad_revenue,
        coalesce(k.revenue, 0) as klaviyo_attributed_revenue,
        coalesce(p.charges, 0) as stripe_settled_charges
    from {{ ref('stg_meta_ads_daily') }} m
    full join {{ ref('stg_google_ads_daily') }} g using (commerce_date)
    full join klaviyo k using (commerce_date)
    full join stripe p using (commerce_date)
),

daily as (
    select
        commerce_date, currency,
        coalesce(gross_sales, 0) as gross_sales,
        coalesce(discounts, 0) as discounts,
        coalesce(order_edit_adjustment, 0) as order_edit_adjustment,
        coalesce(gift_cards, 0) as gift_cards,
        coalesce(merchandise_returns, 0) as merchandise_returns,
        coalesce(return_fees, 0) as return_fees,
        coalesce(refund_discrepancy, 0) as refund_discrepancy,
        coalesce(other_adjustments, 0) as other_adjustments,
        coalesce(shipping, 0) as shipping,
        coalesce(taxes, 0) as taxes,
        coalesce(net_sales, 0) as net_sales,
        coalesce(total_sales, 0) as total_sales,
        coalesce(meta_ads_spend, 0) as meta_ads_spend,
        coalesce(meta_ads_conversions, 0) as meta_ads_conversions,
        coalesce(google_ads_spend, 0) as google_ads_spend,
        coalesce(google_ads_conversions, 0) as google_ads_conversions,
        coalesce(attributed_ad_revenue, 0) as attributed_ad_revenue,
        coalesce(klaviyo_attributed_revenue, 0) as klaviyo_attributed_revenue,
        coalesce(stripe_settled_charges, 0) as stripe_settled_charges
    from sales
    full join marketing using (commerce_date, currency)
)

select
    *,
    commerce_date as event_date,
    cast(date_trunc('month', commerce_date) as date) as event_month,
    meta_ads_spend + google_ads_spend as total_ad_spend,
    -- decimal_division rounds the exact ratio to two places, with ties to even.
    decimal_division(attributed_ad_revenue::decimal(36,4), nullif(total_ad_spend, 0), 2)
        ::decimal(18,2) as blended_roas,
    decimal_division(net_sales::decimal(36,4), nullif(total_ad_spend, 0), 2)
        ::decimal(18,2) as blended_mer
from daily
