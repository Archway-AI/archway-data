{{ config(tags=['shopify_only']) }}
{#- Prefer Shopify's immutable sales agreements when the raw database has them. Look them up
    beside the orders source: older raw databases and the offline demo have no agreements.
    Only the opening delimiters strip whitespace, so `with` always starts its own line. #}
{%- set orders_source = source('src_shopify', 'orders') %}
{%- set agreements_relation = adapter.get_relation(database=orders_source.database, schema=orders_source.schema, identifier='order_sales_agreements') if execute else none %}
{%- set sales_relation = adapter.get_relation(database=orders_source.database, schema=orders_source.schema, identifier='order_sales') if execute else none %}

with
{# Look up each relation on its own. An agreement whose `order_sales` table is missing
    must reach the fail-closed checks below, never silently restore the legacy estimate. #}
{% if agreements_relation is not none %}
raw_order_sales_agreements as (
    select order_id, id, happened_at, reason, sales_has_next_page
    from {{ agreements_relation }}
),
{% else %}
raw_order_sales_agreements as (
    select
        cast(null as bigint) as order_id, cast(null as varchar) as id,
        cast(null as timestamptz) as happened_at, cast(null as varchar) as reason,
        cast(null as boolean) as sales_has_next_page
    where 1 = 0
),
{% endif %}
{% if sales_relation is not none %}
raw_order_sales as (
    select agreement_id, id, line_type, total_amount, total_tax_amount,
        total_discount_before_taxes
    from {{ sales_relation }}
),
{% else %}
raw_order_sales as (
    select
        cast(null as varchar) as agreement_id, cast(null as varchar) as id,
        cast(null as varchar) as line_type, cast(null as decimal(18,4)) as total_amount,
        cast(null as decimal(18,4)) as total_tax_amount,
        cast(null as decimal(18,4)) as total_discount_before_taxes
    where 1 = 0
),
{% endif %}

agreement_sales as (
    select
        a.order_id, a.id as agreement_id, a.happened_at, upper(a.reason) as reason,
        coalesce(a.sales_has_next_page, false) as sales_has_next_page,
        s.id as sale_id, upper(s.line_type) as line_type, s.total_amount, s.total_tax_amount,
        s.total_discount_before_taxes
    from raw_order_sales_agreements a
    left join raw_order_sales s on s.agreement_id = a.id
),

-- Orders with any agreement report placement and edits only from agreements.
provider_orders as (
    select distinct order_id from agreement_sales
),

-- One event per order or order-edit agreement, fixed at its immutable happenedAt.
-- Refund and return agreements are skipped: refund events come from the refunds below.
agreements as (
    select
        order_id, agreement_id, happened_at, reason,
        count(line_type) filter (where line_type = 'PRODUCT') as line_count,
        coalesce(sum(case when line_type = 'PRODUCT'
            then total_amount - total_tax_amount end), 0) as products,
        coalesce(sum(case when line_type = 'PRODUCT'
            then total_discount_before_taxes end), 0) as product_discounts,
        coalesce(sum(case when line_type = 'GIFT_CARD'
            then total_amount - total_tax_amount end), 0) as gift_cards,
        coalesce(sum(case when line_type = 'SHIPPING'
            then total_amount - total_tax_amount end), 0) as shipping,
        coalesce(sum(case when line_type not in ('PRODUCT', 'GIFT_CARD', 'SHIPPING')
            then total_amount - total_tax_amount end), 0) as other,
        coalesce(sum(total_tax_amount), 0) as tax
    from agreement_sales
    group by order_id, agreement_id, happened_at, reason
    -- Nested sales cannot paginate. A truncated agreement would under-report, so fail closed.
    -- An agreement replaces the legacy estimate for its order, so an agreement without its
    -- sales, or a sale without its amounts, must fail rather than report $0.
    having case
        when bool_or(sales_has_next_page)
            then error('incomplete Shopify sales agreement: sales_has_next_page = true')
        when count(sale_id) = 0
            then error('incomplete sales agreement: missing order_sales children')
        when count(sale_id) <> count(total_amount) or count(sale_id) <> count(total_tax_amount)
            then error('incomplete sales agreement: NULL order_sales amount')
        when count(sale_id) <> count(line_type)
            then error('incomplete sales agreement: NULL order_sales line_type')
        when reason not in ('ORDER', 'ORDER_EDIT', 'REFUND', 'RETURN')
            then error('unsupported Shopify sales agreement reason')
        else reason in ('ORDER', 'ORDER_EDIT') end
),

lines as (
    select
        order_id,
        count(*) as line_count,
        sum(case when is_gift_card then 0 else price * quantity end) as gross,
        sum(case when is_gift_card then 0 else discount end) as discounts,
        sum(case when is_gift_card then price * quantity - discount else 0 end) as gift_cards,
        sum(tax) as tax
    from {{ ref('stg_shopify_order_lines') }}
    group by order_id
),

-- Shopify excludes both removed and refunded units from currentQuantity.
refunded as (
    select order_line_id, sum(quantity) as units
    from {{ source('src_shopify', 'order_line_refunds') }}
    group by order_line_id
),

edited as (
    select
        l.*,
        case when edited_quantity_delta < 0
             then least(edited_quantity_delta + coalesce(r.units, 0), 0)
             else edited_quantity_delta + coalesce(r.units, 0) end as edit_units
    from {{ ref('stg_shopify_order_lines') }} l
    left join refunded r on r.order_line_id = l.id
    where edited_quantity_delta <> 0
),

priced_edits as (
    select
        order_id, is_gift_card,
        price * edit_units - decimal_division(discount * edit_units, quantity, 4) as amount,
        decimal_division(tax * edit_units, quantity, 4) as tax
    from edited
    where edit_units <> 0
),

edits as (
    select
        order_id,
        sum(case when is_gift_card then 0 else amount end) as merchandise,
        sum(case when is_gift_card then amount else 0 end) as gift_cards,
        sum(tax) as tax
    from priced_edits
    group by order_id
),

events as (
    select
        o.id as order_id, o.currency, o.processed_at as event_at,
        'sale' as event_type, cast(null as varchar) as refund_id,
        l.line_count,
        l.gross - case when o.taxes_included then l.tax else 0 end as gross_sales,
        l.discounts,
        l.gift_cards as gift_card_sales,
        o.shipping - case when o.taxes_included then o.total_tax - l.tax else 0 end as shipping,
        o.total_tax as taxes,
        0 as refunds, 0 as merchandise_returns, 0 as gift_card_returns,
        0 as shipping_refunds, 0 as tax_refunds,
        0 as return_fees, 0 as refund_discrepancy, 0 as other_adjustments,
        0 as order_edit_adjustment,
        'estimated_legacy' as event_basis
    from {{ ref('stg_shopify_orders') }} o
    join lines l on o.id = l.order_id
    where not o.test
      and not exists (select 1 from provider_orders p where p.order_id = o.id)

    union all

    select
        r.order_id, o.currency, r.processed_at,
        'refund', r.id,
        0, 0, 0, 0, 0, 0,
        r.total_refunded, r.merchandise_returns, r.gift_card_returns,
        r.shipping_refunds, r.tax_refunds,
        r.return_fees, r.refund_discrepancy, r.other_adjustments, 0,
        'provider_refund'
    from {{ ref('stg_shopify_refunds') }} r
    join {{ ref('stg_shopify_orders') }} o on o.id = r.order_id
    where not o.test

    union all

    select
        o.id, o.currency, o.updated_at,
        'order_edit', null,
        0, 0, 0, e.gift_cards, 0, e.tax,
        0, 0, 0, 0, 0, 0, 0, 0,
        e.merchandise - case when o.taxes_included then e.tax else 0 end,
        'estimated_legacy'
    from edits e
    join {{ ref('stg_shopify_orders') }} o on o.id = e.order_id
    where not o.test
      and not exists (select 1 from provider_orders p where p.order_id = o.id)

    union all

    select
        a.order_id, o.currency, a.happened_at,
        case when a.reason = 'ORDER' then 'sale' else 'order_edit' end, null,
        case when a.reason = 'ORDER' then a.line_count else 0 end,
        case when a.reason = 'ORDER' then a.products + a.product_discounts else 0 end,
        case when a.reason = 'ORDER' then a.product_discounts else 0 end,
        a.gift_cards, a.shipping, a.tax,
        0, 0, 0, 0, 0, 0, 0, a.other,
        case when a.reason = 'ORDER' then 0 else a.products end,
        'provider_sales_agreement'
    from agreements a
    join {{ ref('stg_shopify_orders') }} o on o.id = a.order_id
    where not o.test
)

select
    events.*,
    {% if var('store_timezone', 'UTC') == 'UTC' %}
    cast(epoch_ms(epoch_ms(event_at)) as date) as event_date,
    {% else %}
    cast(epoch_ms(epoch_ms(event_at) + 1000::bigint * coalesce(tz.seconds_east, error('date outside shop calendar'))) as date) as event_date,
    {% endif %}
    gross_sales - discounts + order_edit_adjustment - merchandise_returns - return_fees as net_sales,
    net_sales + shipping - shipping_refunds + taxes - tax_refunds
        + refund_discrepancy + other_adjustments as total_sales
from events
{% if var('store_timezone', 'UTC') != 'UTC' %}
{{ shopify_offsets(var('store_timezone')) }}
{% endif %}
