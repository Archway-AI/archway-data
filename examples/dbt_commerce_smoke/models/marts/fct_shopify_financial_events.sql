{{ config(tags=['shopify_only']) }}

with lines as (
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
        0 as order_edit_adjustment
    from {{ ref('stg_shopify_orders') }} o
    join lines l on o.id = l.order_id
    where not o.test

    union all

    select
        r.order_id, o.currency, r.processed_at,
        'refund', r.id,
        0, 0, 0, 0, 0, 0,
        r.total_refunded, r.merchandise_returns, r.gift_card_returns,
        r.shipping_refunds, r.tax_refunds,
        r.return_fees, r.refund_discrepancy, r.other_adjustments, 0
    from {{ ref('stg_shopify_refunds') }} r
    join {{ ref('stg_shopify_orders') }} o on o.id = r.order_id
    where not o.test

    union all

    select
        o.id, o.currency, o.updated_at,
        'order_edit', null,
        0, 0, 0, e.gift_cards, 0, e.tax,
        0, 0, 0, 0, 0, 0, 0, 0,
        e.merchandise - case when o.taxes_included then e.tax else 0 end
    from edits e
    join {{ ref('stg_shopify_orders') }} o on o.id = e.order_id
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
