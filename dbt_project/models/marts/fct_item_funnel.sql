-- SKU-level e-commerce funnel mart built by unnesting GA4 `items` arrays.

with item_events as (
    select * from {{ ref('int_ga4_item_events') }}
),

sku_agg as (
    select
        item_id,
        any_value(item_name) as item_name,
        any_value(item_brand) as item_brand,
        any_value(item_category) as item_category,
        round(avg(price), 2) as unit_price,

        count(distinct case when event_name = 'view_item' then user_session_key end) as view_sessions,
        count(distinct case when event_name = 'add_to_cart' then user_session_key end) as add_to_cart_sessions,
        count(distinct case when event_name = 'begin_checkout' then user_session_key end) as begin_checkout_sessions,
        count(distinct case when event_name = 'purchase' then user_session_key end) as purchase_sessions,

        count(distinct case when event_name = 'begin_checkout' and device_category = 'desktop' then user_session_key end) as desktop_checkout_sessions,
        count(distinct case when event_name = 'purchase' and device_category = 'desktop' then user_session_key end) as desktop_purchase_sessions,
        count(distinct case when event_name = 'begin_checkout' and device_category = 'mobile' then user_session_key end) as mobile_checkout_sessions,
        count(distinct case when event_name = 'purchase' and device_category = 'mobile' then user_session_key end) as mobile_purchase_sessions,

        sum(case when event_name = 'purchase' then quantity else 0 end) as units_purchased,
        round(sum(case when event_name = 'purchase' then item_revenue else 0.0 end), 2) as total_item_revenue
    from item_events
    group by item_id
)

select
    item_id,
    item_name,
    item_brand,
    item_category,
    unit_price,
    view_sessions,
    add_to_cart_sessions,
    begin_checkout_sessions,
    purchase_sessions,
    desktop_checkout_sessions,
    desktop_purchase_sessions,
    mobile_checkout_sessions,
    mobile_purchase_sessions,
    units_purchased,
    total_item_revenue,
    round(add_to_cart_sessions * 100.0 / nullif(view_sessions, 0), 2) as view_to_cart_pct,
    round(begin_checkout_sessions * 100.0 / nullif(add_to_cart_sessions, 0), 2) as cart_to_checkout_pct,
    round(purchase_sessions * 100.0 / nullif(begin_checkout_sessions, 0), 2) as checkout_to_purchase_pct,
    round(purchase_sessions * 100.0 / nullif(view_sessions, 0), 2) as overall_view_to_purchase_pct
from sku_agg
order by total_item_revenue desc
