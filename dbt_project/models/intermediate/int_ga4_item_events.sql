-- Intermediate model: unnests the nested `items` array for ecommerce funnel events.

with item_events_raw as (
    select
        user_session_key,
        user_pseudo_id,
        ga_session_id,
        session_date,
        event_timestamp,
        event_name,
        device_category,
        traffic_medium,
        unnest(items) as item_struct
    from {{ ref('stg_ga4_events') }}
    where event_name in ('view_item', 'add_to_cart', 'begin_checkout', 'purchase')
      and len(items) > 0
)

select
    user_session_key,
    user_pseudo_id,
    ga_session_id,
    session_date,
    event_timestamp,
    event_name,
    device_category,
    traffic_medium,
    item_struct.item_id as item_id,
    item_struct.item_name as item_name,
    item_struct.item_brand as item_brand,
    item_struct.item_category as item_category,
    item_struct.price::double as price,
    item_struct.quantity::bigint as quantity,
    coalesce(item_struct.item_revenue, 0.0)::double as item_revenue
from item_events_raw
