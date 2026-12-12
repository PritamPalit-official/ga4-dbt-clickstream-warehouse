{{
    config(
        materialized='incremental',
        unique_key='user_session_key',
        incremental_strategy='delete+insert'
    )
}}

with sessions as (
    select * from {{ ref('int_ga4_sessions') }}
    {% if is_incremental() %}
    where session_date >= (
        select coalesce(max(session_date) - interval '3 days', date '2000-01-01')
        from {{ this }}
    )
    {% endif %}
)

select
    user_session_key,
    user_pseudo_id,
    ga_session_id,
    session_date,
    session_start_ts,
    session_end_ts,
    session_duration_sec,
    total_engagement_time_msec,
    is_engaged_session,
    device_category,
    device_os,
    mobile_brand_name,
    browser,
    geo_country,
    geo_city,
    traffic_source,
    traffic_medium,
    traffic_campaign,
    channel_grouping,
    landing_page,
    exit_page,
    total_events,
    page_views,
    view_item_events,
    add_to_cart_events,
    begin_checkout_events,
    purchase_events,
    has_view_item,
    has_add_to_cart,
    has_begin_checkout,
    has_purchase,
    transaction_count,
    purchase_revenue,
    items_purchased_qty,
    case
        when has_purchase = 1 then 'purchase'
        when has_begin_checkout = 1 then 'begin_checkout'
        when has_add_to_cart = 1 then 'add_to_cart'
        when has_view_item = 1 then 'view_item'
        else 'browse_only'
    end as funnel_stage_reached,
    case
        when has_add_to_cart = 1 and has_begin_checkout = 0 then 1
        else 0
    end as cart_abandoned_flag,
    case
        when has_begin_checkout = 1 and has_purchase = 0 then 1
        else 0
    end as checkout_abandoned_flag
from sessions
