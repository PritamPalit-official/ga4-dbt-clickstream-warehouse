-- Intermediate session aggregation model: rolls up staged GA4 events to session grain.

with events as (
    select * from {{ ref('stg_ga4_events') }}
),

ordered_pages as (
    select
        user_session_key,
        first_value(page_location) over (
            partition by user_session_key
            order by event_timestamp asc
            rows between unbounded preceding and unbounded following
        ) as landing_page,
        last_value(page_location) over (
            partition by user_session_key
            order by event_timestamp asc
            rows between unbounded preceding and unbounded following
        ) as exit_page
    from events
),

session_pages as (
    select distinct
        user_session_key,
        landing_page,
        exit_page
    from ordered_pages
),

aggregated as (
    select
        e.user_session_key,
        e.user_pseudo_id,
        e.ga_session_id,
        min(e.session_date) as session_date,
        min(e.event_timestamp) as session_start_ts,
        max(e.event_timestamp) as session_end_ts,
        round((max(e.event_timestamp) - min(e.event_timestamp)) / 1000000.0, 2) as session_duration_sec,
        sum(e.engagement_time_msec) as total_engagement_time_msec,
        max(e.session_engaged) = 1 as is_engaged_session,

        any_value(e.device_category) as device_category,
        any_value(e.device_os) as device_os,
        any_value(e.mobile_brand_name) as mobile_brand_name,
        any_value(e.browser) as browser,
        any_value(e.geo_country) as geo_country,
        any_value(e.geo_city) as geo_city,
        any_value(e.traffic_source) as traffic_source,
        any_value(e.traffic_medium) as traffic_medium,
        any_value(e.traffic_campaign) as traffic_campaign,

        count(*) as total_events,
        sum(case when e.event_name = 'page_view' then 1 else 0 end) as page_views,
        sum(case when e.event_name = 'view_item' then 1 else 0 end) as view_item_events,
        sum(case when e.event_name = 'add_to_cart' then 1 else 0 end) as add_to_cart_events,
        sum(case when e.event_name = 'begin_checkout' then 1 else 0 end) as begin_checkout_events,
        sum(case when e.event_name = 'purchase' then 1 else 0 end) as purchase_events,

        max(case when e.event_name = 'view_item' then 1 else 0 end) as has_view_item,
        max(case when e.event_name = 'add_to_cart' then 1 else 0 end) as has_add_to_cart,
        max(case when e.event_name = 'begin_checkout' then 1 else 0 end) as has_begin_checkout,
        max(case when e.event_name = 'purchase' then 1 else 0 end) as has_purchase,

        count(distinct case when e.event_name = 'purchase' then e.transaction_id end) as transaction_count,
        round(sum(case when e.event_name = 'purchase' then e.purchase_revenue else 0.0 end), 2) as purchase_revenue,
        sum(case when e.event_name = 'purchase' then e.total_item_quantity else 0 end) as items_purchased_qty
    from events as e
    group by
        e.user_session_key,
        e.user_pseudo_id,
        e.ga_session_id
)

select
    a.*,
    sp.landing_page,
    sp.exit_page,
    case
        when a.traffic_medium = 'cpc' then 'Paid Search'
        when a.traffic_medium = 'organic' then 'Organic Search'
        when a.traffic_medium = 'email' then 'Email'
        when a.traffic_medium = 'referral' then 'Referral'
        else 'Direct'
    end as channel_grouping
from aggregated as a
left join session_pages as sp
    on a.user_session_key = sp.user_session_key
