-- Staging model: extracts nested GA4 event_params via scalar subquery unnesting
-- so that row grain remains strictly 1 row per raw event (zero row explosion).

with source_events as (
    select * from {{ source('raw_ga4', 'events') }}
),

staged as (
    select
        strptime(event_date, '%Y%m%d')::date as session_date,
        event_date as event_date_shard,
        event_timestamp,
        event_name,
        user_pseudo_id,

        -- Scalar subquery unnesting on nested event_params struct list
        (
            select ep.value.int_value
            from (select unnest(e.event_params) as ep)
            where ep.key = 'ga_session_id'
            limit 1
        ) as ga_session_id,
        (
            select ep.value.string_value
            from (select unnest(e.event_params) as ep)
            where ep.key = 'page_location'
            limit 1
        ) as page_location,
        coalesce(
            (
                select ep.value.int_value
                from (select unnest(e.event_params) as ep)
                where ep.key = 'engagement_time_msec'
                limit 1
            ),
            0
        ) as engagement_time_msec,
        coalesce(
            (
                select ep.value.int_value
                from (select unnest(e.event_params) as ep)
                where ep.key = 'session_engaged'
                limit 1
            ),
            0
        ) as session_engaged,

        -- Nested device, geo, traffic_source, and ecommerce structs
        e.device.category as device_category,
        e.device.operating_system as device_os,
        e.device.mobile_brand_name as mobile_brand_name,
        e.device.web_info.browser as browser,

        e.geo.country as geo_country,
        e.geo.region as geo_region,
        e.geo.city as geo_city,

        e.traffic_source.source as traffic_source,
        e.traffic_source.medium as traffic_medium,
        e.traffic_source.name as traffic_campaign,

        e.ecommerce.transaction_id as transaction_id,
        coalesce(e.ecommerce.purchase_revenue, 0.0)::double as purchase_revenue,
        coalesce(e.ecommerce.total_item_quantity, 0)::bigint as total_item_quantity,
        coalesce(e.ecommerce.unique_items, 0)::bigint as unique_items,

        -- Retain nested items array for downstream item-level unnesting
        e.items as items
    from source_events as e
)

select
    md5(user_pseudo_id || '-' || coalesce(cast(ga_session_id as varchar), '0')) as user_session_key,
    *
from staged
where ga_session_id is not null
