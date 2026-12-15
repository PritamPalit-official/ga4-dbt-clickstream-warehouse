-- Production BigQuery DDL & Transformation Reference
-- Target: Google BigQuery Standard SQL (GA4 BigQuery Export `analytics_<property_id>.events_*`)
-- Key optimizations:
--   1. Constant `_TABLE_SUFFIX BETWEEN '20201101' AND '20210131'` partition pruning
--   2. Scalar `UNNEST(event_params)` subqueries (zero row explosion)
--   3. `PARTITION BY session_date CLUSTER BY device_category, traffic_medium`
--   4. Item-level funnel unnest via `CROSS JOIN UNNEST(items)`

CREATE SCHEMA IF NOT EXISTS `ga4_warehouse`
OPTIONS (
  description = "Production GA4 nested clickstream & multi-touch funnel warehouse",
  location = "US"
);

-- 1. Session-Grain Fact Table (Partitioned & Clustered for BI & Incremental Merges)
CREATE OR REPLACE TABLE `ga4_warehouse.fct_ga4_sessions`
PARTITION BY session_date
CLUSTER BY device_category, traffic_medium
OPTIONS (
  description = "Session-grain GA4 funnel and attribution fact table",
  require_partition_filter = TRUE
) AS
WITH stg_events AS (
  SELECT
    PARSE_DATE('%Y%m%d', event_date) AS session_date,
    event_timestamp,
    event_name,
    user_pseudo_id,

    -- Scalar subquery unnesting avoids row multiplication across event_params
    (
      SELECT ep.value.int_value
      FROM UNNEST(event_params) AS ep
      WHERE ep.key = 'ga_session_id'
      LIMIT 1
    ) AS ga_session_id,
    (
      SELECT ep.value.string_value
      FROM UNNEST(event_params) AS ep
      WHERE ep.key = 'page_location'
      LIMIT 1
    ) AS page_location,
    COALESCE(
      (
        SELECT ep.value.int_value
        FROM UNNEST(event_params) AS ep
        WHERE ep.key = 'engagement_time_msec'
        LIMIT 1
      ),
      0
    ) AS engagement_time_msec,
    COALESCE(
      (
        SELECT ep.value.int_value
        FROM UNNEST(event_params) AS ep
        WHERE ep.key = 'session_engaged'
        LIMIT 1
      ),
      0
    ) AS session_engaged,

    device.category AS device_category,
    device.operating_system AS device_os,
    device.web_info.browser AS browser,
    geo.country AS geo_country,
    traffic_source.source AS traffic_source,
    traffic_source.medium AS traffic_medium,
    traffic_source.name AS traffic_campaign,
    ecommerce.transaction_id AS transaction_id,
    COALESCE(ecommerce.purchase_revenue, 0.0) AS purchase_revenue
  FROM `bigquery-public-data.ga4_obfuscated_sample_ecommerce.events_*`
  WHERE _TABLE_SUFFIX BETWEEN '20201101' AND '20210131'
),

session_agg AS (
  SELECT
    TO_HEX(MD5(CONCAT(user_pseudo_id, '-', CAST(ga_session_id AS STRING)))) AS user_session_key,
    user_pseudo_id,
    ga_session_id,
    MIN(session_date) AS session_date,
    MIN(event_timestamp) AS session_start_ts,
    MAX(event_timestamp) AS session_end_ts,
    ROUND((MAX(event_timestamp) - MIN(event_timestamp)) / 1000000.0, 2) AS session_duration_sec,
    SUM(engagement_time_msec) AS total_engagement_time_msec,
    MAX(session_engaged) = 1 AS is_engaged_session,

    ANY_VALUE(device_category) AS device_category,
    ANY_VALUE(device_os) AS device_os,
    ANY_VALUE(browser) AS browser,
    ANY_VALUE(geo_country) AS geo_country,
    ANY_VALUE(traffic_source) AS traffic_source,
    ANY_VALUE(traffic_medium) AS traffic_medium,
    ANY_VALUE(traffic_campaign) AS traffic_campaign,

    COUNT(*) AS total_events,
    COUNTIF(event_name = 'page_view') AS page_views,
    COUNTIF(event_name = 'view_item') AS view_item_events,
    COUNTIF(event_name = 'add_to_cart') AS add_to_cart_events,
    COUNTIF(event_name = 'begin_checkout') AS begin_checkout_events,
    COUNTIF(event_name = 'purchase') AS purchase_events,

    MAX(IF(event_name = 'view_item', 1, 0)) AS has_view_item,
    MAX(IF(event_name = 'add_to_cart', 1, 0)) AS has_add_to_cart,
    MAX(IF(event_name = 'begin_checkout', 1, 0)) AS has_begin_checkout,
    MAX(IF(event_name = 'purchase', 1, 0)) AS has_purchase,
    ROUND(SUM(IF(event_name = 'purchase', purchase_revenue, 0.0)), 2) AS purchase_revenue
  FROM stg_events
  WHERE ga_session_id IS NOT NULL
  GROUP BY user_pseudo_id, ga_session_id
)

SELECT
  *,
  CASE
    WHEN traffic_medium = 'cpc' THEN 'Paid Search'
    WHEN traffic_medium = 'organic' THEN 'Organic Search'
    WHEN traffic_medium = 'email' THEN 'Email'
    WHEN traffic_medium = 'referral' THEN 'Referral'
    ELSE 'Direct'
  END AS channel_grouping,
  CASE
    WHEN has_purchase = 1 THEN 'purchase'
    WHEN has_begin_checkout = 1 THEN 'begin_checkout'
    WHEN has_add_to_cart = 1 THEN 'add_to_cart'
    WHEN has_view_item = 1 THEN 'view_item'
    ELSE 'browse_only'
  END AS funnel_stage_reached
FROM session_agg;

-- 2. SKU-Level Item Funnel Table (Unnesting nested `items` array)
CREATE OR REPLACE TABLE `ga4_warehouse.fct_item_funnel`
CLUSTER BY item_category, item_id
AS
WITH unnested_items AS (
  SELECT
    TO_HEX(MD5(CONCAT(
      e.user_pseudo_id, '-',
      CAST((
        SELECT ep.value.int_value
        FROM UNNEST(e.event_params) AS ep
        WHERE ep.key = 'ga_session_id'
        LIMIT 1
      ) AS STRING)
    ))) AS user_session_key,
    e.event_name,
    e.device.category AS device_category,
    item.item_id,
    item.item_name,
    item.item_brand,
    item.item_category,
    item.price,
    item.quantity,
    COALESCE(item.item_revenue, 0.0) AS item_revenue
  FROM `bigquery-public-data.ga4_obfuscated_sample_ecommerce.events_*` AS e
  CROSS JOIN UNNEST(e.items) AS item
  WHERE
    e._TABLE_SUFFIX BETWEEN '20201101' AND '20210131'
    AND e.event_name IN ('view_item', 'add_to_cart', 'begin_checkout', 'purchase')
)

SELECT
  item_id,
  ANY_VALUE(item_name) AS item_name,
  ANY_VALUE(item_brand) AS item_brand,
  ANY_VALUE(item_category) AS item_category,
  ROUND(AVG(price), 2) AS unit_price,
  COUNT(DISTINCT IF(event_name = 'view_item', user_session_key, NULL)) AS view_sessions,
  COUNT(DISTINCT IF(event_name = 'add_to_cart', user_session_key, NULL)) AS add_to_cart_sessions,
  COUNT(DISTINCT IF(event_name = 'begin_checkout', user_session_key, NULL)) AS begin_checkout_sessions,
  COUNT(DISTINCT IF(event_name = 'purchase', user_session_key, NULL)) AS purchase_sessions,
  SUM(IF(event_name = 'purchase', quantity, 0)) AS units_purchased,
  ROUND(SUM(IF(event_name = 'purchase', item_revenue, 0.0)), 2) AS total_item_revenue
FROM unnested_items
GROUP BY item_id;
