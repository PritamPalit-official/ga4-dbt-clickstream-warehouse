-- Singular dbt test: verifies that session-level purchase_revenue in fct_ga4_sessions
-- reconciles within +/- 0.01 against unnested items.item_revenue for every purchasing session.
-- Returns rows only when a discrepancy > 0.01 exists (0 rows = PASS).

with session_rev as (
    select
        user_session_key,
        round(coalesce(purchase_revenue, 0.0), 2) as session_purchase_revenue
    from {{ ref('fct_ga4_sessions') }}
    where has_purchase = 1 or purchase_revenue > 0
),

item_rev as (
    select
        user_session_key,
        round(sum(coalesce(item_revenue, 0.0)), 2) as unnested_item_revenue
    from {{ ref('int_ga4_item_events') }}
    where event_name = 'purchase'
    group by user_session_key
),

reconciled as (
    select
        coalesce(s.user_session_key, i.user_session_key) as user_session_key,
        coalesce(s.session_purchase_revenue, 0.0) as session_purchase_revenue,
        coalesce(i.unnested_item_revenue, 0.0) as unnested_item_revenue,
        abs(coalesce(s.session_purchase_revenue, 0.0) - coalesce(i.unnested_item_revenue, 0.0)) as abs_diff
    from session_rev as s
    full outer join item_rev as i
        on s.user_session_key = i.user_session_key
)

select *
from reconciled
where abs_diff > 0.01
