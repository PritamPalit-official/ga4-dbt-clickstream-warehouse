# Architecture Decision Record (ADR): GA4 Clickstream Warehouse

**Status:** Accepted
**Scope:** `ga4-dbt-clickstream-warehouse` (DuckDB local warehouse + BigQuery production DDL)

---

## ADR-001: Constant `_TABLE_SUFFIX` Partition Pruning on Sharded GA4 Events

### Context
Google Analytics 4 exports daily event tables as date-sharded tables (`events_YYYYMMDD`, e.g., `events_20201101` .. `events_20210129`). Scanning the wildcard `events_*` without static partition boundaries forces BigQuery (and multi-file Parquet engines) to open every historical shard.

### Decision
- Enforce constant literal `_TABLE_SUFFIX BETWEEN '20201101' AND '20210131'` filters in BigQuery (`sql/bigquery_ga4_production.sql`) and explicit 7-day rolling shard globs (`events_YYYYMMDD.parquet`) in incremental DuckDB runs.
- Materialize `fct_ga4_sessions` with `PARTITION BY session_date`, `CLUSTER BY device_category, traffic_medium`, and `require_partition_filter = TRUE` in BigQuery so BI tools (Looker Studio / Power BI) cannot issue unpartitioned full-table scans.

### Consequences
- **Positive:** Verified **92.38% Parquet bytes reduction** (2,934,290 B full 90-day scan vs 223,684 B 7-day pruned scan) and **~3.9x–4x latency speedup** locally, with proportional slot/byte savings in BigQuery.
- **Trade-off:** Backfills or late-arriving shards require a rolling lookback window (implemented via a 3-day lookback in `fct_ga4_sessions.sql`) rather than single-day `= CURRENT_DATE()` filters.

---

## ADR-002: Scalar Subquery `UNNEST(event_params)` to Prevent Fan-Out / Row Explosion

### Context
Every GA4 event row stores `event_params` as a nested `ARRAY<STRUCT<key, value>>` (typically 4–15 keys per event). Using `CROSS JOIN UNNEST(event_params)` at the staging layer multiplies row counts by the number of parameters per event, inflating event counts, distorting session engagement sums, and risking double-counted purchase revenue.

### Decision
- Extract `ga_session_id`, `page_location`, `engagement_time_msec`, and `session_engaged` in `stg_ga4_events.sql` (and `sql/bigquery_ga4_production.sql`) via **correlated scalar subqueries**:
  ```sql
  (
      select ep.value.int_value
      from (select unnest(e.event_params) as ep)
      where ep.key = 'ga_session_id'
      limit 1
  ) as ga_session_id
  ```
- Isolate `UNNEST(items)` strictly into a dedicated branch (`int_ga4_item_events.sql` -> `fct_item_funnel.sql`) and enforce a dbt singular test (`dbt_project/tests/reconcile_session_item_revenue.sql`) asserting `|fct_ga4_sessions.purchase_revenue - SUM(items.item_revenue)| <= $0.01` per session.

### Consequences
- **Positive:** Strictly preserves 1:1 raw-to-staged grain (`60,000 == 60,000` rows, zero row explosion) and `$0.00` maximum per-session revenue reconciliation difference (`$161,047.69 == $161,047.69`).
- **Trade-off:** Requires one scalar subquery per extracted parameter key; if >15 keys are needed later, a single `LEFT JOIN` aggregated by `(event_id)` or `MAP_FROM_ENTRIES` CTE can replace multiple scalar subqueries without reintroducing row multiplication.

---

## ADR-003: Incremental `unique_key` `delete+insert` Merge Trade-Offs

### Context
Rebuilding `fct_ga4_sessions` from scratch (`table` materialization) on every scheduled run rescans the entire clickstream history as daily shards accumulate.

### Decision
- Materialize `fct_ga4_sessions` as `incremental` with `unique_key = 'user_session_key'`, `incremental_strategy = 'delete+insert'`, and a **3-day lookback predicate** on `session_date >= max(session_date) - interval '3 days'`.
- Verify idempotency in CI (`tests/test_ga4_dbt_warehouse.py::test_real_dbt_build_and_incremental_idempotency`) by running `dbt run --select fct_ga4_sessions` twice consecutively and asserting unchanged row counts and `COUNT(DISTINCT user_session_key) == COUNT(*)`.

### Consequences
- **Positive:** Handles sessions that span midnight UTC or receive late-arriving shards within a 3-day window while keeping incremental runs idempotent and bounded.
- **Trade-off:** `delete+insert` deletes and re-inserts all matching `user_session_key` rows in the 3-day window on every run (slightly higher write amplification than `append`, but avoids duplicate session keys and supports BigQuery `MERGE` semantics cleanly). Any schema change to `fct_ga4_sessions` requires `dbt build --full-refresh`.
