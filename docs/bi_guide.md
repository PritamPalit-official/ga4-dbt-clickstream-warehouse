# BI Build Guide: Looker Studio & Power BI

This guide describes how to connect **Looker Studio** (for production BigQuery) or **Power BI Desktop** (for local CSV exports in `data/export/` or DuckDB ODBC) to the GA4 Clickstream & Multi-Touch Funnel Warehouse.

---

## 1. Data Model & Exported Tables

The pipeline exports four clean BI-ready tables into `data/export/`:

| File | Grain | Primary Key / Dimensions | Core Measures |
| --- | --- | --- | --- |
| `fct_ga4_sessions.csv` | 1 row per GA4 session | `user_session_key`, `session_date`, `device_category`, `channel_grouping`, `funnel_stage_reached` | `total_events`, `total_engagement_time_msec`, `has_view_item`, `has_add_to_cart`, `has_begin_checkout`, `has_purchase`, `purchase_revenue` |
| `fct_item_funnel.csv` | 1 row per product SKU | `item_id`, `item_name`, `item_brand`, `item_category` | `view_sessions`, `add_to_cart_sessions`, `begin_checkout_sessions`, `purchase_sessions`, `units_purchased`, `total_item_revenue` |
| `channel_device_summary.csv` | Channel x Device | `channel_grouping`, `device_category` | `sessions`, `session_conversion_pct`, `checkout_completion_pct`, `total_revenue`, `avg_order_value` |
| `daily_funnel_kpis.csv` | Date x Device | `session_date`, `device_category` | `sessions`, `events`, `view_item_sessions`, `add_to_cart_sessions`, `begin_checkout_sessions`, `purchase_sessions`, `purchase_revenue` |

---

## 2. Power BI Desktop Setup (CSV Exports or DuckDB)

1. Open **Power BI Desktop** -> **Get Data** -> **Text/CSV** and load `fct_ga4_sessions.csv` and `fct_item_funnel.csv` (or `daily_funnel_kpis.csv`).
2. Create a **Date** dimension table in Power Query or DAX (`CALENDAR(MIN(fct_ga4_sessions[session_date]), MAX(fct_ga4_sessions[session_date]))`) and link `Date[Date] -> fct_ga4_sessions[session_date]` (1:Many).
3. Add the following **DAX Measures** on `fct_ga4_sessions`:

```dax
Total Sessions = COUNTROWS(fct_ga4_sessions)

View Item Sessions = SUM(fct_ga4_sessions[has_view_item])
Add to Cart Sessions = SUM(fct_ga4_sessions[has_add_to_cart])
Begin Checkout Sessions = SUM(fct_ga4_sessions[has_begin_checkout])
Purchase Sessions = SUM(fct_ga4_sessions[has_purchase])

Session Conversion Rate % =
DIVIDE([Purchase Sessions], [Total Sessions], 0)

Checkout Completion Rate % =
DIVIDE([Purchase Sessions], [Begin Checkout Sessions], 0)

Mobile Checkout Friction Gap (pp) =
VAR DesktopRate = CALCULATE([Checkout Completion Rate %], fct_ga4_sessions[device_category] = "desktop")
VAR MobileRate = CALCULATE([Checkout Completion Rate %], fct_ga4_sessions[device_category] = "mobile")
RETURN (DesktopRate - MobileRate) * 100

Total Revenue = SUM(fct_ga4_sessions[purchase_revenue])
Average Order Value = DIVIDE([Total Revenue], [Purchase Sessions], 0)
```

4. Recommended Power BI Report Pages:
   - **Page 1 — Executive Funnel & Mobile Friction**: Top KPI cards (`Total Sessions`, `Session Conversion Rate %`, `Total Revenue`, `Mobile Checkout Friction Gap`), Funnel visual by `device_category`, and Matrix comparing `Checkout Completion Rate %` across `desktop`, `mobile`, and `tablet`.
   - **Page 2 — Channel & SKU Merchandising**: Clustered bar chart of `Total Revenue` by `channel_grouping`, plus a SKU table from `fct_item_funnel` sorted by `total_item_revenue` with conditional formatting on `checkout_to_purchase_pct`.

---

## 3. Looker Studio Setup (Production BigQuery)

1. Run `sql/bigquery_ga4_production.sql` in BigQuery to materialize `ga4_warehouse.fct_ga4_sessions` (`PARTITION BY session_date CLUSTER BY device_category, traffic_medium`, with `require_partition_filter = TRUE`) and `ga4_warehouse.fct_item_funnel`.
2. In **Looker Studio**, choose **Add Data -> BigQuery -> Custom Query** (recommended when `require_partition_filter = TRUE`):
   ```sql
   SELECT *
   FROM `ga4_warehouse.fct_ga4_sessions`
   WHERE session_date BETWEEN PARSE_DATE('%Y%m%d', @DS_START_DATE)
                          AND PARSE_DATE('%Y%m%d', @DS_END_DATE)
   ```
   Enable **Date Range Parameters** (`@DS_START_DATE`, `@DS_END_DATE`) so every Looker Studio filter automatically prunes BigQuery partitions and minimizes bytes billed.
3. Add Looker Studio Calculated Fields:
   - **Checkout Completion Rate**: `SUM(has_purchase) / SUM(has_begin_checkout)`
   - **Overall Conversion Rate**: `SUM(has_purchase) / COUNT(user_session_key)`
   - **Average Order Value**: `SUM(purchase_revenue) / SUM(has_purchase)`
