# GA4 Nested Clickstream & Multi-Touch Funnel Warehouse (`dbt` + DuckDB / BigQuery)

[![CI](https://github.com/PritamPalit-official/ga4-dbt-clickstream-warehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/PritamPalit-official/ga4-dbt-clickstream-warehouse/actions/workflows/ci.yml)

An end-to-end Analytics Engineering warehouse transforming raw, deeply nested **Google Analytics 4 (GA4)** clickstream events (`event_params`, `device`, `geo`, `traffic_source`, `ecommerce`, and `items` arrays) into session-grain and SKU-level funnel marts using **`dbt-core` + `dbt-duckdb`** locally and **BigQuery Standard SQL** in production.

---

## Architecture & Data Lineage

```text
data/raw/events_YYYYMMDD.parquet (90 daily shards, 60,000 nested GA4 events)
   │
   ▼  ga4kit.simulator (auto-loads existing JSON/Parquet or generates deterministic seed=42 shards)
raw_ga4.events  (DuckDB table with LIST<STRUCT> event_params & items)
   │
   ├──► stg_ga4_events (view)         ── Scalar subquery UNNEST(event_params) -> 60,000 rows (zero row explosion)
   │       │
   │       ├──► int_ga4_sessions (view)      ── Session grain rollup + channel grouping + landing/exit pages
   │       │       │
   │       │       └──► fct_ga4_sessions (incremental, unique_key='user_session_key')
   │       │
   │       └──► int_ga4_item_events (view)   ── UNNEST(items) for view_item, add_to_cart, begin_checkout, purchase
   │               │
   │               └──► fct_item_funnel (table)  ── SKU-level funnel & device checkout conversion rates
   │
   └──► Singular Test: tests/reconcile_session_item_revenue.sql
           Asserts |fct_ga4_sessions.purchase_revenue - SUM(items.item_revenue)| <= $0.01 per session
```

Production BigQuery DDL & transformation SQL lives in [`sql/bigquery_ga4_production.sql`](sql/bigquery_ga4_production.sql), featuring constant `_TABLE_SUFFIX BETWEEN '20201101' AND '20210131'` partition pruning, scalar `UNNEST(event_params)` subqueries, and `PARTITION BY session_date CLUSTER BY device_category, traffic_medium`.

---

## Verified Warehouse Metrics (`assets/readout_snapshot.json`)

### Pipeline & Governance Verification
- **Raw Dataset**: `60,000` nested GA4 events across `90` daily Parquet shards (`2020-11-01` to `2021-01-29`, `2,934,290` bytes)
- **`dbt build`**: `5/5` models succeeded, **`16/16` dbt tests passed** (`0` failures), including `unique`, `not_null`, `accepted_values`, and custom singular revenue reconciliation
- **Zero Row Explosion**: `60,000` staged rows in `stg_ga4_events` == `60,000` raw events in `raw_ga4.events`
- **Revenue Reconciliation**: `$161,047.69` session revenue vs `$161,047.69` unnested `items.item_revenue` (`max_session_diff_usd = $0.00`)
- **`pytest -v`**: `5 passed` (raw schema, real `dbt build` + incremental idempotency, revenue reconciliation, device friction, exports & BigQuery SQL)

### E-Commerce Funnel & Mobile Checkout Drop-off

![GA4 Funnel and Mobile Checkout Friction](images/funnel_device_dropoff.png)

| Device Category | Sessions | View Item | Add to Cart | Begin Checkout | Purchase | Checkout -> Purchase | Overall CVR | Revenue (USD) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **Desktop** | 8,052 | 5,843 | 2,840 | 1,941 | 1,313 | **67.65%** | 16.31% | $138,149.36 |
| **Mobile** | 6,673 | 3,982 | 1,377 | 598 | 166 | **27.76%** | 2.49% | $17,242.35 |
| **Tablet** | 961 | 634 | 250 | 141 | 68 | **48.23%** | 7.08% | $5,655.98 |
| **Total** | **15,686** | **10,459** | **4,467** | **2,680** | **1,547** | **57.72%** | **9.86%** | **$161,047.69** |

- **Key Finding**: Mobile drives `42.5%` of total sessions (`6,673 / 15,686`) but suffers a **39.89 percentage-point checkout completion gap** compared to desktop (`27.76%` vs `67.65%`).

### Multi-Touch Acquisition Channel Attribution

![Channel Revenue Attribution](images/channel_revenue_attribution.png)

| Channel Grouping | Sessions | Purchases | Overall CVR | Average Order Value | Total Revenue (USD) |
| --- | ---: | ---: | ---: | ---: | ---: |
| **Organic Search** | 5,339 | 493 | 9.23% | $106.38 | $52,446.01 |
| **Paid Search** | 3,880 | 423 | 10.90% | $101.91 | $43,109.61 |
| **Email** | 1,980 | 345 | 17.42% | $102.72 | $35,439.30 |
| **Direct** | 2,930 | 203 | 6.93% | $109.40 | $22,207.33 |
| **Referral** | 1,557 | 83 | 5.33% | $94.52 | $7,845.44 |

### SKU-Level Funnel & Incremental Partition Pruning Benchmark

![SKU Funnel and Partition Pruning Benchmark](images/sku_funnel_pruning_benchmark.png)

| Scan Strategy | Shards Scanned | Rows Scanned | Parquet Bytes Scanned | Median Latency |
| --- | ---: | ---: | ---: | ---: |
| **Full-Table Scan (90 Days)** | 90 | 60,000 | 2,934,290 B | 33.20 ms |
| **Pruned Incremental (7 Days)** | 7 | 4,517 | 223,684 B | 8.47 ms |
| **Savings** | **-83 shards** | **-92.47% rows** | **-92.38% bytes (2,710,606 B saved)** | **3.92x faster** |

---

## Repository Structure

```text
├── app.py                              # Interactive Streamlit BI & warehouse governance app
├── ga4kit/
│   ├── simulator.py                    # Deterministic 60k-event nested GA4 generator & auto-loader
│   └── pipeline.py                     # End-to-end orchestrator (load -> dbt build -> benchmark -> BI/charts)
├── dbt_project/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   ├── models/
│   │   ├── staging/
│   │   │   ├── sources.yml
│   │   │   └── stg_ga4_events.sql      # Scalar subquery UNNEST(event_params)
│   │   ├── intermediate/
│   │   │   ├── int_ga4_sessions.sql
│   │   │   └── int_ga4_item_events.sql # UNNEST(items) array
│   │   └── marts/
│   │       ├── fct_ga4_sessions.sql    # Incremental materialization (unique_key='user_session_key')
│   │       ├── fct_item_funnel.sql     # SKU-level funnel mart
│   │       └── schema.yml              # unique, not_null, accepted_values tests
│   └── tests/
│       └── reconcile_session_item_revenue.sql
├── sql/bigquery_ga4_production.sql     # Production BigQuery DDL & partition-pruned queries
├── docs/bi_guide.md                    # Looker Studio & Power BI modeling & DAX guide
├── assets/readout_snapshot.json        # Verified metrics snapshot
├── images/                             # Generated PNG charts
└── tests/test_ga4_dbt_warehouse.py     # Pytest suite
```

---

## Quickstart

```bash
# 1. Create Python 3.11 virtual environment and install dependencies
py -3.11 -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt

# 2. Run GA4 clickstream ingestion, dbt build, pruning benchmark, BI exports & charts
python -m ga4kit.pipeline

# 3. Verify all dbt & warehouse tests
pytest -v

# 4. Launch interactive Streamlit warehouse explorer
streamlit run app.py
```

For Looker Studio and Power BI integration instructions (including DAX measures and BigQuery `@DS_START_DATE`/`@DS_END_DATE` partition filtering), see [`docs/bi_guide.md`](docs/bi_guide.md).
