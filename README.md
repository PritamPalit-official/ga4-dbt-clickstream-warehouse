# GA4 Nested Clickstream & Multi-Touch Funnel Warehouse (`dbt` + DuckDB / BigQuery)

[![CI](https://github.com/PritamPalit-official/ga4-dbt-clickstream-warehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/PritamPalit-official/ga4-dbt-clickstream-warehouse/actions/workflows/ci.yml)
![dbt build](https://img.shields.io/badge/dbt%20build-5%2F5%20models%20%7C%2016%2F16%20tests-059669)
![pytest coverage](https://img.shields.io/badge/pytest-16%20passed%20%7C%20cov%2095%25-2563EB)
![Lint & Security](https://img.shields.io/badge/lint%20%26%20sec-ruff%20%2B%20sqlfluff%20%2B%20bandit-0D9488)
![Governance](https://img.shields.io/badge/governance-HEALTHY%20(PSI%20%3C%200.01)-16A34A)
![API & Container](https://img.shields.io/badge/FastAPI%20%2B%20Docker-ready-0284C7)

**Live Streamlit Cockpit:** [https://ga4-dbt-clickstream-warehouse-o7gerpcu53kspldqwbgble.streamlit.app/](https://ga4-dbt-clickstream-warehouse-o7gerpcu53kspldqwbgble.streamlit.app/)  
**Live Tableau Public Dashboard:** [https://public.tableau.com/app/profile/pritam.palit/viz/ga4_clickstream_cockpit/GA4ClickstreamFunnelWarehouse](https://public.tableau.com/app/profile/pritam.palit/viz/ga4_clickstream_cockpit/GA4ClickstreamFunnelWarehouse)  
**Live Analytics Portal (GitHub Pages):** [https://pritampalit-official.github.io/ga4-dbt-clickstream-warehouse/](https://pritampalit-official.github.io/ga4-dbt-clickstream-warehouse/)  
**Live Interactive `dbt Docs` & Lineage DAG:** [https://pritampalit-official.github.io/ga4-dbt-clickstream-warehouse/dbt_docs.html](https://pritampalit-official.github.io/ga4-dbt-clickstream-warehouse/dbt_docs.html)

An end-to-end Analytics Engineering warehouse & microservice transforming raw, deeply nested **Google Analytics 4 (GA4)** clickstream events (`event_params`, `device`, `geo`, `traffic_source`, `ecommerce`, and `items` arrays) into session-grain and SKU-level funnel marts using **`dbt-core` + `dbt-duckdb`** locally and **BigQuery Standard SQL** in production.

![GA4 Clickstream Warehouse Walkthrough](images/demo.gif)

---

## Architecture & Data Lineage

```text
data/raw/events_YYYYMMDD.parquet (90 daily shards, 60,000 nested GA4 events)
   │   OR   BigQuery GA4 JSONL Exports (--source jsonl via ga4kit.ingest)
   ▼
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
   ├──► Singular Test: tests/reconcile_session_item_revenue.sql
   │       Asserts |fct_ga4_sessions.purchase_revenue - SUM(items.item_revenue)| <= $0.01 per session
   │
   └──► Production Consumers:
           ├── FastAPI Microservice (api.py + Dockerfile) -> /health, /metrics, /funnel/summary, /cohort/retention, /monitoring/drift
           ├── Streamlit Warehouse Explorer (app.py)      -> Interactive filters + Parquet/JSONL toggle & uploader
           └── GitHub Pages Portal (site/index.html)      -> Executive metrics + static dbt Docs DAG (site/dbt_docs.html)
```

Production BigQuery DDL & transformation SQL lives in [`sql/bigquery_ga4_production.sql`](sql/bigquery_ga4_production.sql), featuring constant `_TABLE_SUFFIX BETWEEN '20201101' AND '20210131'` partition pruning, scalar `UNNEST(event_params)` subqueries, and `PARTITION BY session_date CLUSTER BY device_category, traffic_medium`. Design trade-offs are documented in [`docs/ADR.md`](docs/ADR.md).

---

## Verified Warehouse Metrics (`assets/readout_snapshot.json`)

### Pipeline & Governance Verification
- **Raw Dataset**: `60,000` nested GA4 events across `90` daily Parquet shards (`2020-11-01` to `2021-01-29`, `2,934,290` bytes)
- **`dbt build`**: `5/5` models succeeded, **`16/16` dbt tests passed** (`0` failures), including `unique`, `not_null`, `accepted_values`, and custom singular revenue reconciliation
- **Zero Row Explosion**: `60,000` staged rows in `stg_ga4_events` == `60,000` raw events in `raw_ga4.events`
- **Revenue Reconciliation**: `$161,047.69` session revenue vs `$161,047.69` unnested `items.item_revenue` (`max_session_diff_usd = $0.00`)
- **`pytest -v --cov=ga4kit --cov-report=term-missing`**: `15 passed` (`95%` total `ga4kit` coverage; `98%` `ga4kit/benchmark.py`, `86%` `ga4kit/ingest.py`, `97%` `ga4kit/monitoring.py`, `95%` `ga4kit/pipeline.py`, `98%` `ga4kit/simulator.py`)
- **Static Quality & Security Gates**: `ruff check .` (`0` errors), `sqlfluff lint sql/bigquery_ga4_production.sql` (`0` violations), and `bandit -r ga4kit api.py scripts` (`0` issues)

### Production Governance, PSI Drift & Freshness Monitoring

![Production Governance & Drift Monitor](images/drift_and_freshness_monitor.png)

- **Overall Governance Status**: `HEALTHY` (Baseline `2020-11-17 to 2021-01-15` vs Recent `2021-01-16 to 2021-01-29`)
- **Source Freshness SLA**: `PASS` (`0` days lag vs watermark `2021-01-29`, SLA max `2` days, `90/90` contiguous shards, `0` missing shard days, `551` events in latest shard)
- **Daily Checkout CVR Control Band**: Baseline mean `57.04%` (std `8.96%`, 2-sigma band `39.12%–74.95%`); latest (`2021-01-29`) `58.82%` (`Z = +0.20`), max recent 14d `|Z| = 1.72`, `0` anomaly days (`|Z| > 3.0`), Status `Normal`

| Monitored Dimension | Baseline Window (60d) | Recent Window (14d) | PSI Score | Threshold (`< 0.10` Stable) | Status |
| --- | ---: | ---: | ---: | ---: | --- |
| **`device_category`** | 10,595 sessions | 2,371 sessions | **0.0011** (`0.001055`) | `< 0.10` | **Stable** |
| **`traffic_medium`** | 10,595 sessions | 2,371 sessions | **0.0023** (`0.002315`) | `< 0.10` | **Stable** |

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

### SKU-Level Funnel, Partition Pruning & DuckDB Scale Benchmark

![SKU Funnel and Partition Pruning Benchmark](images/sku_funnel_pruning_benchmark.png)

| Scan Strategy | Shards Scanned | Rows Scanned | Parquet Bytes Scanned | Savings |
| --- | ---: | ---: | ---: | --- |
| **Full-Table Scan (90 Days)** | 90 | 60,000 | 2,934,290 B | Baseline |
| **Pruned Incremental (7 Days)** | 7 | 4,517 | 223,684 B | **-92.38% bytes (2,710,606 B saved)** |

#### DuckDB Scalar-UNNEST Sessionization Throughput (`ga4kit/benchmark.py`)

| Workload / Event Scale | Sessions Produced | Median Latency | Throughput |
| --- | ---: | ---: | ---: |
| **10,000 events** (in-memory) | 2,578 | 83.02 ms | **120,453 events/sec** |
| **60,000 events** (live warehouse) | 15,686 | 264.96 ms | **226,449 events/sec** |
| **60,000 events** (in-memory) | 15,571 | 274.35 ms | **218,699 events/sec** |
| **120,000 events** (in-memory) | 31,109 | 507.82 ms | **236,304 events/sec** |

---

## FastAPI Microservice & Docker Quickstart

`api.py` exposes live DuckDB marts, user cohort retention, PSI drift governance, and structured JSON request telemetry (`X-Request-ID`, `X-Response-Time-Ms`, and `p50`/`p95`/`p99` latencies):

| Endpoint | Method | Purpose |
| --- | --- | --- |
| `/health` | `GET` | Service readiness, DuckDB mart check, and governance status |
| `/metrics` | `GET` | HTTP request counts, status breakdown, `p50`/`p95`/`p99` latency, and pipeline KPIs |
| `/funnel/summary` | `GET` | Filterable (`device_category`, `channel_grouping`) funnel, channels, and top SKUs |
| `/cohort/retention` | `GET` | Weekly acquisition cohort retention matrix (`max_weeks`) and repeat-user rate |
| `/monitoring/drift` | `GET` | PSI drift scores, freshness SLA, and daily checkout CVR Z-score monitor |

```bash
# Run FastAPI locally
uvicorn api:app --host 127.0.0.1 --port 8000

# Or build & run the self-contained container
docker build -t ga4-warehouse-api:latest .
docker run --rm -p 8000:8000 ga4-warehouse-api:latest
curl http://127.0.0.1:8000/health
curl "http://127.0.0.1:8000/funnel/summary?device_category=mobile"
curl "http://127.0.0.1:8000/cohort/retention?max_weeks=6"
```

---

## Real-Data BigQuery GA4 JSONL Adapter

`ga4kit/ingest.py` normalizes nested BigQuery GA4 JSONL exports (`event_params` repeated `{key, value}`, string-encoded `int_value` / `event_timestamp`, `purchase_revenue_in_usd`, `items`, `device`, `geo`, `traffic_source`) into the warehouse Arrow/DuckDB schema:

```bash
# Run pipeline directly against a BigQuery GA4 JSONL export file
python -m ga4kit.pipeline --source jsonl --jsonl-path data/fixtures/ga4_bigquery_sample.jsonl --db-path data/ga4_jsonl_preview.duckdb
```

The Streamlit UI (`app.py`) also includes a sidebar **Active Data Source** toggle and **Tab 6: BigQuery JSONL Upload & Scale** to upload `.jsonl` files or test the built-in BigQuery fixture interactively.

---

## Repository Structure

```text
├── api.py                              # FastAPI microservice + JSON telemetry + OpenAPI metadata
├── app.py                              # Interactive Streamlit BI, PSI drift & JSONL upload explorer
├── Dockerfile                          # Production container image for FastAPI warehouse API
├── .dockerignore
├── ga4kit/
│   ├── simulator.py                    # Deterministic 60k-event nested GA4 generator & auto-loader
│   ├── ingest.py                       # BigQuery GA4 JSONL adapter & Arrow/DuckDB normalizer
│   ├── monitoring.py                   # Pydantic-validated PSI drift, freshness SLA & CVR Z-score monitor
│   ├── benchmark.py                    # DuckDB scalar-UNNEST scale benchmark & demo.gif generator
│   └── pipeline.py                     # End-to-end orchestrator (--source auto|parquet|jsonl|synthetic)
├── scripts/
│   └── build_pages.py                  # Generates site/index.html, site/dbt_docs.html & site/openapi.json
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
├── data/fixtures/
│   └── ga4_bigquery_sample.jsonl       # Valid nested BigQuery-schema GA4 JSONL sample fixture
├── sql/bigquery_ga4_production.sql     # Production BigQuery DDL & partition-pruned queries
├── docs/
│   ├── ADR.md                          # Architecture Decision Records (_TABLE_SUFFIX, scalar UNNEST, merge)
│   └── bi_guide.md                     # Looker Studio & Power BI modeling & DAX guide
├── pyproject.toml                      # Ruff & pytest-cov configuration
├── .sqlfluff                           # SQLFluff linting configuration (DuckDB + BigQuery override)
├── assets/readout_snapshot.json        # Verified metrics, scale benchmark & drift governance snapshot
├── images/                             # Generated PNG charts + animated walkthrough images/demo.gif
└── tests/
    ├── test_ga4_dbt_warehouse.py       # Warehouse, dbt, PSI, freshness & monitoring tests
    └── test_level10_features.py        # JSONL adapter, FastAPI TestClient, benchmark, GIF & Pages tests
```

---

## Quickstart

```bash
# 1. Create Python 3.11 virtual environment and install dependencies
py -3.11 -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt

# 2. Run GA4 clickstream ingestion, dbt build, drift monitoring, scale benchmark, BI exports, charts & demo.gif
python -m ga4kit.pipeline

# 3. Build static GitHub Pages portal + static dbt Docs
python scripts/build_pages.py

# 4. Run code quality, SQL linting & security gates
ruff check .
sqlfluff lint sql/bigquery_ga4_production.sql
bandit -r ga4kit api.py scripts

# 5. Verify all dbt, warehouse, FastAPI, JSONL & benchmark tests with coverage
pytest -v --cov=ga4kit --cov-report=term-missing

# 6. Launch interactive Streamlit warehouse explorer & PSI drift monitor
streamlit run app.py
```

For Looker Studio and Power BI integration instructions (including DAX measures and BigQuery `@DS_START_DATE`/`@DS_END_DATE` partition filtering), see [`docs/bi_guide.md`](docs/bi_guide.md).
