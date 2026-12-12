"""End-to-end test suite for GA4 Nested Clickstream & Multi-Touch Funnel Warehouse."""

from __future__ import annotations

import json
from pathlib import Path

import duckdb
import pytest

from ga4kit.pipeline import (
    ASSETS_DIR,
    DATA_EXPORT_DIR,
    DATA_RAW_DIR,
    DB_PATH,
    DBT_DIR,
    IMAGES_DIR,
    PROJECT_ROOT,
    run_dbt_build,
    run_pipeline,
)


@pytest.fixture(scope="module")
def warehouse_snapshot() -> dict:
    """Run the full pipeline once for the module if not already materialized, then return snapshot."""
    snapshot_file = ASSETS_DIR / "readout_snapshot.json"
    if not DB_PATH.exists() or not snapshot_file.exists():
        return run_pipeline()
    return json.loads(snapshot_file.read_text(encoding="utf-8"))


def test_raw_shards_and_nested_schema(warehouse_snapshot: dict) -> None:
    """Verify 60,000 raw events across 90 daily shards with genuine nested DuckDB types."""
    shards = sorted(DATA_RAW_DIR.glob("events_*.parquet"))
    assert len(shards) == 90
    assert warehouse_snapshot["raw_data"]["raw_event_count"] == 60_000
    assert warehouse_snapshot["raw_data"]["shard_count"] == 90

    con = duckdb.connect(str(DB_PATH), read_only=True)
    try:
        cols = dict(
            con.execute(
                """
                SELECT column_name, data_type
                FROM information_schema.columns
                WHERE table_schema = 'raw_ga4' AND table_name = 'events'
                """
            ).fetchall()
        )
    finally:
        con.close()

    assert "STRUCT" in cols["event_params"] and "[]" in cols["event_params"]
    assert "STRUCT" in cols["items"] and "[]" in cols["items"]
    assert "STRUCT" in cols["device"]
    assert "STRUCT" in cols["ecommerce"]


def test_real_dbt_build_and_incremental_idempotency(warehouse_snapshot: dict) -> None:
    """Execute real dbt build + incremental re-run and confirm 100% tests pass with no duplicates."""
    summary = run_dbt_build(dbt_dir=DBT_DIR, db_path=DB_PATH, command="build")
    assert summary["models_run"] == 5
    assert summary["models_passed"] == 5
    assert summary["tests_run"] >= 14
    assert summary["tests_failed"] == 0
    assert summary["tests_passed"] == summary["tests_run"]

    con = duckdb.connect(str(DB_PATH), read_only=True)
    try:
        count_before = int(con.execute("SELECT COUNT(*) FROM main_marts.fct_ga4_sessions").fetchone()[0])
    finally:
        con.close()

    # Run incremental model a second time to verify unique_key delete+insert idempotency
    inc_summary = run_dbt_build(dbt_dir=DBT_DIR, db_path=DB_PATH, select="fct_ga4_sessions", command="run")
    assert inc_summary["models_passed"] == 1

    con = duckdb.connect(str(DB_PATH), read_only=True)
    try:
        count_after = int(con.execute("SELECT COUNT(*) FROM main_marts.fct_ga4_sessions").fetchone()[0])
        distinct_keys = int(
            con.execute("SELECT COUNT(DISTINCT user_session_key) FROM main_marts.fct_ga4_sessions").fetchone()[0]
        )
    finally:
        con.close()

    assert count_after == count_before
    assert distinct_keys == count_after


def test_zero_row_explosion_and_revenue_reconciliation(warehouse_snapshot: dict) -> None:
    """Confirm scalar unnesting avoided row explosion and session revenue reconciles within +-0.01."""
    con = duckdb.connect(str(DB_PATH), read_only=True)
    try:
        raw_cnt = int(con.execute("SELECT COUNT(*) FROM raw_ga4.events").fetchone()[0])
        stg_cnt = int(con.execute("SELECT COUNT(*) FROM main_staging.stg_ga4_events").fetchone()[0])
        mismatches = int(
            con.execute(
                """
                WITH s AS (
                    SELECT user_session_key, ROUND(purchase_revenue, 2) AS s_rev
                    FROM main_marts.fct_ga4_sessions
                    WHERE has_purchase = 1 OR purchase_revenue > 0
                ),
                i AS (
                    SELECT user_session_key, ROUND(SUM(item_revenue), 2) AS i_rev
                    FROM main_intermediate.int_ga4_item_events
                    WHERE event_name = 'purchase'
                    GROUP BY user_session_key
                )
                SELECT COUNT(*)
                FROM s
                FULL OUTER JOIN i ON s.user_session_key = i.user_session_key
                WHERE ABS(COALESCE(s.s_rev, 0.0) - COALESCE(i.i_rev, 0.0)) > 0.01
                """
            ).fetchone()[0]
        )
    finally:
        con.close()

    assert stg_cnt == raw_cnt == 60_000
    assert mismatches == 0


def test_mobile_vs_desktop_checkout_friction(warehouse_snapshot: dict) -> None:
    """Verify realistic mobile checkout drop-off friction compared to desktop."""
    kpis = warehouse_snapshot["kpis"]
    assert kpis["desktop_checkout_completion_pct"] > kpis["mobile_checkout_completion_pct"]
    assert kpis["mobile_checkout_gap_pp"] >= 20.0


def test_pruning_benchmark_exports_charts_and_bq_sql(warehouse_snapshot: dict) -> None:
    """Verify pruning benchmark savings, BI CSV exports, charts, and BigQuery DDL file."""
    pruning = warehouse_snapshot["pruning_benchmark"]
    assert pruning["full_shard_count"] == 90
    assert pruning["pruned_shard_count"] == 7
    assert pruning["bytes_reduction_pct"] > 85.0

    for csv_name in (
        "fct_ga4_sessions.csv",
        "fct_item_funnel.csv",
        "channel_device_summary.csv",
        "daily_funnel_kpis.csv",
    ):
        assert (DATA_EXPORT_DIR / csv_name).exists()

    for img_name in (
        "funnel_device_dropoff.png",
        "channel_revenue_attribution.png",
        "sku_funnel_pruning_benchmark.png",
    ):
        p = IMAGES_DIR / img_name
        assert p.exists() and p.stat().st_size > 10_000

    bq_sql = (PROJECT_ROOT / "sql" / "bigquery_ga4_production.sql").read_text(encoding="utf-8")
    assert "_TABLE_SUFFIX BETWEEN '20201101' AND '20210131'" in bq_sql
    assert "PARTITION BY session_date" in bq_sql
    assert "CLUSTER BY device_category, traffic_medium" in bq_sql
    assert "UNNEST(event_params)" in bq_sql
