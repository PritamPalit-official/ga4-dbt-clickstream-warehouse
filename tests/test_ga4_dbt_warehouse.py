"""End-to-end test suite for GA4 Nested Clickstream & Multi-Touch Funnel Warehouse."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import duckdb
import pytest

from ga4kit.monitoring import (
    DriftAndFreshnessReport,
    compute_psi,
    evaluate_categorical_psi,
    evaluate_source_freshness,
    render_drift_and_freshness_chart,
    run_drift_and_freshness_monitoring,
)
from ga4kit.pipeline import (
    ASSETS_DIR,
    DATA_EXPORT_DIR,
    DATA_RAW_DIR,
    DB_PATH,
    DBT_DIR,
    IMAGES_DIR,
    PROJECT_ROOT,
    export_bi_csvs,
    run_dbt_build,
    run_pipeline,
    run_pruning_benchmark,
)
from ga4kit.simulator import load_raw_ga4_to_duckdb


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


def test_psi_calculation_identical_moderate_and_drift_alert() -> None:
    """Verify PSI == 0.0 for identical distributions, moderate range, and > 0.25 drift alert."""
    baseline = {"desktop": 500, "mobile": 400, "tablet": 100}

    # Identical distribution -> exact 0.0 PSI
    psi_zero = compute_psi(baseline, baseline)
    assert psi_zero == 0.0
    rep_stable = evaluate_categorical_psi("device_category", baseline, baseline)
    assert rep_stable.psi_score == 0.0
    assert rep_stable.status == "Stable"

    # Moderate shift (0.10 <= PSI <= 0.25)
    moderate_recent = {"desktop": 320, "mobile": 560, "tablet": 120}
    rep_mod = evaluate_categorical_psi("device_category", baseline, moderate_recent)
    assert 0.10 <= rep_mod.psi_score <= 0.25
    assert rep_mod.status == "Moderate"

    # Major distribution shift -> PSI > 0.25 Drift Alert
    drifted_recent = {"desktop": 120, "mobile": 820, "tablet": 60}
    psi_drift = compute_psi(baseline, drifted_recent)
    assert psi_drift > 0.25
    rep_alert = evaluate_categorical_psi("device_category", baseline, drifted_recent)
    assert rep_alert.psi_score > 0.25
    assert rep_alert.status == "Drift Alert"


def test_source_freshness_sla_pass_and_stale_alert() -> None:
    """Verify freshness SLA passes when within lag budget and alerts when stale or missing shards."""
    ok = evaluate_source_freshness(
        min_event_date="20201101",
        max_event_date="20210129",
        observed_shards=90,
        latest_shard_events=650,
        reference_date=date(2021, 1, 30),
        sla_max_lag_days=2,
    )
    assert ok.lag_days == 1
    assert ok.missing_shard_days == 0
    assert ok.sla_passed is True
    assert ok.status == "PASS"

    stale = evaluate_source_freshness(
        min_event_date="20201101",
        max_event_date="20210129",
        observed_shards=90,
        latest_shard_events=650,
        reference_date=date(2021, 2, 5),
        sla_max_lag_days=2,
    )
    assert stale.lag_days == 7
    assert stale.sla_passed is False
    assert stale.status == "FAIL"

    missing_shards = evaluate_source_freshness(
        min_event_date="20201101",
        max_event_date="20210129",
        observed_shards=87,
        latest_shard_events=650,
        reference_date=date(2021, 1, 29),
        sla_max_lag_days=2,
    )
    assert missing_shards.missing_shard_days == 3
    assert missing_shards.sla_passed is False
    assert missing_shards.status == "FAIL"


def test_governance_snapshot_chart_and_adr(warehouse_snapshot: dict) -> None:
    """Verify drift_and_freshness telemetry in snapshot, rendered PNG chart, and ADR doc."""
    drift_raw = warehouse_snapshot.get("drift_and_freshness")
    assert drift_raw is not None
    report = DriftAndFreshnessReport.model_validate(drift_raw)

    assert report.freshness.sla_passed is True
    assert report.freshness.observed_shards == 90
    assert report.psi_features["device_category"].status == "Stable"
    assert report.psi_features["traffic_medium"].status == "Stable"
    assert len(report.checkout_cvr_monitor.daily_series) == 90

    drift_img = IMAGES_DIR / "drift_and_freshness_monitor.png"
    assert drift_img.exists() and drift_img.stat().st_size > 10_000

    adr_text = (PROJECT_ROOT / "docs" / "ADR.md").read_text(encoding="utf-8")
    assert "_TABLE_SUFFIX" in adr_text
    assert "UNNEST(event_params)" in adr_text
    assert "unique_key" in adr_text


def test_monitoring_pipeline_and_chart_render(warehouse_snapshot: dict, tmp_path: Path) -> None:
    """Exercise live DuckDB monitoring query, chart rendering, pruning benchmark, and CSV export."""
    report = run_drift_and_freshness_monitoring(db_path=DB_PATH)
    assert report.overall_governance_status == "HEALTHY"
    assert report.freshness.sla_passed is True
    assert report.psi_features["device_category"].psi_score < 0.10
    assert report.psi_features["traffic_medium"].psi_score < 0.10

    out_png = render_drift_and_freshness_chart(report, tmp_path / "drift_test.png")
    assert out_png.exists() and out_png.stat().st_size > 10_000

    pruning = run_pruning_benchmark(raw_dir=DATA_RAW_DIR, window_days=7)
    assert pruning["bytes_reduction_pct"] > 85.0

    counts = export_bi_csvs(db_path=DB_PATH, export_dir=tmp_path / "bi_export")
    assert counts["fct_ga4_sessions_rows"] == warehouse_snapshot["kpis"]["total_sessions"]


def test_mini_simulator_generates_deterministic_shards(tmp_path: Path) -> None:
    """Verify deterministic GA4 Parquet generation & DuckDB auto-load on a small temp warehouse."""
    raw_dir = tmp_path / "raw"
    db_file = tmp_path / "mini.duckdb"
    info = load_raw_ga4_to_duckdb(
        raw_dir=raw_dir,
        db_path=db_file,
        target_events=300,
        num_days=5,
        seed=99,
        force_regenerate=True,
    )
    assert info["source_mode"] == "generated_synthetic_ga4"
    assert info["shard_count"] == 5
    assert info["raw_event_count"] == 300

    reloaded = load_raw_ga4_to_duckdb(raw_dir=raw_dir, db_path=db_file)
    assert reloaded["source_mode"] == "auto_loaded_existing"
    assert reloaded["raw_event_count"] == 300
