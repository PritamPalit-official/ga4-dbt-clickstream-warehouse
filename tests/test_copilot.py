"""Unit tests for the GA4 read-only SQL Copilot & BigQuery connector status."""

from __future__ import annotations

from ga4kit.copilot import (
    PRESET_WAREHOUSE_QUESTIONS,
    build_bigquery_live_sql,
    resolve_warehouse_question,
    run_readonly_duckdb_sql,
    validate_readonly_sql,
)
from ga4kit.pipeline import DB_PATH, run_pipeline


def test_validate_readonly_sql_blocks_mutations() -> None:
    for bad in [
        "",
        "DROP TABLE main_marts.fct_ga4_sessions",
        "DELETE FROM main_marts.fct_ga4_sessions WHERE 1=1",
        "SELECT 1; DROP TABLE foo",
        "INSERT INTO t VALUES (1)",
        "PRAGMA show_tables",
    ]:
        ok, _ = validate_readonly_sql(bad)
        assert not ok, f"Expected SQL guardrail to block: {bad}"

    ok, cleaned = validate_readonly_sql("WITH s AS (SELECT * FROM main_marts.fct_ga4_sessions) SELECT COUNT(*) FROM s;")
    assert ok
    assert not cleaned.endswith(";")


def test_resolve_and_execute_warehouse_questions() -> None:
    if not DB_PATH.exists():
        run_pipeline(
            force_regenerate=False,
            allow_sql_fallback=True,
            include_scale_benchmark=False,
            include_demo_gif=False,
        )

    for q in [
        "Which channel drives the highest revenue and ARPS?",
        "Show mobile vs desktop checkout drop-off",
        "Rank product categories by SKU revenue",
        "Show daily revenue trend",
        "Compare country conversion rates",
    ]:
        res = resolve_warehouse_question(q, api_key=None)
        df, err = run_readonly_duckdb_sql(res["sql"], db_path=DB_PATH)
        assert err is None, f"Unexpected DuckDB error for '{q}': {err}"
        assert len(df) > 0


def test_preset_queries_and_bigquery_sql() -> None:
    assert len(PRESET_WAREHOUSE_QUESTIONS) >= 5
    bq_sql = build_bigquery_live_sql("20201101", "20201114")
    assert "_TABLE_SUFFIX BETWEEN '20201101' AND '20201114'" in bq_sql
