"""Level 10 tests: BigQuery JSONL ingest adapter, FastAPI microservice, scale benchmark, demo GIF, and Pages portal."""

from __future__ import annotations

import json
from pathlib import Path

import duckdb
import pytest
from fastapi.testclient import TestClient
from PIL import Image

import api
from ga4kit.benchmark import benchmark_sessionization_scale, generate_demo_gif
from ga4kit.ingest import ingest_jsonl_to_duckdb, parse_ga4_jsonl_files, write_normalized_shards
from ga4kit.pipeline import (
    ASSETS_DIR,
    DB_PATH,
    DBT_DIR,
    IMAGES_DIR,
    PROJECT_ROOT,
    parse_args,
    run_dbt_build,
    run_pipeline,
)
from scripts.build_pages import build_pages


def test_bigquery_jsonl_adapter_and_dbt_build(tmp_path: Path) -> None:
    """Parse sample BigQuery GA4 JSONL fixture, normalize nested types, and pass dbt build."""
    sample_jsonl = PROJECT_ROOT / "data" / "fixtures" / "ga4_bigquery_sample.jsonl"
    assert sample_jsonl.exists()

    records, skipped = parse_ga4_jsonl_files([sample_jsonl], strict=True)
    assert skipped == 0
    assert len(records) == 24
    assert isinstance(records[0]["event_timestamp"], int)
    assert records[0]["device"]["web_info"]["browser"] == "Chrome"

    shard_dir = tmp_path / "shards"
    db_file = tmp_path / "bq_sample.duckdb"
    stats = ingest_jsonl_to_duckdb([sample_jsonl], db_path=db_file, shard_dir=shard_dir)
    assert stats["source_mode"] == "bigquery_jsonl"
    assert stats["raw_event_count"] == 24
    assert stats["shard_count"] == 3
    assert len(list(shard_dir.glob("events_*.parquet"))) == 3

    # Also exercise write_normalized_shards directly + end-to-end dbt build on normalized JSONL data
    dbt_res = run_dbt_build(dbt_dir=DBT_DIR, db_path=db_file, command="build")
    assert dbt_res["models_passed"] == 5
    assert dbt_res["tests_failed"] == 0
    assert dbt_res["tests_passed"] >= 16

    con = duckdb.connect(str(db_file), read_only=True)
    try:
        sess_cnt = int(con.execute("SELECT COUNT(*) FROM main_marts.fct_ga4_sessions").fetchone()[0])
        rev = float(con.execute("SELECT ROUND(SUM(purchase_revenue), 2) FROM main_marts.fct_ga4_sessions").fetchone()[0])
    finally:
        con.close()

    assert sess_cnt == 5
    assert rev == 365.99


def test_bigquery_jsonl_pipeline_cli_source_flag(tmp_path: Path) -> None:
    """Verify --source jsonl CLI parsing and pipeline execution on an isolated DuckDB path."""
    sample_jsonl = PROJECT_ROOT / "data" / "fixtures" / "ga4_bigquery_sample.jsonl"
    parsed = parse_args(["--source", "jsonl", "--jsonl-path", str(sample_jsonl), "--skip-scale-benchmark", "--skip-demo-gif"])
    assert parsed.source == "jsonl"
    assert parsed.jsonl_path == sample_jsonl

    # Run write_normalized_shards check
    records, _ = parse_ga4_jsonl_files([sample_jsonl])
    shards = write_normalized_shards(records, tmp_path / "out_shards")
    assert len(shards) == 3

    # Exercise run_pipeline in jsonl mode without touching default 60k database
    iso_db = tmp_path / "cli_jsonl.duckdb"
    orig_snapshot = (ASSETS_DIR / "readout_snapshot.json").read_text(encoding="utf-8")
    try:
        snap = run_pipeline(
            source="jsonl",
            jsonl_path=sample_jsonl,
            raw_dir=tmp_path / "empty_raw",
            db_path=iso_db,
            include_scale_benchmark=False,
            include_demo_gif=False,
        )
        assert snap["raw_data"]["source_mode"] == "bigquery_jsonl"
        assert snap["raw_data"]["raw_event_count"] == 24
        assert snap["dbt_build"]["models_passed"] == 5
        assert snap["dbt_build"]["tests_failed"] == 0
    finally:
        # Restore canonical 60k readout_snapshot.json
        (ASSETS_DIR / "readout_snapshot.json").write_text(orig_snapshot, encoding="utf-8")


def test_fastapi_endpoints_and_telemetry(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify FastAPI /health, /funnel/summary, /cohort/retention, /monitoring/drift, and /metrics."""
    monkeypatch.setenv("GA4_DUCKDB_PATH", str(DB_PATH.resolve()))
    monkeypatch.setenv("GA4_SNAPSHOT_PATH", str((ASSETS_DIR / "readout_snapshot.json").resolve()))

    client = TestClient(api.app)

    r_health = client.get("/health")
    assert r_health.status_code == 200
    h = r_health.json()
    assert h["status"] == "ok"
    assert h["duckdb_ready"] is True
    assert h["raw_event_count"] == 60_000
    assert h["total_sessions"] == 15_686
    assert h["governance_status"] == "HEALTHY"
    assert "X-Request-ID" in r_health.headers

    r_funnel = client.get("/funnel/summary")
    assert r_funnel.status_code == 200
    f_all = r_funnel.json()
    assert f_all["kpis"]["total_sessions"] == 15_686
    assert f_all["kpis"]["total_purchase_revenue"] == 161047.69
    assert f_all["kpis"]["mobile_checkout_gap_pp"] == 39.89

    r_mob = client.get("/funnel/summary", params={"device_category": "mobile"})
    assert r_mob.status_code == 200
    assert r_mob.json()["kpis"]["total_sessions"] == 6_673

    r_cohort = client.get("/cohort/retention", params={"max_weeks": 5})
    assert r_cohort.status_code == 200
    c_data = r_cohort.json()
    assert c_data["summary"]["distinct_users"] > 5_000
    assert c_data["summary"]["repeat_users"] > 1_000
    assert len(c_data["cohorts"]) > 10

    r_drift = client.get("/monitoring/drift")
    assert r_drift.status_code == 200
    d_data = r_drift.json()
    assert d_data["overall_governance_status"] == "HEALTHY"
    assert d_data["freshness"]["status"] == "PASS"

    r_metrics = client.get("/metrics")
    assert r_metrics.status_code == 200
    m_data = r_metrics.json()
    assert m_data["total_requests"] >= 5
    assert m_data["endpoint_counts"]["/health"] >= 1
    assert m_data["latency_ms"]["p95_ms"] >= 0.0
    assert m_data["last_pipeline_kpis"]["total_purchase_revenue_usd"] == 161047.69


def test_scale_benchmark_and_demo_gif(tmp_path: Path) -> None:
    """Benchmark DuckDB sessionization throughput and verify multi-frame demo.gif."""
    bench = benchmark_sessionization_scale(db_path=DB_PATH, scales=(5_000, 15_000), iterations=2)
    assert bench["engine"] == "duckdb"
    assert bench["warehouse_live"]["events"] == 60_000
    assert bench["warehouse_live"]["sessions"] == 15_686
    assert bench["peak_events_per_sec"] > 20_000
    assert len(bench["scale_curve"]) == 2

    snapshot = json.loads((ASSETS_DIR / "readout_snapshot.json").read_text(encoding="utf-8"))
    out_gif = generate_demo_gif(snapshot, images_dir=IMAGES_DIR, output_path=tmp_path / "demo_test.gif")
    assert out_gif.exists() and out_gif.stat().st_size > 50_000
    with Image.open(out_gif) as im:
        assert getattr(im, "n_frames", 1) == 4
        assert im.size == (1280, 720)


def test_build_pages_static_portal_and_dbt_docs(tmp_path: Path) -> None:
    """Verify scripts/build_pages.py produces non-empty dbt_docs.html, index.html, and openapi.json."""
    out = build_pages(site_dir=tmp_path / "site", db_path=DB_PATH, snapshot_path=ASSETS_DIR / "readout_snapshot.json")
    assert out["index_html"].exists() and out["index_html"].stat().st_size > 5_000
    assert out["dbt_docs_html"].exists() and out["dbt_docs_html"].stat().st_size > 100_000
    assert out["openapi_json"].exists() and out["openapi_json"].stat().st_size > 2_000

    index_html = out["index_html"].read_text(encoding="utf-8")
    assert "dbt_docs.html" in index_html
    assert "161,047.69" in index_html
    assert "92.38%" in index_html
    assert "39.89" in index_html


def test_duckdb_sql_fallback_when_dbt_unavailable(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify run_dbt_build(allow_sql_fallback=True) builds identical marts directly in DuckDB."""
    sample_jsonl = PROJECT_ROOT / "data" / "fixtures" / "ga4_bigquery_sample.jsonl"
    db_file = tmp_path / "fallback.duckdb"
    ingest_jsonl_to_duckdb([sample_jsonl], db_path=db_file)

    monkeypatch.setattr("ga4kit.pipeline._resolve_dbt_executable", lambda: (_ for _ in ()).throw(FileNotFoundError("no dbt")))
    res = run_dbt_build(dbt_dir=DBT_DIR, db_path=db_file, command="build", allow_sql_fallback=True)
    assert res["models_passed"] == 5
    assert res["tests_failed"] == 0

    # Verify idempotent re-run when views & tables already exist in DuckDB
    res2 = run_dbt_build(dbt_dir=DBT_DIR, db_path=db_file, command="build", allow_sql_fallback=True)
    assert res2["models_passed"] == 5
    assert res2["tests_failed"] == 0

    con = duckdb.connect(str(db_file), read_only=True)
    try:
        sess_cnt = con.execute("SELECT COUNT(*) FROM main_marts.fct_ga4_sessions").fetchone()[0]
        item_cnt = con.execute("SELECT COUNT(*) FROM main_marts.fct_item_funnel").fetchone()[0]
        assert sess_cnt > 0
        assert item_cnt > 0
    finally:
        con.close()
