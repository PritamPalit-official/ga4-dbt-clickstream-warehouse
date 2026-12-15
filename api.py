"""FastAPI microservice exposing GA4 warehouse funnel, cohort retention, drift, and telemetry APIs."""

from __future__ import annotations

import json
import logging
import os
import threading
import time
import uuid
from collections import Counter, deque
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb
import numpy as np
from fastapi import FastAPI, HTTPException, Query, Request
from pydantic import BaseModel, Field

from ga4kit.monitoring import run_drift_and_freshness_monitoring
from ga4kit.pipeline import ASSETS_DIR, DB_PATH

SERVICE_NAME = "ga4-clickstream-warehouse-api"
SERVICE_VERSION = "1.0.0"


class JsonLogFormatter(logging.Formatter):
    """Structured JSON log formatter for container and CI observability."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        for attr in ("request_id", "method", "path", "status_code", "duration_ms"):
            val = getattr(record, attr, None)
            if val is not None:
                payload[attr] = val
        return json.dumps(payload)


def _configure_logger() -> logging.Logger:
    logger = logging.getLogger("ga4_api")
    if not logger.handlers:
        handler = logging.StreamHandler()
        handler.setFormatter(JsonLogFormatter())
        logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    logger.propagate = False
    return logger


logger = _configure_logger()


class APITelemetry:
    """Thread-safe in-memory HTTP request and latency percentile tracker."""

    def __init__(self, maxlen: int = 2000) -> None:
        self._lock = threading.Lock()
        self.started_at = time.monotonic()
        self.total_requests = 0
        self.error_requests = 0
        self.endpoint_counts: Counter[str] = Counter()
        self.status_counts: Counter[str] = Counter()
        self.latencies_ms: deque[float] = deque(maxlen=maxlen)

    def record(self, path: str, status_code: int, duration_ms: float) -> None:
        with self._lock:
            self.total_requests += 1
            if status_code >= 400:
                self.error_requests += 1
            self.endpoint_counts[path] += 1
            self.status_counts[str(status_code)] += 1
            self.latencies_ms.append(duration_ms)

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            arr = np.array(list(self.latencies_ms), dtype=float) if self.latencies_ms else np.array([0.0])
            return {
                "uptime_sec": round(time.monotonic() - self.started_at, 2),
                "total_requests": self.total_requests,
                "error_requests": self.error_requests,
                "endpoint_counts": dict(self.endpoint_counts),
                "status_counts": dict(self.status_counts),
                "latency_ms": {
                    "p50_ms": round(float(np.percentile(arr, 50)), 3),
                    "p95_ms": round(float(np.percentile(arr, 95)), 3),
                    "p99_ms": round(float(np.percentile(arr, 99)), 3),
                    "avg_ms": round(float(np.mean(arr)), 3),
                    "max_ms": round(float(np.max(arr)), 3),
                },
            }


telemetry = APITelemetry()


def _get_db_path() -> Path:
    return Path(os.getenv("GA4_DUCKDB_PATH", str(DB_PATH)))


def _get_snapshot_path() -> Path:
    return Path(os.getenv("GA4_SNAPSHOT_PATH", str(ASSETS_DIR / "readout_snapshot.json")))


def _load_snapshot() -> dict[str, Any]:
    path = _get_snapshot_path()
    if path.exists():
        return json.loads(path.read_text(encoding="utf-8"))
    return {}


class HealthResponse(BaseModel):
    status: str
    service: str
    version: str
    duckdb_ready: bool
    snapshot_ready: bool
    raw_event_count: int = 0
    total_sessions: int = 0
    governance_status: str = "UNKNOWN"
    uptime_sec: float = 0.0


class LatencyPercentiles(BaseModel):
    p50_ms: float
    p95_ms: float
    p99_ms: float
    avg_ms: float
    max_ms: float


class MetricsResponse(BaseModel):
    service: str
    uptime_sec: float
    total_requests: int
    error_requests: int
    endpoint_counts: dict[str, int]
    status_counts: dict[str, int]
    latency_ms: LatencyPercentiles
    last_pipeline_kpis: dict[str, Any]


class FunnelSummaryResponse(BaseModel):
    filters: dict[str, str | None]
    kpis: dict[str, Any]
    device_funnel: list[dict[str, Any]]
    channel_summary: list[dict[str, Any]]
    top_skus: list[dict[str, Any]]
    reconciliation: dict[str, Any] = Field(default_factory=dict)


class CohortRetentionResponse(BaseModel):
    max_weeks: int
    summary: dict[str, Any]
    cohorts: list[dict[str, Any]]


class DriftMonitoringResponse(BaseModel):
    overall_governance_status: str
    baseline_date_range: str
    recent_date_range: str
    psi_thresholds: dict[str, float]
    psi_features: dict[str, Any]
    freshness: dict[str, Any]
    checkout_cvr_monitor: dict[str, Any]


OPENAPI_TAGS = [
    {"name": "Operations", "description": "Service readiness, structured telemetry, and pipeline KPI metrics."},
    {"name": "Analytics", "description": "GA4 e-commerce funnel, channel attribution, and user cohort retention."},
    {"name": "Governance", "description": "PSI distribution drift, source freshness SLA, and daily CVR anomaly monitoring."},
]

app = FastAPI(
    title="GA4 Clickstream & Multi-Touch Funnel Warehouse API",
    description=(
        "Production analytics microservice backed by dbt-core + DuckDB marts. "
        "Serves device/channel funnel summaries, weekly user cohort retention, "
        "PSI drift & freshness governance, and HTTP latency telemetry."
    ),
    version=SERVICE_VERSION,
    license_info={"name": "MIT"},
    openapi_tags=OPENAPI_TAGS,
)


@app.middleware("http")
async def telemetry_and_logging_middleware(request: Request, call_next: Any) -> Any:
    req_id = request.headers.get("X-Request-ID") or uuid.uuid4().hex[:12]
    t0 = time.perf_counter()
    response = await call_next(request)
    duration_ms = round((time.perf_counter() - t0) * 1000.0, 3)

    telemetry.record(request.url.path, response.status_code, duration_ms)
    response.headers["X-Request-ID"] = req_id
    response.headers["X-Response-Time-Ms"] = str(duration_ms)

    logger.info(
        "http_request",
        extra={
            "request_id": req_id,
            "method": request.method,
            "path": request.url.path,
            "status_code": response.status_code,
            "duration_ms": duration_ms,
        },
    )
    return response


@app.get("/health", response_model=HealthResponse, tags=["Operations"])
def health() -> HealthResponse:
    """Report service liveness, DuckDB warehouse readiness, and latest governance status."""
    db_path = _get_db_path()
    snapshot = _load_snapshot()
    duckdb_ready = False
    if db_path.exists():
        con = duckdb.connect(str(db_path), read_only=True)
        try:
            cnt = int(con.execute("SELECT COUNT(*) FROM main_marts.fct_ga4_sessions").fetchone()[0])
            duckdb_ready = cnt > 0
        except duckdb.Error:
            duckdb_ready = False
        finally:
            con.close()

    snap_kpis = snapshot.get("kpis", {})
    raw_info = snapshot.get("raw_data", {})
    drift = snapshot.get("drift_and_freshness", {})
    tel = telemetry.snapshot()

    return HealthResponse(
        status="ok" if duckdb_ready else "degraded",
        service=SERVICE_NAME,
        version=SERVICE_VERSION,
        duckdb_ready=duckdb_ready,
        snapshot_ready=bool(snapshot),
        raw_event_count=int(raw_info.get("raw_event_count", 0)),
        total_sessions=int(snap_kpis.get("total_sessions", 0)),
        governance_status=str(drift.get("overall_governance_status", "UNKNOWN")),
        uptime_sec=float(tel["uptime_sec"]),
    )


@app.get("/metrics", response_model=MetricsResponse, tags=["Operations"])
def metrics() -> MetricsResponse:
    """Return HTTP request counts, latency percentiles (p50/p95/p99), and last pipeline KPIs."""
    tel = telemetry.snapshot()
    snapshot = _load_snapshot()
    kpis = snapshot.get("kpis", {})
    raw = snapshot.get("raw_data", {})
    pruning = snapshot.get("pruning_benchmark", {})
    drift = snapshot.get("drift_and_freshness", {})
    dbt_b = snapshot.get("dbt_build", {})

    return MetricsResponse(
        service=SERVICE_NAME,
        uptime_sec=tel["uptime_sec"],
        total_requests=tel["total_requests"],
        error_requests=tel["error_requests"],
        endpoint_counts=tel["endpoint_counts"],
        status_counts=tel["status_counts"],
        latency_ms=LatencyPercentiles(**tel["latency_ms"]),
        last_pipeline_kpis={
            "raw_event_count": raw.get("raw_event_count"),
            "shard_count": raw.get("shard_count"),
            "dbt_models_passed": dbt_b.get("models_passed"),
            "dbt_tests_passed": dbt_b.get("tests_passed"),
            "total_sessions": kpis.get("total_sessions"),
            "total_purchase_revenue_usd": kpis.get("total_purchase_revenue"),
            "mobile_checkout_gap_pp": kpis.get("mobile_checkout_gap_pp"),
            "pruning_bytes_reduction_pct": pruning.get("bytes_reduction_pct"),
            "governance_status": drift.get("overall_governance_status"),
        },
    )


@app.get("/funnel/summary", response_model=FunnelSummaryResponse, tags=["Analytics"])
def funnel_summary(
    device_category: str | None = Query(default=None, description="Filter by device (desktop, mobile, tablet)"),
    channel_grouping: str | None = Query(
        default=None,
        description="Filter by channel (Organic Search, Paid Search, Email, Direct, Referral)",
    ),
) -> FunnelSummaryResponse:
    """Query live DuckDB marts for e-commerce funnel conversion, channels, and top SKUs."""
    db_path = _get_db_path()
    if not db_path.exists():
        raise HTTPException(status_code=503, detail="Warehouse DuckDB database not materialized.")

    snapshot = _load_snapshot()
    params: list[Any] = []
    clauses: list[str] = ["1 = 1"]
    if device_category:
        clauses.append("LOWER(device_category) = LOWER(?)")
        params.append(device_category)
    if channel_grouping:
        clauses.append("LOWER(channel_grouping) = LOWER(?)")
        params.append(channel_grouping)
    where_sql = " AND ".join(clauses)

    con = duckdb.connect(str(db_path), read_only=True)
    try:
        # Static SQL clauses with parameterized filter values
        overall_df = con.execute(
            f"""
            SELECT
                COUNT(*) AS total_sessions,
                SUM(has_view_item) AS view_item_sessions,
                SUM(has_add_to_cart) AS add_to_cart_sessions,
                SUM(has_begin_checkout) AS begin_checkout_sessions,
                SUM(has_purchase) AS purchase_sessions,
                ROUND(COALESCE(SUM(purchase_revenue), 0.0), 2) AS total_purchase_revenue,
                ROUND(COALESCE(SUM(has_purchase), 0) * 100.0 / NULLIF(COUNT(*), 0), 2) AS overall_conversion_pct,
                ROUND(COALESCE(SUM(has_purchase), 0) * 100.0 / NULLIF(SUM(has_begin_checkout), 0), 2) AS checkout_completion_pct
            FROM main_marts.fct_ga4_sessions
            WHERE {where_sql}
            """,  # nosec B608
            params,
        ).df()

        device_df = con.execute(
            f"""
            SELECT
                device_category,
                COUNT(*) AS sessions,
                SUM(has_view_item) AS view_item_sessions,
                SUM(has_add_to_cart) AS add_to_cart_sessions,
                SUM(has_begin_checkout) AS begin_checkout_sessions,
                SUM(has_purchase) AS purchase_sessions,
                ROUND(SUM(has_purchase) * 100.0 / NULLIF(SUM(has_begin_checkout), 0), 2) AS checkout_to_purchase_pct,
                ROUND(SUM(has_purchase) * 100.0 / NULLIF(COUNT(*), 0), 2) AS overall_conv_pct,
                ROUND(SUM(purchase_revenue), 2) AS total_revenue
            FROM main_marts.fct_ga4_sessions
            WHERE {where_sql}
            GROUP BY device_category
            ORDER BY sessions DESC
            """,  # nosec B608
            params,
        ).df()

        channel_df = con.execute(
            f"""
            SELECT
                channel_grouping,
                COUNT(*) AS sessions,
                SUM(has_purchase) AS purchase_sessions,
                ROUND(SUM(has_purchase) * 100.0 / NULLIF(COUNT(*), 0), 2) AS overall_conv_pct,
                ROUND(SUM(purchase_revenue), 2) AS total_revenue,
                ROUND(SUM(purchase_revenue) / NULLIF(SUM(has_purchase), 0), 2) AS avg_order_value
            FROM main_marts.fct_ga4_sessions
            WHERE {where_sql}
            GROUP BY channel_grouping
            ORDER BY total_revenue DESC
            """,  # nosec B608
            params,
        ).df()

        skus_df = con.execute(
            """
            SELECT
                item_id,
                item_name,
                item_category,
                unit_price,
                view_sessions,
                add_to_cart_sessions,
                begin_checkout_sessions,
                purchase_sessions,
                units_purchased,
                total_item_revenue,
                checkout_to_purchase_pct
            FROM main_marts.fct_item_funnel
            ORDER BY total_item_revenue DESC
            LIMIT 10
            """
        ).df()
    finally:
        con.close()

    overall_row = overall_df.fillna(0).iloc[0].to_dict()
    device_records = device_df.fillna(0).to_dict(orient="records")
    dev_map = {str(r["device_category"]): r for r in device_records}
    if "desktop" in dev_map and "mobile" in dev_map:
        overall_row["mobile_checkout_gap_pp"] = round(
            float(dev_map["desktop"]["checkout_to_purchase_pct"]) - float(dev_map["mobile"]["checkout_to_purchase_pct"]),
            2,
        )

    return FunnelSummaryResponse(
        filters={"device_category": device_category, "channel_grouping": channel_grouping},
        kpis={k: (float(v) if hasattr(v, "item") and isinstance(v.item(), float) else int(v) if hasattr(v, "item") else v) for k, v in overall_row.items()},
        device_funnel=device_records,
        channel_summary=channel_df.fillna(0).to_dict(orient="records"),
        top_skus=skus_df.fillna(0).to_dict(orient="records"),
        reconciliation=snapshot.get("reconciliation", {}),
    )


@app.get("/cohort/retention", response_model=CohortRetentionResponse, tags=["Analytics"])
def cohort_retention(
    max_weeks: int = Query(default=6, ge=1, le=12, description="Maximum weeks post-acquisition to include"),
) -> CohortRetentionResponse:
    """Compute weekly user acquisition cohort retention matrix from ``fct_ga4_sessions``."""
    db_path = _get_db_path()
    if not db_path.exists():
        raise HTTPException(status_code=503, detail="Warehouse DuckDB database not materialized.")

    con = duckdb.connect(str(db_path), read_only=True)
    try:
        cohort_df = con.execute(
            """
            WITH normalized_sessions AS (
                SELECT
                    CASE
                        WHEN user_pseudo_id LIKE 'user_%' THEN split_part(user_pseudo_id, '.', 1)
                        ELSE user_pseudo_id
                    END AS cohort_user_id,
                    DATE_TRUNC('week', session_date)::DATE AS activity_week,
                    purchase_revenue
                FROM main_marts.fct_ga4_sessions
            ),
            first_seen AS (
                SELECT
                    cohort_user_id,
                    MIN(activity_week) AS cohort_week
                FROM normalized_sessions
                GROUP BY cohort_user_id
            ),
            user_activity AS (
                SELECT
                    ns.cohort_user_id,
                    fs.cohort_week,
                    CAST(DATEDIFF('week', fs.cohort_week, ns.activity_week) AS INTEGER) AS week_offset,
                    SUM(ns.purchase_revenue) AS revenue_usd
                FROM normalized_sessions AS ns
                INNER JOIN first_seen AS fs
                    ON ns.cohort_user_id = fs.cohort_user_id
                GROUP BY 1, 2, 3
            ),
            cohort_sizes AS (
                SELECT
                    cohort_week,
                    COUNT(DISTINCT cohort_user_id) AS cohort_users
                FROM first_seen
                GROUP BY cohort_week
            )
            SELECT
                CAST(ua.cohort_week AS VARCHAR) AS cohort_week,
                cs.cohort_users,
                ua.week_offset,
                COUNT(DISTINCT ua.cohort_user_id) AS active_users,
                ROUND(COUNT(DISTINCT ua.cohort_user_id) * 100.0 / cs.cohort_users, 2) AS retention_pct,
                ROUND(SUM(ua.revenue_usd), 2) AS revenue_usd
            FROM user_activity AS ua
            INNER JOIN cohort_sizes AS cs
                ON ua.cohort_week = cs.cohort_week
            WHERE ua.week_offset BETWEEN 0 AND ?
            GROUP BY 1, 2, 3
            ORDER BY 1, 3
            """,
            [max_weeks],
        ).df()

        repeat_row = con.execute(
            """
            WITH user_counts AS (
                SELECT
                    CASE
                        WHEN user_pseudo_id LIKE 'user_%' THEN split_part(user_pseudo_id, '.', 1)
                        ELSE user_pseudo_id
                    END AS cohort_user_id,
                    COUNT(*) AS session_cnt
                FROM main_marts.fct_ga4_sessions
                GROUP BY 1
            )
            SELECT
                COUNT(*) AS distinct_users,
                SUM(CASE WHEN session_cnt > 1 THEN 1 ELSE 0 END) AS repeat_users,
                ROUND(SUM(CASE WHEN session_cnt > 1 THEN 1 ELSE 0 END) * 100.0 / NULLIF(COUNT(*), 0), 2) AS repeat_user_rate_pct
            FROM user_counts
            """
        ).fetchone()
    finally:
        con.close()

    w1_df = cohort_df[cohort_df["week_offset"] == 1]
    w4_df = cohort_df[cohort_df["week_offset"] == 4]

    summary = {
        "distinct_users": int(repeat_row[0]),
        "repeat_users": int(repeat_row[1]),
        "repeat_user_rate_pct": float(repeat_row[2] or 0.0),
        "cohort_count": int(cohort_df["cohort_week"].nunique()) if not cohort_df.empty else 0,
        "week_1_avg_retention_pct": round(float(w1_df["retention_pct"].mean()), 2) if not w1_df.empty else 0.0,
        "week_4_avg_retention_pct": round(float(w4_df["retention_pct"].mean()), 2) if not w4_df.empty else 0.0,
    }
    return CohortRetentionResponse(
        max_weeks=max_weeks,
        summary=summary,
        cohorts=cohort_df.to_dict(orient="records"),
    )


@app.get("/monitoring/drift", response_model=DriftMonitoringResponse, tags=["Governance"])
def monitoring_drift() -> DriftMonitoringResponse:
    """Return PSI distribution drift, source freshness SLA, and daily CVR anomaly telemetry."""
    snapshot = _load_snapshot()
    drift = snapshot.get("drift_and_freshness")
    if not drift:
        db_path = _get_db_path()
        if not db_path.exists():
            raise HTTPException(status_code=503, detail="Warehouse DuckDB database not materialized.")
        drift = run_drift_and_freshness_monitoring(db_path=db_path).model_dump(mode="json")

    return DriftMonitoringResponse(**drift)


if __name__ == "__main__":
    import uvicorn

    host = os.getenv("GA4_API_HOST", "127.0.0.1")
    port = int(os.getenv("GA4_API_PORT", "8000"))
    uvicorn.run("api:app", host=host, port=port, reload=False)
