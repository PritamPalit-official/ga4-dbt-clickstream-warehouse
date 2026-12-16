"""Safe read-only SQL Copilot & optional BigQuery Sandbox integration for GA4 Clickstream Marts."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import duckdb
import httpx
import pandas as pd

_FORBIDDEN_SQL_RE = re.compile(
    r"\b(DROP|DELETE|INSERT|UPDATE|ALTER|CREATE|REPLACE|TRUNCATE|ATTACH|DETACH|COPY|EXPORT|IMPORT|PRAGMA|CALL|GRANT|REVOKE)\b",
    re.IGNORECASE,
)

PRESET_WAREHOUSE_QUESTIONS: dict[str, dict[str, str]] = {
    "Mobile vs. Desktop conversion & checkout drop-off": {
        "explanation": "Compares view-to-cart, cart-to-checkout, checkout completion, and realized revenue across device categories.",
        "sql": (
            "SELECT\n"
            "  device_category,\n"
            "  COUNT(*) AS sessions,\n"
            "  ROUND(100.0 * SUM(has_add_to_cart) / NULLIF(COUNT(*), 0), 2) AS cart_rate_pct,\n"
            "  ROUND(100.0 * SUM(has_begin_checkout) / NULLIF(COUNT(*), 0), 2) AS checkout_rate_pct,\n"
            "  ROUND(100.0 * SUM(has_purchase) / NULLIF(COUNT(*), 0), 2) AS session_cvr_pct,\n"
            "  ROUND(100.0 * SUM(has_purchase) / NULLIF(SUM(has_begin_checkout), 0), 2) AS checkout_completion_pct,\n"
            "  ROUND(SUM(purchase_revenue), 2) AS total_revenue_usd\n"
            "FROM main_marts.fct_ga4_sessions\n"
            "GROUP BY device_category\n"
            "ORDER BY total_revenue_usd DESC"
        ),
    },
    "Top acquisition channels by revenue & ARPS": {
        "explanation": "Ranks acquisition channels by session volume, purchase conversion rate, total revenue, and average revenue per session.",
        "sql": (
            "SELECT\n"
            "  channel_grouping,\n"
            "  COUNT(*) AS sessions,\n"
            "  SUM(has_purchase) AS purchases,\n"
            "  ROUND(100.0 * SUM(has_purchase) / NULLIF(COUNT(*), 0), 2) AS cvr_pct,\n"
            "  ROUND(SUM(purchase_revenue), 2) AS revenue_usd,\n"
            "  ROUND(SUM(purchase_revenue) / NULLIF(COUNT(*), 0), 2) AS arps_usd\n"
            "FROM main_marts.fct_ga4_sessions\n"
            "GROUP BY channel_grouping\n"
            "ORDER BY revenue_usd DESC"
        ),
    },
    "Product categories ranked by item revenue & cart-to-purchase efficiency": {
        "explanation": "Aggregates SKU-level funnel metrics from fct_item_funnel to pinpoint category revenue and abandonment.",
        "sql": (
            "SELECT\n"
            "  item_category,\n"
            "  COUNT(*) AS sku_count,\n"
            "  SUM(view_sessions) AS total_views,\n"
            "  SUM(add_to_cart_sessions) AS total_carts,\n"
            "  SUM(purchase_sessions) AS total_purchases,\n"
            "  ROUND(100.0 * SUM(purchase_sessions) / NULLIF(SUM(add_to_cart_sessions), 0), 2) AS cart_to_buy_pct,\n"
            "  ROUND(SUM(total_item_revenue), 2) AS category_revenue_usd\n"
            "FROM main_marts.fct_item_funnel\n"
            "GROUP BY item_category\n"
            "ORDER BY category_revenue_usd DESC"
        ),
    },
    "Daily session volume, purchase count & revenue trend (last 14 days)": {
        "explanation": "Tracks recent 14-day session traffic, purchases, and daily realized revenue.",
        "sql": (
            "SELECT\n"
            "  session_date,\n"
            "  COUNT(*) AS sessions,\n"
            "  SUM(has_purchase) AS purchases,\n"
            "  ROUND(100.0 * SUM(has_purchase) / NULLIF(COUNT(*), 0), 2) AS cvr_pct,\n"
            "  ROUND(SUM(purchase_revenue), 2) AS revenue_usd\n"
            "FROM main_marts.fct_ga4_sessions\n"
            "GROUP BY session_date\n"
            "ORDER BY session_date DESC\n"
            "LIMIT 14"
        ),
    },
    "Country x Device conversion matrix": {
        "explanation": "Slices session conversion and revenue across top geographic markets and device types.",
        "sql": (
            "SELECT\n"
            "  geo_country,\n"
            "  device_category,\n"
            "  COUNT(*) AS sessions,\n"
            "  ROUND(100.0 * SUM(has_purchase) / NULLIF(COUNT(*), 0), 2) AS cvr_pct,\n"
            "  ROUND(SUM(purchase_revenue), 2) AS revenue_usd\n"
            "FROM main_marts.fct_ga4_sessions\n"
            "GROUP BY geo_country, device_category\n"
            "ORDER BY revenue_usd DESC\n"
            "LIMIT 20"
        ),
    },
}


def safe_read_secret(key: str) -> Any:
    """Safely read a Streamlit secret without failing when secrets.toml is absent."""
    try:
        import streamlit as st

        return st.secrets.get(key)
    except Exception:
        return None


def validate_readonly_sql(sql: str) -> tuple[bool, str]:
    """Ensure SQL is a single read-only SELECT or CTE query."""
    cleaned = sql.strip().rstrip(";").strip()
    if not cleaned:
        return False, "SQL query cannot be empty."
    if ";" in cleaned:
        return False, "Only a single read-only SQL statement is allowed."
    if not re.match(r"^(SELECT|WITH)\b", cleaned, flags=re.IGNORECASE):
        return False, "Only read-only SELECT or WITH queries are permitted."
    match = _FORBIDDEN_SQL_RE.search(cleaned)
    if match:
        return False, f"Blocked non-read-only keyword: {match.group(1).upper()}"
    return True, cleaned


def run_readonly_duckdb_sql(
    sql: str,
    db_path: Path | str,
    max_rows: int = 500,
) -> tuple[pd.DataFrame, str | None]:
    """Execute a validated read-only query against DuckDB and return results capped to max_rows."""
    ok, msg = validate_readonly_sql(sql)
    if not ok:
        return pd.DataFrame(), msg

    con = duckdb.connect(str(db_path), read_only=True)
    try:
        wrapped_sql = f"SELECT * FROM ({msg}) AS _copilot_sub LIMIT {int(max_rows)}"  # nosec B608
        df = con.execute(wrapped_sql).df()
        return df, None
    except Exception as exc:
        return pd.DataFrame(), f"DuckDB execution error: {exc}"
    finally:
        con.close()


def _translate_via_gemini(question: str, api_key: str) -> str | None:
    """Optionally translate natural language into DuckDB SQL via Gemini REST API."""
    prompt = (
        "Convert this analytics question into ONE valid read-only DuckDB SELECT or WITH SQL query.\n"
        "Available tables:\n"
        "1. main_marts.fct_ga4_sessions(user_session_key, user_pseudo_id, session_date, "
        "device_category, channel_grouping, traffic_source, traffic_medium, geo_country, "
        "total_events, has_view_item, has_add_to_cart, has_begin_checkout, has_purchase, purchase_revenue)\n"
        "2. main_marts.fct_item_funnel(item_id, item_name, item_category, item_brand, view_sessions, "
        "add_to_cart_sessions, begin_checkout_sessions, purchase_sessions, total_item_revenue)\n"
        "Return ONLY raw SQL without markdown fences.\n"
        f"Question: {question}"
    )
    url = "https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent"
    try:
        resp = httpx.post(
            url,
            params={"key": api_key},
            json={"contents": [{"parts": [{"text": prompt}]}]},
            timeout=10.0,
        )
        resp.raise_for_status()
        text = resp.json()["candidates"][0]["content"]["parts"][0]["text"].strip()
        text = re.sub(r"^```(?:sql)?\s*|\s*```$", "", text, flags=re.IGNORECASE | re.DOTALL).strip()
        ok, cleaned = validate_readonly_sql(text)
        return cleaned if ok else None
    except Exception:
        return None


def resolve_warehouse_question(question: str, api_key: str | None = None) -> dict[str, str]:
    """Resolve an analyst natural-language prompt into a verified read-only SQL query."""
    q_clean = question.strip()
    if q_clean in PRESET_WAREHOUSE_QUESTIONS:
        item = PRESET_WAREHOUSE_QUESTIONS[q_clean]
        return {"mode": "Preset Template", "sql": item["sql"], "explanation": item["explanation"]}

    if api_key:
        llm_sql = _translate_via_gemini(q_clean, api_key)
        if llm_sql:
            return {
                "mode": "Gemini NL-to-SQL",
                "sql": llm_sql,
                "explanation": f"Generated read-only DuckDB query for: {q_clean}",
            }

    lower = q_clean.lower()
    if any(k in lower for k in ("category", "sku", "item", "product", "brand")):
        key = "Product categories ranked by item revenue & cart-to-purchase efficiency"
    elif any(k in lower for k in ("channel", "source", "medium", "acquisition", "arps", "roas")):
        key = "Top acquisition channels by revenue & ARPS"
    elif any(k in lower for k in ("daily", "trend", "day", "date", "time", "series")):
        key = "Daily session volume, purchase count & revenue trend (last 14 days)"
    elif any(k in lower for k in ("country", "geo", "region", "market")):
        key = "Country x Device conversion matrix"
    else:
        key = "Mobile vs. Desktop conversion & checkout drop-off"

    item = PRESET_WAREHOUSE_QUESTIONS[key]
    return {
        "mode": "Deterministic Warehouse Router",
        "sql": item["sql"],
        "explanation": f"Matched '{key}' — {item['explanation']}",
    }


def build_bigquery_live_sql(start_suffix: str = "20201101", end_suffix: str = "20201107") -> str:
    """Return partition-pruned BigQuery Standard SQL for the GA4 public sample table."""
    safe_start = re.sub(r"[^0-9]", "", start_suffix) or "20201101"
    safe_end = re.sub(r"[^0-9]", "", end_suffix) or "20201107"
    template = (
        "SELECT\n"
        "  device.category AS device_category,\n"
        "  COUNT(DISTINCT CONCAT(user_pseudo_id, '_', CAST((SELECT value.int_value FROM UNNEST(event_params) WHERE key = 'ga_session_id') AS STRING))) AS sessions,\n"
        "  COUNTIF(event_name = 'purchase') AS purchases,\n"
        "  ROUND(SUM(COALESCE(ecommerce.purchase_revenue, 0)), 2) AS revenue_usd\n"
        "FROM `bigquery-public-data.ga4_obfuscated_sample_ecommerce.events_*`\n"
        "WHERE _TABLE_SUFFIX BETWEEN '__START__' AND '__END__'\n"
        "GROUP BY device_category\n"
        "ORDER BY revenue_usd DESC;"
    )
    return template.replace("__START__", safe_start).replace("__END__", safe_end)


def get_bigquery_connection_status() -> dict[str, Any]:
    """Report whether gcp_service_account secret and google-cloud-bigquery package are available."""
    sa_info = safe_read_secret("gcp_service_account")
    try:
        import google.cloud.bigquery  # type: ignore  # noqa: F401

        has_pkg = True
    except Exception:
        has_pkg = False

    gemini_configured = bool(safe_read_secret("GEMINI_API_KEY"))
    return {
        "gcp_secret_configured": bool(sa_info),
        "bigquery_sdk_installed": has_pkg,
        "gemini_secret_configured": gemini_configured,
    }
