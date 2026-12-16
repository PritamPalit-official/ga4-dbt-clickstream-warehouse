"""Interactive Streamlit BI & Warehouse Explorer for GA4 Nested Clickstream Warehouse."""

from __future__ import annotations

import json
import tempfile
from pathlib import Path

import duckdb
import pandas as pd
import streamlit as st

from ga4kit.copilot import (
    PRESET_WAREHOUSE_QUESTIONS,
    build_bigquery_live_sql,
    get_bigquery_connection_status,
    resolve_warehouse_question,
    run_readonly_duckdb_sql,
    safe_read_secret,
)
from ga4kit.ingest import ingest_jsonl_to_duckdb, parse_ga4_jsonl_text
from ga4kit.pipeline import DB_PATH, PROJECT_ROOT, run_dbt_build, run_pipeline

SNAPSHOT_PATH = PROJECT_ROOT / "assets" / "readout_snapshot.json"
BQ_SQL_PATH = PROJECT_ROOT / "sql" / "bigquery_ga4_production.sql"
SAMPLE_JSONL_PATH = PROJECT_ROOT / "data" / "fixtures" / "ga4_bigquery_sample.jsonl"
JSONL_PREVIEW_DB = PROJECT_ROOT / "data" / "ga4_jsonl_preview.duckdb"

st.set_page_config(
    page_title="GA4 Clickstream & Funnel Warehouse",
    page_icon="📊",
    layout="wide",
)

st.title("GA4 Nested Clickstream & Multi-Touch Funnel Warehouse")
st.caption("dbt-core + DuckDB local warehouse with BigQuery production DDL, scalar UNNEST, and partition-pruning telemetry")


@st.cache_data(ttl=120)
def load_snapshot() -> dict:
    if not SNAPSHOT_PATH.exists():
        return {}
    return json.loads(SNAPSHOT_PATH.read_text(encoding="utf-8"))


@st.cache_data(ttl=120)
def load_mart_tables(db_file: str = str(DB_PATH)) -> tuple[pd.DataFrame, pd.DataFrame]:
    con = duckdb.connect(db_file, read_only=True)
    try:
        sessions = con.execute("SELECT * FROM main_marts.fct_ga4_sessions").df()
        items = con.execute("SELECT * FROM main_marts.fct_item_funnel ORDER BY total_item_revenue DESC").df()
    finally:
        con.close()
    sessions["session_date"] = pd.to_datetime(sessions["session_date"])
    return sessions, items


def _warehouse_ready(db_file: Path) -> bool:
    if not db_file.exists():
        return False
    con = duckdb.connect(str(db_file), read_only=True)
    try:
        cnt = con.execute(
            """
            SELECT COUNT(*) FROM information_schema.tables
            WHERE table_schema = 'main_marts'
              AND table_name IN ('fct_ga4_sessions', 'fct_item_funnel')
            """
        ).fetchone()[0]
        return int(cnt) == 2
    except Exception:
        return False
    finally:
        con.close()


with st.sidebar:
    st.header("Warehouse Controls")
    data_source_mode = st.radio(
        "Active Data Source",
        options=["Warehouse Parquet Shards (60k)", "BigQuery GA4 JSONL Adapter"],
        index=0,
    )
    if st.button("Rebuild Warehouse (dbt build)", type="primary"):
        with st.spinner("Running GA4 simulator + dbt/DuckDB build + pruning benchmark..."):
            run_pipeline(
                force_regenerate=True,
                allow_sql_fallback=True,
                include_scale_benchmark=False,
                include_demo_gif=False,
            )
            load_snapshot.clear()
            load_mart_tables.clear()
        st.rerun()

if not _warehouse_ready(DB_PATH) or not SNAPSHOT_PATH.exists():
    with st.spinner("First-time setup: building GA4 Clickstream DuckDB warehouse & materializing marts..."):
        run_pipeline(
            force_regenerate=True,
            allow_sql_fallback=True,
            include_scale_benchmark=False,
            include_demo_gif=False,
        )
        load_snapshot.clear()
        load_mart_tables.clear()

snapshot = load_snapshot()
if data_source_mode == "BigQuery GA4 JSONL Adapter" and JSONL_PREVIEW_DB.exists():
    sessions_df, items_df = load_mart_tables(str(JSONL_PREVIEW_DB))
    st.info("Viewing isolated BigQuery GA4 JSONL preview warehouse (`data/ga4_jsonl_preview.duckdb`).")
else:
    sessions_df, items_df = load_mart_tables(str(DB_PATH))

with st.sidebar:
    st.subheader("Interactive Filters")
    min_d = sessions_df["session_date"].min().date()
    max_d = sessions_df["session_date"].max().date()
    date_range = st.date_input("Session Date Range", value=(min_d, max_d), min_value=min_d, max_value=max_d)

    all_devices = sorted(sessions_df["device_category"].unique().tolist())
    sel_devices = st.multiselect("Device Category", options=all_devices, default=all_devices)

    all_channels = sorted(sessions_df["channel_grouping"].unique().tolist())
    sel_channels = st.multiselect("Acquisition Channel", options=all_channels, default=all_channels)

    all_cats = sorted(items_df["item_category"].unique().tolist())
    sel_cats = st.multiselect("Product Category (SKU Funnel)", options=all_cats, default=all_cats)

if isinstance(date_range, (list, tuple)) and len(date_range) == 2:
    start_d, end_d = pd.Timestamp(date_range[0]), pd.Timestamp(date_range[1])
else:
    start_d, end_d = sessions_df["session_date"].min(), sessions_df["session_date"].max()

filtered = sessions_df[
    (sessions_df["session_date"] >= start_d)
    & (sessions_df["session_date"] <= end_d)
    & (sessions_df["device_category"].isin(sel_devices))
    & (sessions_df["channel_grouping"].isin(sel_channels))
]

filtered_items = items_df[items_df["item_category"].isin(sel_cats)]

# Top KPI Cards
total_sess = len(filtered)
view_sess = int(filtered["has_view_item"].sum())
cart_sess = int(filtered["has_add_to_cart"].sum())
chk_sess = int(filtered["has_begin_checkout"].sum())
purch_sess = int(filtered["has_purchase"].sum())
total_rev = float(filtered["purchase_revenue"].sum())
cvr = (purch_sess * 100.0 / total_sess) if total_sess else 0.0
chk_comp = (purch_sess * 100.0 / chk_sess) if chk_sess else 0.0
pruning = snapshot.get("pruning_benchmark", {})

c1, c2, c3, c4, c5, c6 = st.columns(6)
c1.metric("Raw Nested Events", f"{snapshot['raw_data']['raw_event_count']:,}")
c2.metric("Filtered Sessions", f"{total_sess:,}")
c3.metric("Purchase Revenue", f"${total_rev:,.2f}")
c4.metric("Session CVR", f"{cvr:.2f}%")
c5.metric("Checkout Completion", f"{chk_comp:.2f}%")
c6.metric("Pruning Bytes Saved", f"{pruning.get('bytes_reduction_pct', 0):.1f}%")

tab1, tab2, tab3, tab4, tab5, tab6, tab7 = st.tabs(
    [
        "1. Funnel & Mobile Friction",
        "2. Channel & Daily Trends",
        "3. SKU Item Funnel",
        "4. Governance & PSI Drift Monitor",
        "5. dbt Governance & BigQuery SQL",
        "6. BigQuery JSONL Upload & Scale",
        "7. SQL Copilot & Live BigQuery",
    ]
)

with tab1:
    st.subheader("Device-Level Funnel Conversion & Checkout Drop-off")
    if not filtered.empty:
        dev_summary = (
            filtered.groupby("device_category", as_index=False)
            .agg(
                sessions=("user_session_key", "count"),
                view_item=("has_view_item", "sum"),
                add_to_cart=("has_add_to_cart", "sum"),
                begin_checkout=("has_begin_checkout", "sum"),
                purchase=("has_purchase", "sum"),
                revenue=("purchase_revenue", "sum"),
            )
            .sort_values("sessions", ascending=False)
        )
        dev_summary["session_to_purchase_pct"] = (dev_summary["purchase"] * 100.0 / dev_summary["sessions"]).round(2)
        dev_summary["checkout_to_purchase_pct"] = (
            dev_summary["purchase"] * 100.0 / dev_summary["begin_checkout"].replace(0, pd.NA)
        ).round(2)
        st.dataframe(dev_summary, hide_index=True)

        funnel_chart_df = dev_summary.set_index("device_category")[
            ["sessions", "view_item", "add_to_cart", "begin_checkout", "purchase"]
        ]
        st.bar_chart(funnel_chart_df)

    img1 = PROJECT_ROOT / "images" / "funnel_device_dropoff.png"
    if img1.exists():
        st.image(str(img1), caption="Warehouse-wide GA4 Funnel & Mobile Checkout Drop-off")

with tab2:
    st.subheader("Acquisition Channel Attribution & Daily Revenue Trend")
    if not filtered.empty:
        ch_summary = (
            filtered.groupby("channel_grouping", as_index=False)
            .agg(
                sessions=("user_session_key", "count"),
                purchases=("has_purchase", "sum"),
                revenue=("purchase_revenue", "sum"),
                avg_engagement_sec=("total_engagement_time_msec", lambda s: round(s.mean() / 1000.0, 2)),
            )
            .sort_values("revenue", ascending=False)
        )
        ch_summary["conversion_pct"] = (ch_summary["purchases"] * 100.0 / ch_summary["sessions"]).round(2)
        ch_summary["aov_usd"] = (ch_summary["revenue"] / ch_summary["purchases"].replace(0, pd.NA)).round(2)
        st.dataframe(ch_summary, hide_index=True)

        daily_trend = (
            filtered.groupby("session_date", as_index=False)
            .agg(sessions=("user_session_key", "count"), revenue=("purchase_revenue", "sum"))
            .set_index("session_date")
        )
        col_a, col_b = st.columns(2)
        with col_a:
            st.markdown("**Daily Purchase Revenue (USD)**")
            st.line_chart(daily_trend["revenue"])
        with col_b:
            st.markdown("**Daily Sessions**")
            st.line_chart(daily_trend["sessions"])

with tab3:
    st.subheader("SKU-Level Funnel (Unnested `items` Array)")
    st.dataframe(filtered_items, hide_index=True)
    if not filtered_items.empty:
        st.bar_chart(filtered_items.set_index("item_name")["total_item_revenue"])

with tab4:
    st.subheader("Production Governance, PSI Distribution Drift & Freshness SLA")
    drift_info = snapshot.get("drift_and_freshness", {})
    if not drift_info:
        st.info("Governance telemetry not found in snapshot. Click **Rebuild Warehouse (dbt build)** in the sidebar.")
    else:
        freshness = drift_info.get("freshness", {})
        psi_features = drift_info.get("psi_features", {})
        cvr_mon = drift_info.get("checkout_cvr_monitor", {})

        dev_psi = psi_features.get("device_category", {})
        med_psi = psi_features.get("traffic_medium", {})

        g1, g2, g3, g4 = st.columns(4)
        g1.metric(
            "Overall Governance",
            drift_info.get("overall_governance_status", "N/A"),
            help="HEALTHY when Freshness SLA passes, PSI < 0.10, and CVR |Z| <= 2.0",
        )
        g2.metric(
            "Device PSI (14d vs 60d)",
            f"{dev_psi.get('psi_score', 0.0):.4f}",
            dev_psi.get("status", "N/A"),
        )
        g3.metric(
            "Traffic Medium PSI (14d vs 60d)",
            f"{med_psi.get('psi_score', 0.0):.4f}",
            med_psi.get("status", "N/A"),
        )
        g4.metric(
            "Source Freshness SLA",
            freshness.get("status", "N/A"),
            f"Lag: {freshness.get('lag_days', 0)}d (max {freshness.get('sla_max_lag_days', 2)}d)",
        )

        st.markdown(
            f"**Evaluation Windows:** Baseline `{drift_info.get('baseline_date_range')}` "
            f"({drift_info.get('baseline_window_days')}d) vs Recent `{drift_info.get('recent_date_range')}` "
            f"({drift_info.get('recent_window_days')}d) | **Watermark:** `{freshness.get('max_event_date')}` "
            f"(`{freshness.get('observed_shards')}/{freshness.get('expected_shard_days')}` shards)"
        )

        col_l, col_r = st.columns(2)
        with col_l:
            st.markdown("**`device_category` PSI Bucket Breakdown**")
            if dev_psi.get("buckets"):
                st.dataframe(pd.DataFrame(dev_psi["buckets"]), hide_index=True)
        with col_r:
            st.markdown("**`traffic_medium` PSI Bucket Breakdown**")
            if med_psi.get("buckets"):
                st.dataframe(pd.DataFrame(med_psi["buckets"]), hide_index=True)

        st.markdown("**Daily Checkout Conversion Rate & Control Bands (Mean +/- 2-Sigma)**")
        daily_series = cvr_mon.get("daily_series", [])
        if daily_series:
            cvr_df = pd.DataFrame(daily_series)
            cvr_df["session_date"] = pd.to_datetime(cvr_df["session_date"])
            cvr_df["mean_60d_pct"] = cvr_mon.get("baseline_mean_pct", 0.0)
            cvr_df["upper_2sigma_pct"] = cvr_mon.get("upper_2sigma_pct", 0.0)
            cvr_df["lower_2sigma_pct"] = cvr_mon.get("lower_2sigma_pct", 0.0)
            chart_df = cvr_df.set_index("session_date")[
                ["checkout_cvr_pct", "mean_60d_pct", "upper_2sigma_pct", "lower_2sigma_pct"]
            ]
            st.line_chart(chart_df)

        img4 = PROJECT_ROOT / "images" / "drift_and_freshness_monitor.png"
        if img4.exists():
            st.image(str(img4), caption="PSI Drift Thresholds & Daily Checkout CVR Control Monitor")

with tab5:
    st.subheader("dbt Build Verification, Reconciliation & Partition Pruning")
    dbt_info = snapshot.get("dbt_build", {})
    recon = snapshot.get("reconciliation", {})

    col1, col2 = st.columns(2)
    with col1:
        st.markdown("**dbt Execution Summary**")
        st.json(
            {
                "command": dbt_info.get("command"),
                "models_passed": f"{dbt_info.get('models_passed')}/{dbt_info.get('models_run')}",
                "tests_passed": f"{dbt_info.get('tests_passed')}/{dbt_info.get('tests_run')}",
                "staged_event_count": dbt_info.get("staged_event_count"),
                "zero_row_explosion_verified": dbt_info.get("zero_row_explosion_verified"),
                "reconciliation": recon,
            }
        )
    with col2:
        st.markdown("**Partition Pruning Benchmark (90 Daily Shards vs 7-Day Incremental)**")
        st.json(pruning)

    if dbt_info.get("test_details"):
        st.markdown("**dbt Schema & Singular Test Results**")
        st.dataframe(pd.DataFrame(dbt_info["test_details"]), hide_index=True)

    if BQ_SQL_PATH.exists():
        st.markdown("**Production BigQuery SQL (`sql/bigquery_ga4_production.sql`)**")
        st.code(BQ_SQL_PATH.read_text(encoding="utf-8"), language="sql")

with tab6:
    st.subheader("BigQuery GA4 JSONL Adapter & Scale Benchmark")
    st.markdown(
        "Upload a nested BigQuery GA4 export `.jsonl` file (with repeated `event_params`, `items`, `device`, "
        "`traffic_source`, and `ecommerce` structs) or run the built-in sample fixture into an isolated DuckDB preview."
    )

    uploaded_jsonl = st.file_uploader("Upload BigQuery GA4 JSONL Export", type=["jsonl", "json"])
    use_sample = st.button("Load Sample BigQuery JSONL Fixture & Run dbt build")

    jsonl_text: str | None = None
    if uploaded_jsonl is not None:
        jsonl_text = uploaded_jsonl.getvalue().decode("utf-8")
    elif use_sample and SAMPLE_JSONL_PATH.exists():
        jsonl_text = SAMPLE_JSONL_PATH.read_text(encoding="utf-8")

    if jsonl_text:
        try:
            records, skipped = parse_ga4_jsonl_text(jsonl_text, strict=False)
            st.success(f"Normalized {len(records)} nested GA4 events cleanly (skipped={skipped}).")
            preview_rows = [
                {
                    "event_date": r["event_date"],
                    "event_timestamp": r["event_timestamp"],
                    "event_name": r["event_name"],
                    "user_pseudo_id": r["user_pseudo_id"],
                    "device_category": r["device"]["category"],
                    "traffic_medium": r["traffic_source"]["medium"],
                    "items_count": len(r["items"]),
                    "purchase_revenue": r["ecommerce"]["purchase_revenue"],
                }
                for r in records
            ]
            st.dataframe(pd.DataFrame(preview_rows), hide_index=True)

            if uploaded_jsonl is not None or use_sample:
                with tempfile.TemporaryDirectory() as tmp_dir:
                    temp_jsonl = Path(tmp_dir) / "uploaded_preview.jsonl"
                    temp_jsonl.write_text(jsonl_text, encoding="utf-8")
                    stats = ingest_jsonl_to_duckdb([temp_jsonl], db_path=JSONL_PREVIEW_DB)
                    dbt_res = run_dbt_build(db_path=JSONL_PREVIEW_DB, command="build", allow_sql_fallback=True)
                load_mart_tables.clear()
                st.json({"ingest_stats": stats, "dbt_build": {"models_passed": dbt_res["models_passed"], "tests_passed": dbt_res["tests_passed"]}})
        except Exception as exc:
            st.error(f"Failed to normalize JSONL input: {exc}")

    scale_info = snapshot.get("scale_benchmark", {})
    if scale_info:
        st.markdown("**DuckDB Scalar-UNNEST Sessionization Throughput Benchmark**")
        if scale_info.get("scale_curve"):
            st.dataframe(pd.DataFrame(scale_info["scale_curve"]), hide_index=True)

with tab7:
    st.subheader("Ask-Your-Warehouse SQL Copilot & Live BigQuery Connector")
    active_db_file = str(JSONL_PREVIEW_DB) if (data_source_mode == "BigQuery GA4 JSONL Adapter" and JSONL_PREVIEW_DB.exists()) else str(DB_PATH)
    conn_status = get_bigquery_connection_status()

    s1, s2, s3 = st.columns(3)
    s1.metric("Execution Engine", "DuckDB Read-Only Sandbox", "Write Statements Blocked")
    s2.metric("Gemini NL-to-SQL Key", "Configured" if conn_status["gemini_secret_configured"] else "Deterministic Router", "st.secrets['GEMINI_API_KEY']")
    s3.metric("Live BigQuery Secret", "Connected" if conn_status["gcp_secret_configured"] else "Local Warehouse Fallback", "st.secrets['gcp_service_account']")

    preset_choice = st.selectbox(
        "Quick Analytical Question",
        options=list(PRESET_WAREHOUSE_QUESTIONS.keys()),
        index=0,
    )
    custom_q = st.text_input(
        "Or ask your warehouse in plain English (optional)",
        placeholder="e.g., Which acquisition channel drives highest ARPS and revenue?",
    )
    prompt_to_run = custom_q.strip() or preset_choice
    gemini_key = safe_read_secret("GEMINI_API_KEY")
    resolved = resolve_warehouse_question(prompt_to_run, api_key=str(gemini_key) if gemini_key else None)

    st.caption(f"Routing Mode: **{resolved['mode']}** — {resolved['explanation']}")
    sql_editor = st.text_area(
        "Read-Only DuckDB SQL Explorer (SELECT / WITH only, capped at 500 rows)",
        value=resolved["sql"],
        height=170,
        key="ga4_copilot_sql",
    )
    res_df, sql_err = run_readonly_duckdb_sql(sql_editor, db_path=active_db_file, max_rows=500)
    if sql_err:
        st.error(sql_err)
    else:
        st.dataframe(res_df, use_container_width=True, hide_index=True)
        st.download_button(
            "Download Copilot Query Result (CSV)",
            data=res_df.to_csv(index=False).encode("utf-8"),
            file_name="ga4_copilot_query_result.csv",
            mime="text/csv",
        )

    with st.expander("Live Google BigQuery Sandbox Setup & _TABLE_SUFFIX Query Preview"):
        b1, b2 = st.columns(2)
        bq_start = b1.text_input("Start Partition Suffix (YYYYMMDD)", value="20201101")
        bq_end = b2.text_input("End Partition Suffix (YYYYMMDD)", value="20201107")
        bq_sql = build_bigquery_live_sql(bq_start, bq_end)
        st.code(bq_sql, language="sql")
        if conn_status["gcp_secret_configured"] and conn_status["bigquery_sdk_installed"]:
            if st.button("Run Live Query on Google BigQuery Sandbox"):
                from google.cloud import bigquery  # type: ignore
                from google.oauth2 import service_account  # type: ignore

                creds = service_account.Credentials.from_service_account_info(dict(safe_read_secret("gcp_service_account")))
                client = bigquery.Client(credentials=creds, project=creds.project_id)
                bq_df = client.query(bq_sql).to_dataframe()
                st.dataframe(bq_df, use_container_width=True, hide_index=True)
        else:
            st.info(
                "Add `[gcp_service_account]` TOML credentials in Streamlit Cloud App Settings -> Secrets "
                "(plus `google-cloud-bigquery` in optional environment) to query live BigQuery directly; "
                "all local DuckDB + dbt marts work with zero external secrets."
            )
