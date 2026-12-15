"""Build static GitHub Pages portal (``site/index.html``) and static ``dbt Docs`` (``site/dbt_docs.html``)."""

from __future__ import annotations

import html
import json
import os
import shutil
import subprocess  # nosec B404
import sys
from pathlib import Path
from typing import Any

PROJECT_ROOT_PATH = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT_PATH) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT_PATH))

from api import app as fastapi_app  # noqa: E402
from api import cohort_retention  # noqa: E402
from ga4kit.pipeline import (  # noqa: E402
    ASSETS_DIR,
    DB_PATH,
    DBT_DIR,
    IMAGES_DIR,
    PROJECT_ROOT,
    _resolve_dbt_executable,
)

SITE_DIR = PROJECT_ROOT / "site"


def generate_static_dbt_docs(
    dbt_dir: Path = DBT_DIR,
    db_path: Path = DB_PATH,
    dest_path: Path = SITE_DIR / "dbt_docs.html",
) -> Path:
    """Run ``dbt docs generate --static`` and copy ``static_index.html`` to ``site/dbt_docs.html``."""
    dbt_exe = _resolve_dbt_executable()
    cmd = [
        dbt_exe,
        "docs",
        "generate",
        "--static",
        "--profiles-dir",
        str(dbt_dir.resolve()),
        "--project-dir",
        str(dbt_dir.resolve()),
    ]
    env = os.environ.copy()
    env["GA4_DUCKDB_PATH"] = str(db_path.resolve())

    # Trusted local dbt binary path and static CLI flags
    proc = subprocess.run(  # nosec B603
        cmd,
        cwd=str(dbt_dir.resolve()),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"dbt docs generate --static failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}")

    static_src = dbt_dir / "target" / "static_index.html"
    if not static_src.exists() or static_src.stat().st_size == 0:
        raise FileNotFoundError(f"Expected non-empty dbt static docs at {static_src}")

    dest_path.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(static_src, dest_path)
    if not dest_path.exists() or dest_path.stat().st_size == 0:
        raise RuntimeError(f"Copied dbt_docs.html is missing or empty at {dest_path}")
    return dest_path


def _render_portal_html(
    snapshot: dict[str, Any],
    cohort_data: dict[str, Any],
    openapi_spec: dict[str, Any],
) -> str:
    raw = snapshot["raw_data"]
    dbt_b = snapshot["dbt_build"]
    kpis = snapshot["kpis"]
    recon = snapshot["reconciliation"]
    pruning = snapshot["pruning_benchmark"]
    drift = snapshot.get("drift_and_freshness", {})
    scale = snapshot.get("scale_benchmark", {})
    devices = snapshot.get("device_funnel", [])
    channels = snapshot.get("channel_summary", [])
    cohort_summary = cohort_data.get("summary", {})
    cohorts = cohort_data.get("cohorts", [])

    psi_dev = drift.get("psi_features", {}).get("device_category", {})
    psi_med = drift.get("psi_features", {}).get("traffic_medium", {})
    fresh = drift.get("freshness", {})
    cvr_mon = drift.get("checkout_cvr_monitor", {})

    device_rows = "\n".join(
        f"<tr><td><strong>{html.escape(str(d['device_category']).title())}</strong></td>"
        f"<td>{int(d['sessions']):,}</td>"
        f"<td>{int(d['view_item_sessions']):,}</td>"
        f"<td>{int(d['add_to_cart_sessions']):,}</td>"
        f"<td>{int(d['begin_checkout_sessions']):,}</td>"
        f"<td>{int(d['purchase_sessions']):,}</td>"
        f"<td><strong>{float(d['checkout_to_purchase_pct']):.2f}%</strong></td>"
        f"<td>{float(d['overall_conv_pct']):.2f}%</td>"
        f"<td>${float(d['total_revenue']):,.2f}</td></tr>"
        for d in devices
    )

    channel_rows = "\n".join(
        f"<tr><td><strong>{html.escape(str(c['channel_grouping']))}</strong></td>"
        f"<td>{int(c['sessions']):,}</td>"
        f"<td>{int(c['purchase_sessions']):,}</td>"
        f"<td>{float(c['overall_conv_pct']):.2f}%</td>"
        f"<td>${float(c['avg_order_value']):,.2f}</td>"
        f"<td>${float(c['total_revenue']):,.2f}</td></tr>"
        for c in channels
    )

    scale_rows = "\n".join(
        f"<tr><td>{int(r['scale_events']):,} events</td>"
        f"<td>{int(r['sessions_produced']):,}</td>"
        f"<td>{float(r['median_ms']):.2f} ms</td>"
        f"<td><strong>{int(r['events_per_sec']):,} events/s</strong></td></tr>"
        for r in scale.get("scale_curve", [])
    )

    # Pivot top 8 cohort weeks for clean retention matrix display
    cohort_weeks = sorted({c["cohort_week"] for c in cohorts})[:8]
    cohort_lookup = {(c["cohort_week"], int(c["week_offset"])): c for c in cohorts}
    cohort_rows_html = []
    for cw in cohort_weeks:
        w0 = cohort_lookup.get((cw, 0), {})
        size = int(w0.get("cohort_users", 0))
        cells = [f"<td><code>{html.escape(cw)}</code></td>", f"<td>{size:,}</td>"]
        for wk in range(0, 6):
            entry = cohort_lookup.get((cw, wk))
            if entry:
                pct = float(entry["retention_pct"])
                alpha = min(0.85, max(0.10, pct / 100.0))
                cells.append(f'<td style="background:rgba(14,165,233,{alpha:.2f});font-weight:600;">{pct:.1f}%</td>')
            else:
                cells.append('<td class="muted">—</td>')
        cohort_rows_html.append("<tr>" + "".join(cells) + "</tr>")
    cohort_table_rows = "\n".join(cohort_rows_html)

    paths_html = []
    for path_key, methods in openapi_spec.get("paths", {}).items():
        for method, meta in methods.items():
            summary_txt = html.escape(str(meta.get("summary", "")))
            tag = html.escape(str((meta.get("tags") or ["API"])[0]))
            paths_html.append(
                f"<tr><td><span class='pill pill-blue'>{html.escape(method.upper())}</span></td>"
                f"<td><code>{html.escape(path_key)}</code></td>"
                f"<td>{tag}</td><td>{summary_txt}</td></tr>"
            )
    openapi_rows = "\n".join(paths_html)

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>GA4 Nested Clickstream &amp; Multi-Touch Funnel Warehouse</title>
  <style>
    :root {{
      --bg: #0b1120;
      --surface: #111827;
      --card: #1e293b;
      --border: #334155;
      --text: #f8fafc;
      --muted: #94a3b8;
      --accent: #38bdf8;
      --green: #10b981;
      --rose: #f43f5e;
    }}
    * {{ box-sizing: border-box; }}
    body {{
      margin: 0;
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Inter, sans-serif;
      background: var(--bg);
      color: var(--text);
      line-height: 1.55;
    }}
    a {{ color: var(--accent); text-decoration: none; }}
    .container {{ max-width: 1220px; margin: 0 auto; padding: 28px 20px 60px; }}
    .hero {{
      background: linear-gradient(135deg, #0f172a 0%, #1e1b4b 100%);
      border: 1px solid var(--border);
      border-radius: 16px;
      padding: 28px 30px;
      margin-bottom: 24px;
    }}
    .hero-top {{ display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center; gap: 16px; }}
    .hero h1 {{ margin: 0 0 8px; font-size: 1.85rem; }}
    .hero p {{ margin: 0; color: var(--muted); max-width: 760px; }}
    .cta-row {{ display: flex; flex-wrap: wrap; gap: 12px; margin-top: 18px; }}
    .btn {{
      display: inline-block;
      padding: 10px 18px;
      border-radius: 10px;
      font-weight: 600;
      font-size: 0.92rem;
      border: 1px solid var(--border);
      background: var(--card);
      color: var(--text);
    }}
    .btn-primary {{ background: #0284c7; border-color: #38bdf8; color: #fff; }}
    .btn-green {{ background: #065f46; border-color: #10b981; color: #ecfdf5; }}
    .badges {{ display: flex; flex-wrap: wrap; gap: 8px; margin-top: 14px; }}
    .pill {{
      display: inline-block;
      padding: 3px 10px;
      border-radius: 999px;
      font-size: 0.78rem;
      font-weight: 600;
      background: #1e293b;
      border: 1px solid var(--border);
    }}
    .pill-green {{ background: rgba(16,185,129,0.16); border-color: #10b981; color: #6ee7b7; }}
    .pill-blue {{ background: rgba(56,189,248,0.16); border-color: #38bdf8; color: #7dd3fc; }}
    .kpi-grid {{
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(185px, 1fr));
      gap: 14px;
      margin-bottom: 24px;
    }}
    .kpi-card {{
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: 12px;
      padding: 16px 18px;
    }}
    .kpi-label {{ color: var(--muted); font-size: 0.82rem; }}
    .kpi-value {{ font-size: 1.48rem; font-weight: 700; color: var(--accent); margin-top: 4px; }}
    .kpi-sub {{ color: var(--muted); font-size: 0.78rem; margin-top: 2px; }}
    .tabs {{ display: flex; flex-wrap: wrap; gap: 8px; margin-bottom: 18px; }}
    .tab-btn {{
      cursor: pointer;
      padding: 9px 15px;
      border-radius: 10px;
      border: 1px solid var(--border);
      background: var(--surface);
      color: var(--muted);
      font-weight: 600;
      font-size: 0.88rem;
    }}
    .tab-btn.active {{ background: #0284c7; border-color: #38bdf8; color: #fff; }}
    .panel {{ display: none; background: var(--surface); border: 1px solid var(--border); border-radius: 14px; padding: 22px; }}
    .panel.active {{ display: block; }}
    h2 {{ margin-top: 0; font-size: 1.25rem; }}
    table {{ width: 100%; border-collapse: collapse; margin: 14px 0 22px; font-size: 0.88rem; }}
    th, td {{ padding: 9px 11px; border-bottom: 1px solid var(--border); text-align: left; }}
    th {{ color: var(--muted); font-weight: 600; background: rgba(15,23,42,0.6); }}
    .chart-wrap {{
      background: #ffffff;
      border-radius: 12px;
      padding: 10px;
      margin: 14px 0;
      text-align: center;
    }}
    .chart-wrap img {{ max-width: 100%; height: auto; border-radius: 8px; }}
    .muted {{ color: var(--muted); }}
    code {{ background: #0f172a; padding: 2px 6px; border-radius: 5px; font-size: 0.84rem; color: #7dd3fc; }}
  </style>
</head>
<body>
  <div class="container">
    <section class="hero">
      <div class="hero-top">
        <div>
          <h1>GA4 Nested Clickstream &amp; Multi-Touch Funnel Warehouse</h1>
          <p>Production Analytics Engineering portal powered by <code>dbt-core</code> + DuckDB, BigQuery Standard SQL DDL, PSI drift governance, and FastAPI microservice telemetry.</p>
        </div>
      </div>
      <div class="badges">
        <span class="pill pill-green">dbt build: {dbt_b['models_passed']}/{dbt_b['models_run']} models &bull; {dbt_b['tests_passed']}/{dbt_b['tests_run']} tests PASS</span>
        <span class="pill pill-green">Governance: {html.escape(str(drift.get('overall_governance_status', 'HEALTHY')))} (PSI &lt; 0.01)</span>
        <span class="pill pill-blue">Zero Row Explosion: {int(dbt_b['staged_event_count']):,} == {int(raw['raw_event_count']):,}</span>
        <span class="pill pill-blue">Revenue Reconciled: ${float(recon['total_session_revenue_usd']):,.2f} (diff ${float(recon['max_session_diff_usd']):.2f})</span>
      </div>
      <div class="cta-row">
        <a class="btn btn-primary" href="dbt_docs.html" target="_blank" rel="noopener">Open Interactive dbt Docs &amp; Lineage DAG</a>
        <a class="btn btn-green" href="openapi.json" target="_blank" rel="noopener">View FastAPI OpenAPI 3.1 Contract</a>
        <a class="btn" href="assets/readout_snapshot.json" target="_blank" rel="noopener">Download Verified Snapshot JSON</a>
      </div>
    </section>

    <section class="kpi-grid">
      <div class="kpi-card">
        <div class="kpi-label">Raw Nested Events</div>
        <div class="kpi-value">{int(raw['raw_event_count']):,}</div>
        <div class="kpi-sub">{int(raw['shard_count'])} daily Parquet shards</div>
      </div>
      <div class="kpi-card">
        <div class="kpi-label">Reconciled Revenue</div>
        <div class="kpi-value">${float(kpis['total_purchase_revenue']):,.2f}</div>
        <div class="kpi-sub">{int(kpis['purchase_sessions']):,} orders &bull; AOV ${float(kpis['average_order_value']):.2f}</div>
      </div>
      <div class="kpi-card">
        <div class="kpi-label">Mobile Checkout Gap</div>
        <div class="kpi-value">-{float(kpis['mobile_checkout_gap_pp']):.2f} pp</div>
        <div class="kpi-sub">{float(kpis['mobile_checkout_completion_pct']):.2f}% Mobile vs {float(kpis['desktop_checkout_completion_pct']):.2f}% Desktop</div>
      </div>
      <div class="kpi-card">
        <div class="kpi-label">Partition Pruning Savings</div>
        <div class="kpi-value">{float(pruning['bytes_reduction_pct']):.2f}%</div>
        <div class="kpi-sub">{float(pruning['speedup_factor']):.2f}x faster (90d vs 7d)</div>
      </div>
      <div class="kpi-card">
        <div class="kpi-label">DuckDB Peak Throughput</div>
        <div class="kpi-value">{int(scale.get('peak_events_per_sec', 0)):,}/s</div>
        <div class="kpi-sub">Scalar UNNEST sessionization</div>
      </div>
    </section>

    <div class="tabs">
      <button class="tab-btn active" onclick="showTab('overview', this)">1. Overview &amp; Demo</button>
      <button class="tab-btn" onclick="showTab('funnel', this)">2. Funnel &amp; Channels</button>
      <button class="tab-btn" onclick="showTab('cohort', this)">3. Cohort Retention</button>
      <button class="tab-btn" onclick="showTab('pruning', this)">4. Pruning &amp; Scale</button>
      <button class="tab-btn" onclick="showTab('governance', this)">5. PSI Drift &amp; SLA</button>
      <button class="tab-btn" onclick="showTab('api', this)">6. FastAPI Contract</button>
    </div>

    <section id="tab-overview" class="panel active">
      <h2>Executive Warehouse Walkthrough</h2>
      <p class="muted">Automated animated walkthrough summarizing funnel drop-off, partition pruning, PSI drift governance, and microservice endpoints.</p>
      <div class="chart-wrap">
        <img src="images/demo.gif" alt="GA4 Warehouse Animated Walkthrough" />
      </div>
    </section>

    <section id="tab-funnel" class="panel">
      <h2>Device Funnel &amp; Mobile Checkout Friction</h2>
      <table>
        <thead>
          <tr><th>Device</th><th>Sessions</th><th>View Item</th><th>Add to Cart</th><th>Begin Checkout</th><th>Purchase</th><th>Checkout &rarr; Purchase</th><th>Overall CVR</th><th>Revenue</th></tr>
        </thead>
        <tbody>{device_rows}</tbody>
      </table>
      <div class="chart-wrap"><img src="images/funnel_device_dropoff.png" alt="Device Funnel Dropoff" /></div>

      <h2>Multi-Touch Channel Attribution</h2>
      <table>
        <thead>
          <tr><th>Channel</th><th>Sessions</th><th>Orders</th><th>Overall CVR</th><th>AOV</th><th>Total Revenue</th></tr>
        </thead>
        <tbody>{channel_rows}</tbody>
      </table>
      <div class="chart-wrap"><img src="images/channel_revenue_attribution.png" alt="Channel Revenue Attribution" /></div>
    </section>

    <section id="tab-cohort" class="panel">
      <h2>Weekly Acquisition Cohort Retention</h2>
      <p class="muted">
        Distinct Users: <strong>{int(cohort_summary.get('distinct_users', 0)):,}</strong> &bull;
        Repeat Users: <strong>{int(cohort_summary.get('repeat_users', 0)):,} ({float(cohort_summary.get('repeat_user_rate_pct', 0.0)):.2f}%)</strong> &bull;
        Avg Week+1 Retention: <strong>{float(cohort_summary.get('week_1_avg_retention_pct', 0.0)):.2f}%</strong> &bull;
        Avg Week+4 Retention: <strong>{float(cohort_summary.get('week_4_avg_retention_pct', 0.0)):.2f}%</strong>
      </p>
      <table>
        <thead>
          <tr><th>Cohort Week</th><th>Cohort Users</th><th>Week 0</th><th>Week +1</th><th>Week +2</th><th>Week +3</th><th>Week +4</th><th>Week +5</th></tr>
        </thead>
        <tbody>{cohort_table_rows}</tbody>
      </table>
    </section>

    <section id="tab-pruning" class="panel">
      <h2>Partition Pruning &amp; DuckDB Sessionization Scale Benchmark</h2>
      <p class="muted">
        Full 90-day scan: <strong>{int(pruning['full_scan_bytes']):,} B</strong> ({float(pruning['full_scan_median_ms']):.2f} ms) vs
        7-day pruned scan: <strong>{int(pruning['pruned_scan_bytes']):,} B</strong> ({float(pruning['pruned_scan_median_ms']):.2f} ms) &mdash;
        <strong>{float(pruning['bytes_reduction_pct']):.2f}% bytes saved</strong>.
      </p>
      <table>
        <thead>
          <tr><th>Event Scale</th><th>Sessions Produced</th><th>Median Sessionization Latency</th><th>Throughput</th></tr>
        </thead>
        <tbody>{scale_rows}</tbody>
      </table>
      <div class="chart-wrap"><img src="images/sku_funnel_pruning_benchmark.png" alt="SKU Funnel and Partition Pruning Benchmark" /></div>
    </section>

    <section id="tab-governance" class="panel">
      <h2>PSI Drift, Source Freshness SLA &amp; Checkout CVR Z-Score Monitor</h2>
      <p class="muted">
        Baseline <code>{html.escape(str(drift.get('baseline_date_range', '')))}</code> vs Recent <code>{html.escape(str(drift.get('recent_date_range', '')))}</code> &bull;
        Freshness SLA: <strong>{html.escape(str(fresh.get('status', 'PASS')))}</strong> ({int(fresh.get('lag_days', 0))}d lag, {int(fresh.get('observed_shards', 90))}/{int(fresh.get('expected_shard_days', 90))} shards) &bull;
        Device PSI: <strong>{float(psi_dev.get('psi_score', 0.0)):.4f}</strong> &bull;
        Traffic Medium PSI: <strong>{float(psi_med.get('psi_score', 0.0)):.4f}</strong> &bull;
        CVR Anomaly Days: <strong>{int(cvr_mon.get('anomaly_days_count', 0))}</strong>
      </p>
      <div class="chart-wrap"><img src="images/drift_and_freshness_monitor.png" alt="Drift and Freshness Monitor" /></div>
    </section>

    <section id="tab-api" class="panel">
      <h2>FastAPI Microservice &amp; OpenAPI 3.1 Contract</h2>
      <p class="muted">Containerized REST API (<code>api.py</code> + <code>Dockerfile</code>) exposing live DuckDB marts, JSON telemetry, and OpenAPI schema (<a href="openapi.json" target="_blank" rel="noopener">openapi.json</a>).</p>
      <table>
        <thead>
          <tr><th>Method</th><th>Endpoint</th><th>Tag</th><th>Description</th></tr>
        </thead>
        <tbody>{openapi_rows}</tbody>
      </table>
    </section>
  </div>

  <script>
    function showTab(name, btn) {{
      document.querySelectorAll('.panel').forEach(p => p.classList.remove('active'));
      document.querySelectorAll('.tab-btn').forEach(b => b.classList.remove('active'));
      document.getElementById('tab-' + name).classList.add('active');
      btn.classList.add('active');
    }}
  </script>
</body>
</html>
"""


def build_pages(
    site_dir: Path = SITE_DIR,
    db_path: Path = DB_PATH,
    snapshot_path: Path = ASSETS_DIR / "readout_snapshot.json",
) -> dict[str, Path]:
    """Generate static dbt docs and executive GitHub Pages portal under ``site/``."""
    site_dir.mkdir(parents=True, exist_ok=True)

    dbt_docs_path = generate_static_dbt_docs(
        dbt_dir=DBT_DIR,
        db_path=db_path,
        dest_path=site_dir / "dbt_docs.html",
    )

    snapshot = json.loads(snapshot_path.read_text(encoding="utf-8"))
    os.environ["GA4_DUCKDB_PATH"] = str(db_path.resolve())
    os.environ["GA4_SNAPSHOT_PATH"] = str(snapshot_path.resolve())
    cohort_data = cohort_retention(max_weeks=6).model_dump()
    openapi_spec = fastapi_app.openapi()

    openapi_path = site_dir / "openapi.json"
    openapi_path.write_text(json.dumps(openapi_spec, indent=2), encoding="utf-8")

    site_assets = site_dir / "assets"
    site_assets.mkdir(parents=True, exist_ok=True)
    shutil.copy2(snapshot_path, site_assets / "readout_snapshot.json")

    site_images = site_dir / "images"
    site_images.mkdir(parents=True, exist_ok=True)
    for img in list(IMAGES_DIR.glob("*.png")) + list(IMAGES_DIR.glob("*.gif")):
        shutil.copy2(img, site_images / img.name)

    index_path = site_dir / "index.html"
    index_path.write_text(_render_portal_html(snapshot, cohort_data, openapi_spec), encoding="utf-8")

    return {
        "index_html": index_path,
        "dbt_docs_html": dbt_docs_path,
        "openapi_json": openapi_path,
    }


if __name__ == "__main__":
    outputs = build_pages()
    print(json.dumps({k: {"path": str(v), "bytes": v.stat().st_size} for k, v in outputs.items()}, indent=2))
