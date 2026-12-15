"""Production governance, PSI distribution drift, source freshness, and CVR Z-score monitoring."""

from __future__ import annotations

import math
from datetime import date, datetime
from pathlib import Path
from typing import Any, Literal, Mapping

import duckdb
import matplotlib

matplotlib.use("Agg")
import matplotlib.dates as mdates
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from pydantic import BaseModel, Field

plt.rcParams["text.parse_math"] = False
plt.rcParams["font.sans-serif"] = ["DejaVu Sans", "Arial", "Segoe UI"]
plt.rcParams["axes.edgecolor"] = "#CBD5E1"
plt.rcParams["axes.linewidth"] = 0.8

PSI_STABLE_MAX = 0.10
PSI_MODERATE_MAX = 0.25
CVR_Z_WARNING = 2.0
CVR_Z_ALERT = 3.0


class PSIBucketDetail(BaseModel):
    """Category-level share comparison between baseline and recent windows."""

    category: str
    baseline_count: int
    recent_count: int
    baseline_pct: float
    recent_pct: float
    delta_pp: float
    psi_contribution: float


class PSIFeatureReport(BaseModel):
    """Population Stability Index (PSI) summary for one categorical dimension."""

    feature: str
    psi_score: float = Field(ge=0.0)
    status: Literal["Stable", "Moderate", "Drift Alert"]
    baseline_total: int
    recent_total: int
    buckets: list[PSIBucketDetail]


class FreshnessReport(BaseModel):
    """Source freshness & daily shard completeness SLA assessment."""

    min_event_date: str
    max_event_date: str
    reference_date: str
    freshness_mode: str
    lag_days: int = Field(ge=0)
    sla_max_lag_days: int = Field(ge=0)
    sla_passed: bool
    status: Literal["PASS", "FAIL"]
    expected_shard_days: int = Field(ge=0)
    observed_shards: int = Field(ge=0)
    missing_shard_days: int = Field(ge=0)
    latest_shard_events: int = Field(ge=0)


class DailyCVRPoint(BaseModel):
    """Daily checkout conversion rate and Z-score observation."""

    session_date: str
    sessions: int
    begin_checkout_sessions: int
    purchase_sessions: int
    checkout_cvr_pct: float
    z_score: float
    window_role: Literal["history", "baseline_60d", "recent_14d"]
    is_anomaly: bool


class CVRAnomalyReport(BaseModel):
    """Daily checkout conversion control-band & Z-score monitoring report."""

    baseline_mean_pct: float
    baseline_std_pct: float
    lower_2sigma_pct: float
    upper_2sigma_pct: float
    lower_3sigma_pct: float
    upper_3sigma_pct: float
    latest_date: str
    latest_checkout_cvr_pct: float
    latest_z_score: float
    max_abs_z_recent_14d: float
    anomaly_days_count: int
    status: Literal["Normal", "Warning", "Anomaly Alert"]
    daily_series: list[DailyCVRPoint]


class DriftAndFreshnessReport(BaseModel):
    """Unified governance snapshot for PSI drift, freshness SLA, and CVR Z-score."""

    recent_window_days: int
    baseline_window_days: int
    baseline_date_range: str
    recent_date_range: str
    overall_governance_status: Literal["HEALTHY", "WARNING", "ALERT"]
    psi_thresholds: dict[str, float]
    psi_features: dict[str, PSIFeatureReport]
    freshness: FreshnessReport
    checkout_cvr_monitor: CVRAnomalyReport


def classify_psi(psi_score: float) -> Literal["Stable", "Moderate", "Drift Alert"]:
    """Classify PSI score into Stable (<0.10), Moderate (0.10-0.25), or Drift Alert (>0.25)."""
    if psi_score < PSI_STABLE_MAX:
        return "Stable"
    if psi_score <= PSI_MODERATE_MAX:
        return "Moderate"
    return "Drift Alert"


def compute_psi(
    baseline_counts: Mapping[str, float | int],
    recent_counts: Mapping[str, float | int],
    eps: float = 1e-6,
) -> float:
    """Compute Population Stability Index (PSI) across two categorical count/proportion maps."""
    categories = sorted(set(baseline_counts.keys()) | set(recent_counts.keys()))
    if not categories:
        return 0.0

    base_total = float(sum(max(float(baseline_counts.get(c, 0.0)), 0.0) for c in categories))
    rec_total = float(sum(max(float(recent_counts.get(c, 0.0)), 0.0) for c in categories))
    if base_total <= 0.0 or rec_total <= 0.0:
        return 0.0

    psi_total = 0.0
    for cat in categories:
        p_base = float(baseline_counts.get(cat, 0.0)) / base_total
        p_rec = float(recent_counts.get(cat, 0.0)) / rec_total
        if math.isclose(p_base, p_rec, rel_tol=0.0, abs_tol=1e-12):
            continue
        p_base_s = max(p_base, eps)
        p_rec_s = max(p_rec, eps)
        psi_total += (p_rec_s - p_base_s) * math.log(p_rec_s / p_base_s)

    return round(max(psi_total, 0.0), 6)


def evaluate_categorical_psi(
    feature: str,
    baseline_counts: Mapping[str, int],
    recent_counts: Mapping[str, int],
    eps: float = 1e-6,
) -> PSIFeatureReport:
    """Build a detailed PSI feature report with bucket-level attribution."""
    categories = sorted(set(baseline_counts.keys()) | set(recent_counts.keys()))
    base_total = int(sum(baseline_counts.values()))
    rec_total = int(sum(recent_counts.values()))

    buckets: list[PSIBucketDetail] = []
    psi_total = 0.0
    for cat in categories:
        b_cnt = int(baseline_counts.get(cat, 0))
        r_cnt = int(recent_counts.get(cat, 0))
        p_base = (b_cnt / base_total) if base_total > 0 else 0.0
        p_rec = (r_cnt / rec_total) if rec_total > 0 else 0.0

        if math.isclose(p_base, p_rec, rel_tol=0.0, abs_tol=1e-12):
            contrib = 0.0
        else:
            p_b_s = max(p_base, eps)
            p_r_s = max(p_rec, eps)
            contrib = (p_r_s - p_b_s) * math.log(p_r_s / p_b_s)
        psi_total += contrib

        buckets.append(
            PSIBucketDetail(
                category=cat,
                baseline_count=b_cnt,
                recent_count=r_cnt,
                baseline_pct=round(p_base * 100.0, 2),
                recent_pct=round(p_rec * 100.0, 2),
                delta_pp=round((p_rec - p_base) * 100.0, 2),
                psi_contribution=round(max(contrib, 0.0), 6),
            )
        )

    psi_rounded = round(max(psi_total, 0.0), 6)
    return PSIFeatureReport(
        feature=feature,
        psi_score=psi_rounded,
        status=classify_psi(psi_rounded),
        baseline_total=base_total,
        recent_total=rec_total,
        buckets=buckets,
    )


def _parse_date_value(value: date | datetime | str) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    s = str(value).strip()
    if len(s) == 8 and s.isdigit():
        return datetime.strptime(s, "%Y%m%d").date()
    return date.fromisoformat(s[:10])


def evaluate_source_freshness(
    min_event_date: date | str,
    max_event_date: date | str,
    observed_shards: int,
    latest_shard_events: int,
    reference_date: date | str | None = None,
    sla_max_lag_days: int = 2,
) -> FreshnessReport:
    """Evaluate max_event_date lag and contiguous daily shard completeness against SLA."""
    min_d = _parse_date_value(min_event_date)
    max_d = _parse_date_value(max_event_date)

    if reference_date is None:
        ref_d = max_d
        freshness_mode = "historical_watermark_anchor"
    else:
        ref_d = _parse_date_value(reference_date)
        freshness_mode = "explicit_reference_date"

    lag_days = max((ref_d - max_d).days, 0)
    expected_days = max((max_d - min_d).days + 1, 1)
    missing_days = max(expected_days - observed_shards, 0)
    sla_passed = (lag_days <= sla_max_lag_days) and (missing_days == 0) and (latest_shard_events > 0)

    return FreshnessReport(
        min_event_date=min_d.isoformat(),
        max_event_date=max_d.isoformat(),
        reference_date=ref_d.isoformat(),
        freshness_mode=freshness_mode,
        lag_days=lag_days,
        sla_max_lag_days=sla_max_lag_days,
        sla_passed=sla_passed,
        status="PASS" if sla_passed else "FAIL",
        expected_shard_days=expected_days,
        observed_shards=observed_shards,
        missing_shard_days=missing_days,
        latest_shard_events=latest_shard_events,
    )


def run_drift_and_freshness_monitoring(
    db_path: Path,
    recent_days: int = 14,
    baseline_days: int = 60,
    sla_max_lag_days: int = 2,
    reference_date: date | str | None = None,
) -> DriftAndFreshnessReport:
    """Query DuckDB warehouse marts and raw shards for PSI drift, freshness, and CVR Z-scores."""
    con = duckdb.connect(str(db_path), read_only=True)
    try:
        freshness_row = con.execute(
            """
            SELECT
                MIN(event_date) AS min_event_date,
                MAX(event_date) AS max_event_date,
                COUNT(DISTINCT event_date) AS observed_shards
            FROM raw_ga4.events
            """
        ).fetchone()
        min_raw_date, max_raw_date, observed_shards = freshness_row[0], freshness_row[1], int(freshness_row[2])

        latest_shard_events = int(
            con.execute(
                "SELECT COUNT(*) FROM raw_ga4.events WHERE event_date = ?",
                [max_raw_date],
            ).fetchone()[0]
        )

        sessions_df = con.execute(
            """
            SELECT
                session_date::DATE AS session_date,
                device_category,
                traffic_medium,
                has_begin_checkout,
                has_purchase
            FROM main_marts.fct_ga4_sessions
            ORDER BY session_date
            """
        ).df()
    finally:
        con.close()

    freshness = evaluate_source_freshness(
        min_event_date=min_raw_date,
        max_event_date=max_raw_date,
        observed_shards=observed_shards,
        latest_shard_events=latest_shard_events,
        reference_date=reference_date,
        sla_max_lag_days=sla_max_lag_days,
    )

    sessions_df["session_date"] = pd.to_datetime(sessions_df["session_date"]).dt.date
    max_sess_date = sessions_df["session_date"].max()
    recent_start = pd.Timestamp(max_sess_date) - pd.Timedelta(days=recent_days - 1)
    baseline_end = recent_start - pd.Timedelta(days=1)
    baseline_start = baseline_end - pd.Timedelta(days=baseline_days - 1)

    rec_start_d = recent_start.date()
    base_end_d = baseline_end.date()
    base_start_d = baseline_start.date()

    recent_df = sessions_df[sessions_df["session_date"] >= rec_start_d]
    baseline_df = sessions_df[
        (sessions_df["session_date"] >= base_start_d) & (sessions_df["session_date"] <= base_end_d)
    ]

    psi_features: dict[str, PSIFeatureReport] = {}
    for col in ("device_category", "traffic_medium"):
        base_counts = {str(k): int(v) for k, v in baseline_df[col].value_counts().to_dict().items()}
        rec_counts = {str(k): int(v) for k, v in recent_df[col].value_counts().to_dict().items()}
        psi_features[col] = evaluate_categorical_psi(col, base_counts, rec_counts)

    # Daily checkout conversion rate & Z-score against 60-day baseline control band
    daily_df = (
        sessions_df.groupby("session_date", as_index=False)
        .agg(
            sessions=("session_date", "count"),
            begin_checkout_sessions=("has_begin_checkout", "sum"),
            purchase_sessions=("has_purchase", "sum"),
        )
        .sort_values("session_date")
    )
    daily_df["checkout_cvr_pct"] = np.where(
        daily_df["begin_checkout_sessions"] > 0,
        daily_df["purchase_sessions"] * 100.0 / daily_df["begin_checkout_sessions"],
        0.0,
    )

    base_daily = daily_df[
        (daily_df["session_date"] >= base_start_d) & (daily_df["session_date"] <= base_end_d)
    ]
    mu = float(base_daily["checkout_cvr_pct"].mean()) if not base_daily.empty else float(daily_df["checkout_cvr_pct"].mean())
    sigma = float(base_daily["checkout_cvr_pct"].std(ddof=1)) if len(base_daily) > 1 else 0.0

    daily_points: list[DailyCVRPoint] = []
    for _, row in daily_df.iterrows():
        d_val: date = row["session_date"]
        cvr = float(row["checkout_cvr_pct"])
        z = ((cvr - mu) / sigma) if sigma > 0 else 0.0
        if d_val >= rec_start_d:
            role: Literal["history", "baseline_60d", "recent_14d"] = "recent_14d"
        elif base_start_d <= d_val <= base_end_d:
            role = "baseline_60d"
        else:
            role = "history"
        daily_points.append(
            DailyCVRPoint(
                session_date=d_val.isoformat(),
                sessions=int(row["sessions"]),
                begin_checkout_sessions=int(row["begin_checkout_sessions"]),
                purchase_sessions=int(row["purchase_sessions"]),
                checkout_cvr_pct=round(cvr, 2),
                z_score=round(z, 2),
                window_role=role,
                is_anomaly=abs(z) > CVR_Z_ALERT,
            )
        )

    recent_points = [p for p in daily_points if p.window_role == "recent_14d"]
    latest_pt = daily_points[-1]
    max_abs_z_recent = max((abs(p.z_score) for p in recent_points), default=0.0)
    anomaly_days = sum(1 for p in recent_points if abs(p.z_score) > CVR_Z_ALERT)

    if anomaly_days > 0 or abs(latest_pt.z_score) > CVR_Z_ALERT:
        cvr_status: Literal["Normal", "Warning", "Anomaly Alert"] = "Anomaly Alert"
    elif max_abs_z_recent > CVR_Z_WARNING:
        cvr_status = "Warning"
    else:
        cvr_status = "Normal"

    cvr_report = CVRAnomalyReport(
        baseline_mean_pct=round(mu, 2),
        baseline_std_pct=round(sigma, 2),
        lower_2sigma_pct=round(max(mu - 2.0 * sigma, 0.0), 2),
        upper_2sigma_pct=round(min(mu + 2.0 * sigma, 100.0), 2),
        lower_3sigma_pct=round(max(mu - 3.0 * sigma, 0.0), 2),
        upper_3sigma_pct=round(min(mu + 3.0 * sigma, 100.0), 2),
        latest_date=latest_pt.session_date,
        latest_checkout_cvr_pct=latest_pt.checkout_cvr_pct,
        latest_z_score=latest_pt.z_score,
        max_abs_z_recent_14d=round(max_abs_z_recent, 2),
        anomaly_days_count=anomaly_days,
        status=cvr_status,
        daily_series=daily_points,
    )

    has_psi_alert = any(r.status == "Drift Alert" for r in psi_features.values())
    has_psi_warn = any(r.status == "Moderate" for r in psi_features.values())
    if not freshness.sla_passed or has_psi_alert or cvr_status == "Anomaly Alert":
        overall: Literal["HEALTHY", "WARNING", "ALERT"] = "ALERT"
    elif has_psi_warn or cvr_status == "Warning":
        overall = "WARNING"
    else:
        overall = "HEALTHY"

    return DriftAndFreshnessReport(
        recent_window_days=recent_days,
        baseline_window_days=baseline_days,
        baseline_date_range=f"{base_start_d.isoformat()} to {base_end_d.isoformat()}",
        recent_date_range=f"{rec_start_d.isoformat()} to {max_sess_date.isoformat()}",
        overall_governance_status=overall,
        psi_thresholds={"stable_lt": PSI_STABLE_MAX, "moderate_le": PSI_MODERATE_MAX},
        psi_features=psi_features,
        freshness=freshness,
        checkout_cvr_monitor=cvr_report,
    )


def render_drift_and_freshness_chart(
    report: DriftAndFreshnessReport | dict[str, Any],
    output_path: Path,
) -> Path:
    """Render PSI stability + daily checkout CVR Z-score control chart with zero label overlaps."""
    if isinstance(report, dict):
        report = DriftAndFreshnessReport.model_validate(report)

    output_path.parent.mkdir(parents=True, exist_ok=True)
    fig, (ax1, ax2) = plt.subplots(
        1,
        2,
        figsize=(14.2, 5.8),
        gridspec_kw={"width_ratios": [0.95, 1.35]},
    )

    # ------------------------------------------------------------------
    # Left panel: Feature PSI Scores vs Production Thresholds
    # ------------------------------------------------------------------
    feat_names = ["device_category", "traffic_medium"]
    feat_labels = ["Device Category\n(3 buckets)", "Traffic Medium\n(5 buckets)"]
    psi_vals = [report.psi_features[f].psi_score for f in feat_names]
    statuses = [report.psi_features[f].status for f in feat_names]

    bar_colors = [
        "#059669" if s == "Stable" else ("#D97706" if s == "Moderate" else "#DC2626")
        for s in statuses
    ]
    x_pos = np.arange(len(feat_names))
    bars = ax1.bar(x_pos, psi_vals, width=0.42, color=bar_colors, edgecolor="white", linewidth=1.0, zorder=3)

    ax1.axhspan(0.0, PSI_STABLE_MAX, color="#ECFDF5", alpha=0.55, zorder=0)
    ax1.axhspan(PSI_STABLE_MAX, PSI_MODERATE_MAX, color="#FEF3C7", alpha=0.45, zorder=0)
    ax1.axhspan(PSI_MODERATE_MAX, 0.32, color="#FFE4E6", alpha=0.45, zorder=0)

    ax1.axhline(PSI_STABLE_MAX, color="#D97706", linestyle="--", linewidth=1.3, zorder=2)
    ax1.axhline(PSI_MODERATE_MAX, color="#DC2626", linestyle="--", linewidth=1.3, zorder=2)

    ax1.text(1.38, PSI_STABLE_MAX + 0.005, "Moderate Threshold (0.10)", ha="right", va="bottom", fontsize=8.3, color="#B45309", fontweight="bold")
    ax1.text(1.38, PSI_MODERATE_MAX + 0.005, "Drift Alert Threshold (0.25)", ha="right", va="bottom", fontsize=8.3, color="#B91C1C", fontweight="bold")

    for b, val, status in zip(bars, psi_vals, statuses):
        ax1.text(
            b.get_x() + b.get_width() / 2,
            val + 0.012,
            f"PSI = {val:.4f}\n[{status}]",
            ha="center",
            va="bottom",
            fontsize=9.0,
            fontweight="bold",
            color="#0F172A",
        )

    ax1.set_xticks(x_pos)
    ax1.set_xticklabels(feat_labels, fontsize=9.5)
    ax1.set_xlim(-0.48, 1.45)
    ax1.set_ylim(0.0, 0.31)
    ax1.set_ylabel("Population Stability Index (PSI)", fontsize=10, fontweight="bold")
    ax1.set_title(
        f"Feature PSI: Recent {report.recent_window_days}d vs {report.baseline_window_days}d Baseline",
        fontsize=11.2,
        fontweight="bold",
        pad=12,
    )
    ax1.grid(axis="y", linestyle=":", alpha=0.4, zorder=1)
    ax1.spines[["top", "right"]].set_visible(False)

    # ------------------------------------------------------------------
    # Right panel: Daily Checkout CVR Control Chart & Z-Score Bands
    # ------------------------------------------------------------------
    cvr = report.checkout_cvr_monitor
    dates = [pd.to_datetime(p.session_date) for p in cvr.daily_series]
    vals = [p.checkout_cvr_pct for p in cvr.daily_series]
    roles = [p.window_role for p in cvr.daily_series]

    rec_dates = [d for d, r in zip(dates, roles) if r == "recent_14d"]
    if rec_dates:
        ax2.axvspan(rec_dates[0], rec_dates[-1], color="#EFF6FF", alpha=0.85, zorder=0, label="Recent 14d Window")

    ax2.axhspan(cvr.lower_2sigma_pct, cvr.upper_2sigma_pct, color="#D1FAE5", alpha=0.45, zorder=1, label=f"2-Sigma Band ({cvr.lower_2sigma_pct:.1f}%-{cvr.upper_2sigma_pct:.1f}%)")
    ax2.axhline(cvr.baseline_mean_pct, color="#047857", linestyle="-", linewidth=1.4, zorder=2, label=f"60d Mean ({cvr.baseline_mean_pct:.1f}%)")
    ax2.axhline(cvr.upper_2sigma_pct, color="#059669", linestyle="--", linewidth=1.0, alpha=0.75, zorder=2)
    ax2.axhline(cvr.lower_2sigma_pct, color="#059669", linestyle="--", linewidth=1.0, alpha=0.75, zorder=2)

    ax2.plot(dates, vals, color="#1D4ED8", linewidth=1.65, marker="o", markersize=3.2, zorder=3, label="Daily Checkout CVR")

    # Highlight latest point
    ax2.scatter([dates[-1]], [vals[-1]], color="#0F172A", s=48, zorder=4)

    fresh = report.freshness
    badge_text = (
        f"Freshness SLA: {fresh.status} ({fresh.lag_days}d lag, {fresh.observed_shards}/{fresh.expected_shard_days} shards)\n"
        f"Latest ({cvr.latest_date}): {cvr.latest_checkout_cvr_pct:.1f}% (Z = {cvr.latest_z_score:+.2f})\n"
        f"Max |Z| (14d): {cvr.max_abs_z_recent_14d:.2f} | Status: {cvr.status}"
    )
    ax2.text(
        0.02,
        0.96,
        badge_text,
        transform=ax2.transAxes,
        ha="left",
        va="top",
        fontsize=8.3,
        color="#0F172A",
        bbox=dict(boxstyle="round,pad=0.38", facecolor="#FFFFFF", edgecolor="#CBD5E1", alpha=0.95),
        zorder=5,
    )

    y_min = max(0.0, min(min(vals), cvr.lower_3sigma_pct) - 10.0)
    y_max = min(100.0, max(max(vals), cvr.upper_3sigma_pct) + 22.0)
    ax2.set_ylim(y_min, y_max)
    ax2.xaxis.set_major_locator(mdates.DayLocator(interval=15))
    ax2.xaxis.set_major_formatter(mdates.DateFormatter("%b %d"))
    ax2.set_ylabel("Checkout -> Purchase CVR (%)", fontsize=10, fontweight="bold")
    ax2.set_title("Daily Checkout CVR Control Band & Source Freshness SLA", fontsize=11.2, fontweight="bold", pad=12)
    ax2.grid(axis="y", linestyle=":", alpha=0.4)
    ax2.spines[["top", "right"]].set_visible(False)
    ax2.legend(loc="lower left", fontsize=8.0, frameon=True, facecolor="white", edgecolor="#E2E8F0", ncol=2)

    fig.suptitle(
        f"Production Governance & Drift Monitor (Overall: {report.overall_governance_status} | Watermark: {fresh.max_event_date})",
        fontsize=12.8,
        fontweight="bold",
        y=0.985,
    )
    fig.tight_layout(rect=[0, 0, 1, 0.94])
    fig.savefig(output_path, dpi=180)
    plt.close(fig)
    return output_path
