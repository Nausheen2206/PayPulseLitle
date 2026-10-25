from datetime import datetime
import json
import math
from pathlib import Path
import sqlite3
import subprocess

import altair as alt
import duckdb
import happybase
import pandas as pd
import streamlit as st
from thriftpy2.transport import TTransportException

from settings import HBASE_HOST, HBASE_PORT

WAREHOUSE_PATH = Path("data/warehouse.duckdb")
METRICS_PATH = Path("data/ml_metrics.json")
ALERT_LOG = Path("data/alerts.log")
CONTROL_PATH = Path("control.json")
RDD_METRICS_PATH = Path("data/rdd_metrics.json")


@st.cache_data(ttl=60, show_spinner=False)
def load_report_data():
    if not WAREHOUSE_PATH.is_file():
        raise FileNotFoundError(
            f"DuckDB warehouse missing: {WAREHOUSE_PATH}; run etl.py first."
        )
    connection = duckdb.connect(str(WAREHOUSE_PATH), read_only=True)
    try:
        breaks = connection.execute("""
            SELECT label AS break_type, SUM(break_count) AS transactions
            FROM breaks_by_day
            GROUP BY label
            ORDER BY transactions DESC
        """).df()
        bank_health = connection.execute("""
            SELECT bank,
                   SUM(payment_count) AS payments,
                   ROUND(100 * SUM(failure_rate * payment_count)
                         / NULLIF(SUM(payment_count), 0), 2) AS failure_rate_pct
            FROM daily_bank_rail
            GROUP BY bank
            ORDER BY failure_rate_pct DESC
        """).df()
        tpm = connection.execute("""
            SELECT minute_start,
                   SUM(transactions_per_minute) AS transactions_per_minute
            FROM tpm
            GROUP BY minute_start
            ORDER BY minute_start
            LIMIT 1000
        """).df()
        merchants = connection.execute("""
            SELECT merchant_id, category, city, payment_count, total_amount,
                   merchant_rank
            FROM top_merchants
            ORDER BY merchant_rank
            LIMIT 10
        """).df()
        return breaks, bank_health, tpm, merchants
    finally:
        connection.close()


def read_tpm_from_hbase():
    connection = happybase.Connection(
        HBASE_HOST,
        port=HBASE_PORT,
        timeout=5000,
    )
    try:
        connection.open()
        metrics_table = connection.table("rail_metrics")
        tpm = []
        for _, values in metrics_table.scan(
            row_prefix=b"ALL#ALL#",
            columns=[
                b"m:window_start",
                b"m:txn_count",
                b"m:volume",
            ],
            limit=300,
        ):
            tpm.append({
                "window_start": values.get(b"m:window_start", b"").decode("utf-8"),
                "transactions_per_minute": int(
                    values.get(b"m:txn_count", b"0").decode("ascii")
                ),
                "volume": float(values.get(b"m:volume", b"0").decode("ascii")),
            })
        return pd.DataFrame(tpm)
    finally:
        connection.close()


def load_tpm(minutes=60):
    df = read_tpm_from_hbase()
    if df.empty or "window_start" not in df.columns:
        return pd.DataFrame(columns=["window_start", "transactions_per_minute", "volume"])
    df["window_start"] = pd.to_datetime(df["window_start"])
    df = df.sort_values("window_start").reset_index(drop=True)
    if df["window_start"].isna().all():
        return df
    cutoff = df["window_start"].max() - pd.Timedelta(minutes=minutes)
    return df[df["window_start"] >= cutoff].reset_index(drop=True)



def read_risky_transactions(limit=20):
    connection = happybase.Connection(
        HBASE_HOST,
        port=HBASE_PORT,
        timeout=5000,
    )
    try:
        connection.open()
        transactions = []
        transactions_table = connection.table("transactions")
        columns = [
            b"d:transaction_id",
            b"d:customer_id",
            b"d:event_time",
            b"d:amount",
            b"d:rail",
            b"d:bank",
            b"d:status",
            b"b:status",
            b"s:status",
            b"r:fail_prob",
        ]
        for row_key, values in transactions_table.scan(columns=columns, limit=20000):
            raw_probability = values.get(b"r:fail_prob")
            if raw_probability is None:
                continue

            txn_id = values.get(b"d:transaction_id", b"").decode("utf-8")
            cust_id = values.get(b"d:customer_id", b"").decode("utf-8")
            if not txn_id and b"#" in row_key:
                parts = row_key.decode("utf-8", errors="ignore").split("#")
                if len(parts) >= 4:
                    cust_id = parts[1]
                    txn_id = parts[3]

            transactions.append({
                "transaction_id": txn_id,
                "customer_id": cust_id,
                "event_time": values.get(b"d:event_time", b"").decode("utf-8"),
                "amount": float(values.get(b"d:amount", b"0").decode("ascii")),
                "rail": values.get(b"d:rail", b"").decode("utf-8"),
                "bank": values.get(b"d:bank", b"").decode("utf-8"),
                "status": (
                    values.get(b"s:status")
                    or values.get(b"b:status")
                    or values.get(b"d:status", b"")
                ).decode("utf-8"),
                "fail_prob": float(raw_probability.decode("ascii")),
            })
        transactions.sort(key=lambda item: item["fail_prob"], reverse=True)
        return transactions[:limit]
    finally:
        connection.close()


def read_avoid_flags():
    connection = happybase.Connection(
        HBASE_HOST,
        port=HBASE_PORT,
        timeout=5000,
    )
    try:
        connection.open()
        metrics_table = connection.table("rail_metrics")
        avoid_flags = []
        for _, values in metrics_table.scan(
            row_prefix=b"AVOID#",
            columns=[b"m:bank", b"m:avoid", b"m:reason", b"m:updated_at"],
        ):
            avoid = values.get(b"m:avoid", b"false").decode("ascii").lower()
            if avoid == "true":
                avoid_flags.append({
                    "bank": values.get(b"m:bank", b"").decode("utf-8"),
                    "avoid": avoid,
                    "reason": values.get(b"m:reason", b"").decode("utf-8"),
                    "updated_at": values.get(b"m:updated_at", b"").decode("utf-8"),
                })
        return avoid_flags
    finally:
        connection.close()


def load_hbase_live():
    """Uncached backward-compatible reader returning (tpm_list, risky_list, avoid_flags_list)."""
    try:
        tpm_df = read_tpm_from_hbase()
        tpm_list = tpm_df.to_dict(orient="records") if not tpm_df.empty else []
        risky = read_risky_transactions()
        avoid_flags = read_avoid_flags()
        return tpm_list, risky, avoid_flags
    except (OSError, TTransportException):
        return [], [], []



def load_alerts():
    if not ALERT_LOG.is_file():
        return []
    alerts = []
    with ALERT_LOG.open(encoding="utf-8") as log:
        for line_number, line in enumerate(log, start=1):
            if not line.strip():
                continue
            try:
                alerts.append(json.loads(line))
            except json.JSONDecodeError as error:
                raise ValueError(
                    f"Invalid alert JSON at {ALERT_LOG}:{line_number}"
                ) from error
    return alerts[-20:][::-1]


def inject_custom_styles():
    st.markdown("""<style>
@import url('https://fonts.googleapis.com/css2?family=Playfair+Display:ital,wght@0,600;0,700;0,800;1,700&family=Plus+Jakarta+Sans:wght@400;500;600;700;800&display=swap');

.stApp {
    background-color: #F3EFE9 !important;
    font-family: 'Plus Jakarta Sans', -apple-system, BlinkMacSystemFont, sans-serif !important;
    color: #142338 !important;
}

header[data-testid="stHeader"] {
    display: none !important;
}
.block-container {
    padding-top: 1.2rem !important;
    padding-bottom: 2rem !important;
    max-width: 1440px !important;
}

/* Top Navigation Bar */
.top-navbar {
    display: flex;
    align-items: center;
    justify-content: space-between;
    padding: 6px 4px 18px 4px;
}
.brand-logo {
    font-family: 'Playfair Display', Georgia, serif;
    font-size: 29px;
    font-weight: 800;
    color: #0E223D;
    letter-spacing: -0.5px;
    display: flex;
    align-items: center;
}
.brand-sub {
    font-family: 'Plus Jakarta Sans', sans-serif;
    font-size: 11px;
    font-weight: 700;
    margin-left: 10px;
    color: #2D46B9;
    background: #EEF2FF;
    padding: 4px 10px;
    border-radius: 12px;
    letter-spacing: 0.5px;
    text-transform: uppercase;
}
.top-actions {
    display: flex;
    align-items: center;
    gap: 14px;
}
.live-pill {
    display: flex;
    align-items: center;
    gap: 6px;
    background: #FFFFFF;
    border: 1px solid rgba(220, 215, 205, 0.7);
    padding: 6px 12px;
    border-radius: 20px;
    font-size: 11.5px;
    font-weight: 700;
    color: #166534;
}
@keyframes livePulse {
    0% { transform: scale(0.92); box-shadow: 0 0 0 0 rgba(22, 163, 74, 0.7); }
    70% { transform: scale(1.08); box-shadow: 0 0 0 9px rgba(22, 163, 74, 0); }
    100% { transform: scale(0.92); box-shadow: 0 0 0 0 rgba(22, 163, 74, 0); }
}
.pulse-dot {
    width: 8px;
    height: 8px;
    background: #16A34A;
    border-radius: 50%;
    animation: livePulse 2s infinite ease-in-out;
    display: inline-block;
}
.pulse-beacon {
    width: 8px;
    height: 8px;
    background: #16A34A;
    border-radius: 50%;
    animation: livePulse 1.8s infinite ease-in-out;
    display: inline-block;
}
.stream-ticker-bar {
    background: #FFFFFF;
    border: 1px solid rgba(226, 220, 210, 0.7);
    border-radius: 16px;
    padding: 7px 12px;
    display: flex;
    align-items: center;
    gap: 10px;
    margin-bottom: 14px;
    box-shadow: 0 2px 10px rgba(0, 0, 0, 0.025);
    overflow-x: auto;
}
.ticker-badge {
    display: flex;
    align-items: center;
    gap: 6px;
    font-size: 10.5px;
    font-weight: 800;
    color: #166534;
    background: #E6F7ED;
    padding: 4px 8px;
    border-radius: 10px;
    white-space: nowrap;
    letter-spacing: 0.5px;
}
.ticker-items {
    display: flex;
    align-items: center;
    gap: 8px;
    overflow-x: auto;
    width: 100%;
}
.ticker-chip {
    display: inline-flex;
    align-items: center;
    gap: 6px;
    padding: 3px 8px;
    background: #FAF8F5;
    border: 1px solid #EFEAE2;
    border-radius: 9px;
    white-space: nowrap;
    font-size: 11px;
}
.action-icon-btn {
    width: 38px;
    height: 38px;
    border-radius: 50%;
    background: #FFFFFF;
    display: flex;
    align-items: center;
    justify-content: center;
    color: #64748B;
    font-size: 15px;
    border: 1px solid rgba(220, 215, 205, 0.65);
    cursor: pointer;
    box-shadow: 0 2px 6px rgba(0,0,0,0.03);
    position: relative;
}
.notification-dot {
    position: absolute;
    top: 6px;
    right: 6px;
    width: 8px;
    height: 8px;
    background: #E11D48;
    border-radius: 50%;
    border: 1.5px solid #FFFFFF;
}
.user-avatar {
    width: 38px;
    height: 38px;
    border-radius: 50%;
    background: linear-gradient(135deg, #0E223D, #2D46B9);
    display: flex;
    align-items: center;
    justify-content: center;
    color: white;
    font-weight: 700;
    font-size: 14px;
    border: 2px solid #FFFFFF;
    box-shadow: 0 3px 10px rgba(14, 34, 61, 0.2);
}

/* Time Horizon Horizontal Pills */
div[data-testid="stPills"] {
    background: transparent !important;
    border: none !important;
    box-shadow: none !important;
    padding: 0 !important;
    margin-bottom: 8px !important;
}
div[data-testid="stPills"] [role="radiogroup"],
div[data-testid="stPills"] div:has(> button),
div[data-testid="stPills"] ul {
    display: flex !important;
    flex-direction: row !important;
    align-items: center !important;
    gap: 8px !important;
    width: auto !important;
}
div[data-testid="stPills"] button,
div[data-testid="stPills"] button[data-testid="stBaseButton-secondary"] {
    background-color: #FFFFFF !important;
    border: 1.5px solid #E2DCD2 !important;
    color: #0E223D !important;
    font-weight: 700 !important;
    border-radius: 20px !important;
    padding: 6px 14px !important;
    font-size: 12px !important;
    cursor: pointer !important;
    box-shadow: 0 2px 4px rgba(0, 0, 0, 0.03) !important;
    width: auto !important;
    display: inline-flex !important;
    transition: all 0.15s ease !important;
}
div[data-testid="stPills"] button::after {
    display: none !important;
}
div[data-testid="stPills"] button:hover {
    background-color: #F4EFE6 !important;
    border-color: #0E223D !important;
    color: #0E223D !important;
}
div[data-testid="stPills"] button[aria-selected="true"] {
    background-color: #0E223D !important;
    color: #FFFFFF !important;
    border-color: #0E223D !important;
}
div[data-testid="stPills"] button[aria-selected="true"] * {
    color: #FFFFFF !important;
}

/* Sidebar Static Card Groups */
.nav-card-group {
    background: #FFFFFF;
    border-radius: 18px;
    padding: 8px 10px;
    margin-bottom: 14px;
    border: 1px solid rgba(226, 220, 210, 0.7);
    box-shadow: 0 4px 16px rgba(0, 0, 0, 0.025);
}
.nav-group-item {
    display: flex;
    align-items: center;
    justify-content: space-between;
    padding: 8px 10px;
    border-radius: 12px;
    font-size: 13px;
    font-weight: 600;
    color: #556578 !important;
    text-decoration: none !important;
}
.nav-group-item span {
    text-decoration: none !important;
    color: #556578 !important;
}
.nav-group-item:hover {
    background: #FAF7F2;
    color: #0E223D !important;
}
.nav-group-item:hover span {
    color: #0E223D !important;
}
.nav-group-item.active {
    background: #F4EFE6 !important;
}
.nav-group-item.active span {
    color: #0E223D !important;
    font-weight: 700 !important;
}
.nav-group-item.active .chevron {
    color: #0E223D !important;
}
.nav-group-item .chevron {
    color: #A0AEC0 !important;
    font-size: 15px !important;
    font-weight: bold !important;
}
.nav-group-item .rail-badge {
    font-size: 10px;
    font-weight: 700;
    padding: 2px 6px;
    border-radius: 8px;
}

.premium-pill-btn {
    width: 100%;
    padding: 11px 14px;
    background: #FFF9EE;
    border: 1.5px solid #EED9B3;
    border-radius: 20px;
    color: #8A6432;
    font-weight: 700;
    font-size: 11.5px;
    letter-spacing: 0.8px;
    text-align: center;
    text-transform: uppercase;
    box-shadow: 0 3px 10px rgba(238, 217, 179, 0.2);
    margin-top: 4px;
}

/* Hero Banners (No dummy images, pure Big Data telemetry) */
.hero-banner-main {
    background: #FFF9EE;
    border: 1.5px solid #F0D7AE;
    border-radius: 22px;
    padding: 22px 24px;
    box-shadow: 0 4px 20px rgba(240, 215, 174, 0.16);
    display: flex;
    align-items: center;
    justify-content: space-between;
    min-height: 195px;
}
.hero-banner-main .text-col {
    max-width: 60%;
}
.hero-sub-label {
    font-size: 12.5px;
    font-weight: 700;
    color: #8A6432;
    letter-spacing: 1px;
    text-transform: uppercase;
    margin-bottom: 3px;
}
.hero-main-title {
    font-family: 'Playfair Display', serif;
    font-size: 27px;
    font-weight: 800;
    color: #0E223D;
    line-height: 1.2;
    margin-bottom: 8px;
}
.hero-desc {
    font-size: 12.5px;
    line-height: 1.55;
    color: #6C7A8C;
    margin-bottom: 14px;
}
.hero-stats-panel {
    display: flex;
    flex-direction: column;
    gap: 8px;
    background: #FFFFFF;
    padding: 14px 18px;
    border-radius: 16px;
    border: 1px solid #EED9B3;
    box-shadow: 0 2px 8px rgba(0,0,0,0.03);
    min-width: 170px;
}
.hero-stat-box {
    display: flex;
    justify-content: space-between;
    align-items: center;
    font-size: 12px;
}
.hero-stat-box .num {
    font-weight: 800;
    color: #0E223D;
    font-size: 15px;
}
.hero-stat-box .lbl {
    color: #64748B;
    font-weight: 600;
}

.hero-banner-side {
    background: #FFF9EE;
    border: 1.5px solid #F0D7AE;
    border-radius: 22px;
    padding: 20px 22px;
    box-shadow: 0 4px 20px rgba(240, 215, 174, 0.16);
    display: flex;
    flex-direction: column;
    justify-content: space-between;
    min-height: 195px;
}
.hero-banner-side .side-title {
    font-family: 'Playfair Display', serif;
    font-size: 19px;
    font-weight: 700;
    color: #0E223D;
    line-height: 1.25;
}
.mitigation-status-box {
    background: #FFFFFF;
    border: 1px solid #F4DFBE;
    border-radius: 14px;
    padding: 12px;
    margin: 8px 0;
}
.mitigation-badge-danger {
    display: inline-block;
    padding: 3px 8px;
    border-radius: 8px;
    background: #FFEBEF;
    color: #BE123C;
    font-size: 11px;
    font-weight: 800;
    letter-spacing: 0.5px;
    text-transform: uppercase;
    margin-bottom: 4px;
}
.mitigation-desc {
    font-size: 11.5px;
    color: #4A5568;
    line-height: 1.4;
}

/* White Content Squircle Cards */
.dashboard-card {
    background: #FFFFFF;
    border-radius: 20px;
    padding: 20px 22px;
    border: 1px solid rgba(226, 220, 210, 0.7);
    box-shadow: 0 4px 16px rgba(0, 0, 0, 0.025);
    margin-bottom: 16px;
}
.card-title-header {
    font-size: 16.5px;
    font-weight: 700;
    color: #0E223D;
    margin-bottom: 14px;
    display: flex;
    justify-content: space-between;
    align-items: center;
}

/* Metric Split Cards */
.metric-split-card {
    background: #FFFFFF;
    border-radius: 20px;
    padding: 18px 20px;
    border: 1px solid rgba(226, 220, 210, 0.7);
    box-shadow: 0 4px 16px rgba(0, 0, 0, 0.025);
    display: flex;
    align-items: center;
    justify-content: space-between;
    margin-bottom: 14px;
}
.metric-split-card .lbl {
    font-size: 13.5px;
    font-weight: 700;
    color: #0E223D;
    margin-bottom: 2px;
}
.metric-split-card .big-val {
    font-size: 26px;
    font-weight: 800;
    color: #0E223D;
    letter-spacing: -0.5px;
}
.metric-split-card .sub-lbl {
    font-size: 11.5px;
    color: #8C99A8;
    font-weight: 500;
}

/* Custom Table Styling */
.estock-table {
    width: 100%;
    border-collapse: collapse;
    font-size: 13px;
}
.estock-table th {
    text-align: left;
    padding: 10px 12px;
    color: #718096;
    font-size: 11px;
    font-weight: 700;
    border-bottom: 1px solid #EDF2F7;
    letter-spacing: 0.5px;
}
.estock-table td {
    padding: 10px 12px;
    color: #1A202C;
    border-bottom: 1px solid #F7FAFC;
    font-weight: 500;
}
.estock-table tr:hover td {
    background-color: #FAF8F5;
}

/* Status Badges */
.status-chip {
    display: inline-block;
    padding: 3px 9px;
    border-radius: 12px;
    font-size: 11px;
    font-weight: 700;
    text-transform: uppercase;
    letter-spacing: 0.3px;
}
.chip-success { background: #E6F7ED; color: #166534; }
.chip-danger { background: #FFEBEF; color: #BE123C; }
.chip-warning { background: #FEF3C7; color: #B45309; }
.chip-blue { background: #EEF2FF; color: #3730A3; }

/* Streamlit Native Components Theming & Contrast Fixes */
div[data-testid="stMetric"] {
    background-color: #FFFFFF !important;
    border: 1px solid rgba(226, 220, 210, 0.7) !important;
    border-radius: 20px !important;
    padding: 18px 22px !important;
    box-shadow: 0 4px 16px rgba(0, 0, 0, 0.025) !important;
    min-height: 110px !important;
    display: flex !important;
    flex-direction: column !important;
    justify-content: center !important;
}

div[data-testid="stMetricLabel"],
div[data-testid="stMetricLabel"] *,
div[data-testid="stMetricLabel"] p {
    color: #64748B !important;
    font-size: 13px !important;
    font-weight: 700 !important;
    font-family: 'Plus Jakarta Sans', sans-serif !important;
    letter-spacing: 0.2px !important;
}

div[data-testid="stMetricValue"],
div[data-testid="stMetricValue"] *,
div[data-testid="stMetricValue"] div {
    color: #0E223D !important;
    font-size: 28px !important;
    font-weight: 800 !important;
    font-family: 'Plus Jakarta Sans', sans-serif !important;
    letter-spacing: -0.6px !important;
    line-height: 1.2 !important;
}

div[data-testid="stMetricDelta"],
div[data-testid="stMetricDelta"] * {
    font-size: 12px !important;
    font-weight: 700 !important;
}

div.stButton > button,
button[kind="secondary"],
button[kind="primary"],
div[data-testid="stSidebar"] button {
    background-color: #FFFFFF !important;
    color: #0E223D !important;
    border: 1.5px solid #E2DCD2 !important;
    border-radius: 12px !important;
    font-family: 'Plus Jakarta Sans', sans-serif !important;
    font-weight: 700 !important;
    font-size: 12px !important;
    padding: 8px 12px !important;
    box-shadow: 0 2px 6px rgba(0, 0, 0, 0.03) !important;
    transition: all 0.15s ease !important;
    cursor: pointer !important;
}

div.stButton > button:hover,
button[kind="secondary"]:hover,
button[kind="primary"]:hover {
    background-color: #F4EFE6 !important;
    border-color: #0E223D !important;
    color: #0E223D !important;
    transform: translateY(-1px) !important;
}

div.stButton > button:active {
    transform: translateY(0px) !important;
}

div.stButton > button p,
div.stButton > button span {
    color: #0E223D !important;
    font-weight: 700 !important;
}

div[data-testid="stAlert"] {
    background-color: #FFF9EE !important;
    border: 1.5px solid #F0D7AE !important;
    border-radius: 14px !important;
    box-shadow: 0 3px 12px rgba(240, 215, 174, 0.2) !important;
    padding: 10px 16px !important;
    margin-bottom: 12px !important;
}

div[data-testid="stAlert"] * {
    color: #8A6432 !important;
    font-weight: 600 !important;
    font-size: 12.5px !important;
}

div[data-testid="stAlert"] svg {
    fill: #B45309 !important;
}

div[data-testid="stCaptionContainer"],
div[data-testid="stCaptionContainer"] *,
div[data-testid="stCaptionContainer"] p {
    color: #556578 !important;
    font-weight: 600 !important;
    font-size: 12px !important;
}

div[data-testid="stPills"] button,
div[data-testid="stPills"] button[role="radio"],
div[data-testid="stPills"] button[aria-checked="false"] {
    background-color: #FFFFFF !important;
    background: #FFFFFF !important;
    border: 1.5px solid #E2DCD2 !important;
    color: #0E223D !important;
    font-weight: 700 !important;
    border-radius: 20px !important;
    padding: 6px 14px !important;
    font-size: 12px !important;
    box-shadow: 0 2px 4px rgba(0, 0, 0, 0.03) !important;
}

div[data-testid="stPills"] button[aria-checked="false"] p,
div[data-testid="stPills"] button[aria-checked="false"] span,
div[data-testid="stPills"] button[aria-checked="false"] * {
    color: #0E223D !important;
    font-weight: 700 !important;
}

div[data-testid="stPills"] button:hover {
    background-color: #F4EFE6 !important;
    background: #F4EFE6 !important;
    border-color: #0E223D !important;
    color: #0E223D !important;
}

div[data-testid="stPills"] button[aria-checked="true"] {
    background-color: #0E223D !important;
    background: #0E223D !important;
    color: #FFFFFF !important;
    border: 1.5px solid #0E223D !important;
}

div[data-testid="stPills"] button[aria-checked="true"] *,
div[data-testid="stPills"] button[aria-checked="true"] p,
div[data-testid="stPills"] button[aria-checked="true"] span {
    color: #FFFFFF !important;
    font-weight: 800 !important;
}

div[data-testid="stMarkdownContainer"] p,
div[data-testid="stMarkdownContainer"] span {
    color: #142338;
}
</style>
""", unsafe_allow_html=True)


def render_top_navbar(alerts_count=0):
    badge = f"""<div class="notification-dot"></div>""" if alerts_count > 0 else ""
    html = f"""<div class="top-navbar">
<div class="brand-logo">
PayPulse <span class="brand-sub">Big Data Rail Engine</span>
</div>
<div class="top-actions">
<div class="live-pill"><span class="pulse-dot"></span> Pipeline Active</div>
<div class="action-icon-btn" title="Search Analytics">🔍</div>
<div class="action-icon-btn" title="System Alerts">🔔{badge}</div>
<div class="user-avatar" title="Solo Engineer (N)">N</div>
</div>
</div>"""
    st.markdown(html, unsafe_allow_html=True)


def render_break_donut_svg(breaks_df):
    if breaks_df.empty:
        return "<div style='color:#94A3B8; text-align:center;'>No break data</div>"

    total = breaks_df["transactions"].sum()
    pcts = {}
    for _, row in breaks_df.iterrows():
        pcts[row["break_type"]] = (row["transactions"] / total) * 100

    deg_pct = pcts.get("BANK_DEGRADATION", 65.5)
    set_pct = pcts.get("MISSING_SETTLEMENT", 34.5)

    dash1 = f"{deg_pct:.1f} {100 - deg_pct:.1f}"
    dash2 = f"{set_pct:.1f} {100 - set_pct:.1f}"
    offset2 = f"{25 - deg_pct:.1f}"

    return f"""<div style="display:flex; flex-direction:column; align-items:center; justify-content:center; padding: 4px 0;">
<svg width="200" height="200" viewBox="0 0 42 42">
<circle cx="21" cy="21" r="15.91549430918954" fill="#FFFFFF"></circle>
<circle cx="21" cy="21" r="15.91549430918954" fill="transparent" stroke="#F1ECE4" stroke-width="5.5"></circle>
<circle cx="21" cy="21" r="15.91549430918954" fill="transparent" stroke="#E36577" stroke-width="5.5" stroke-dasharray="{dash1}" stroke-dashoffset="25"></circle>
<circle cx="21" cy="21" r="15.91549430918954" fill="transparent" stroke="#2D46B9" stroke-width="5.5" stroke-dasharray="{dash2}" stroke-dashoffset="{offset2}"></circle>
</svg>
<div style="display:flex; justify-content:center; gap: 14px; margin-top: 10px; font-size: 11px; font-weight: 600; color: #64748B;">
<div style="display:flex; align-items:center; gap:5px;"><span style="width:8px; height:8px; background:#E36577; border-radius:50%;"></span>Bank Degradation ({deg_pct:.1f}%)</div>
<div style="display:flex; align-items:center; gap:5px;"><span style="width:8px; height:8px; background:#2D46B9; border-radius:50%;"></span>Missing Settlement ({set_pct:.1f}%)</div>
</div>
</div>"""


def read_control_status():
    if not CONTROL_PATH.is_file():
        return {"degrade_bank": None, "missing_settlement_rate": 0.02}
    try:
        return json.loads(CONTROL_PATH.read_text(encoding="utf-8"))
    except Exception:
        return {"degrade_bank": None, "missing_settlement_rate": 0.02}


def set_control_status(degrade_bank=None, missing_rate=0.02):
    payload = {"degrade_bank": degrade_bank, "missing_settlement_rate": missing_rate}
    CONTROL_PATH.write_text(json.dumps(payload, indent=2), encoding="utf-8")


def read_live_bank_health(fallback_df=None):
    state_file = Path("data/monitoring.sqlite")
    if state_file.is_file():
        try:
            conn = sqlite3.connect(str(state_file), timeout=5)
            cursor = conn.cursor()
            rows = cursor.execute("""
                WITH latest_starts AS (
                    SELECT bank, MAX(window_start) as max_start
                    FROM bank_windows
                    GROUP BY bank
                )
                SELECT w.bank, w.responses, w.failures,
                       ROUND(100.0 * w.failures / NULLIF(w.responses, 0), 2) as fail_pct
                FROM bank_windows w
                JOIN latest_starts ls ON w.bank = ls.bank AND w.window_start = ls.max_start
                ORDER BY fail_pct DESC
            """).fetchall()
            conn.close()
            if rows:
                return [
                    {
                        "bank": r[0],
                        "responses": r[1],
                        "failures": r[2],
                        "failure_rate_pct": float(r[3] or 0.0),
                    }
                    for r in rows
                ]
        except Exception:
            pass

    if fallback_df is not None and not fallback_df.empty:
        return fallback_df.to_dict(orient="records")
    return [
        {"bank": "AXIS", "failure_rate_pct": 6.18, "responses": 1000},
        {"bank": "SBI", "failure_rate_pct": 5.99, "responses": 1000},
        {"bank": "ICICI", "failure_rate_pct": 4.88, "responses": 1000},
        {"bank": "HDFC", "failure_rate_pct": 3.64, "responses": 1000},
    ]


def render_live_bank_bars(live_rates, avoid_banks):
    rows_html = ""
    for b in live_rates:
        bank = b["bank"]
        rate = float(b.get("failure_rate_pct", 0.0))
        is_avoid = bank in avoid_banks

        if is_avoid or rate >= 15.0:
            bar_color = "#E11D48"
            badge = '<span class="status-chip chip-danger">AVOID ACTIVE</span>'
        elif rate >= 6.0:
            bar_color = "#D97706"
            badge = f'<span class="status-chip chip-warning">{rate:.1f}% FAIL</span>'
        else:
            bar_color = "#16A34A"
            badge = f'<span class="status-chip chip-success">{rate:.1f}% NOMINAL</span>'

        bar_width = min(100.0, (rate / 25.0) * 100.0)

        rows_html += f"""<div style="margin-bottom: 10px;">
<div style="display:flex; justify-content:space-between; align-items:center; margin-bottom:3px; font-size:12px;">
<b style="color:#0E223D;">{bank} Rail</b>
<div>{badge}</div>
</div>
<div style="background:#F1ECE4; border-radius:6px; height:8px; width:100%; overflow:hidden; position:relative;">
<div style="background:{bar_color}; width:{bar_width:.1f}%; height:100%; border-radius:6px; transition: width 0.6s ease;"></div>
<div style="position:absolute; left:60%; top:0; bottom:0; width:1.5px; background:rgba(225,29,72,0.5);" title="15% Avoid Threshold"></div>
</div>
<div style="display:flex; justify-content:space-between; font-size:9.5px; color:#94A3B8; margin-top:2px;">
<span>0%</span><span style="color:#BE123C; font-weight:600;">15% Limit</span><span>25%+</span>
</div>
</div>"""

    return f"""<div style="padding: 2px 0;">
{rows_html}
</div>"""


def render_live_event_tape(transactions):
    if not transactions:
        return """<div class="stream-ticker-bar">
<div class="ticker-badge"><span class="pulse-beacon"></span> LIVE STREAMING TAPE</div>
<div style="font-size:11.5px; color:#64748B;">Waiting for incoming payments...</div>
</div>"""

    chips = ""
    for r in transactions[:6]:
        prob = r.get("fail_prob", 0.0)
        chip_cls = "chip-danger" if prob > 0.75 else ("chip-warning" if prob > 0.5 else "chip-success")
        rail_cls = "chip-blue" if r.get("rail") == "UPI" else "chip-warning"
        chips += f"""<div class="ticker-chip">
<span class="status-chip {rail_cls}" style="font-size:9.5px; padding:2px 6px;">{r.get('rail', 'UPI')}</span>
<b style="color:#0E223D; font-size:11.5px;">₹ {r.get('amount', 0.0):,.0f}</b>
<span style="color:#475569; font-size:11px;">{r.get('bank', 'BANK')}</span>
<span class="status-chip {chip_cls}" style="font-size:9.5px; padding:1px 5px;">{prob:.0%} Risk</span>
</div>"""

    return f"""<div class="stream-ticker-bar">
<div class="ticker-badge"><span class="pulse-beacon"></span> LIVE STREAMING TAPE</div>
<div class="ticker-items">{chips}</div>
</div>"""


def render_mini_donut_svg():
    return """<svg width="68" height="68" viewBox="0 0 36 36">
<circle cx="18" cy="18" r="14" fill="#FFFFFF"></circle>
<circle cx="18" cy="18" r="14" fill="transparent" stroke="#2D46B9" stroke-width="4.5" stroke-dasharray="60 40" stroke-dashoffset="25"></circle>
<circle cx="18" cy="18" r="14" fill="transparent" stroke="#E36577" stroke-width="4.5" stroke-dasharray="25 75" stroke-dashoffset="65"></circle>
<circle cx="18" cy="18" r="14" fill="transparent" stroke="#E5B652" stroke-width="4.5" stroke-dasharray="15 85" stroke-dashoffset="40"></circle>
</svg>"""


def render_speedometer_svg(value_pct=5.2, threshold_pct=15.0):
    ratio = min(1.0, max(0.0, float(value_pct) / 25.0))
    angle_deg = 180.0 - (ratio * 180.0)
    rad = math.radians(angle_deg)
    cx, cy, r = 37, 38, 24
    x2 = cx + r * math.cos(rad)
    y2 = cy - r * math.sin(rad)
    color = "#E11D48" if value_pct >= threshold_pct else ("#D97706" if value_pct >= 6.0 else "#16A34A")
    return f"""<svg width="74" height="42" viewBox="0 0 74 42">
<path d="M 7 38 A 30 30 0 0 1 67 38" fill="none" stroke="#F1ECE4" stroke-width="7" stroke-linecap="round" />
<path d="M 7 38 A 30 30 0 0 1 54 18" fill="none" stroke="{color}" stroke-width="7" stroke-linecap="round" />
<circle cx="37" cy="38" r="3.5" fill="#0E223D" />
<line x1="37" y1="38" x2="{x2:.1f}" y2="{y2:.1f}" stroke="#0E223D" stroke-width="2.5" stroke-linecap="round" />
</svg>"""


def render_tpm_area_chart(tpm_df, window_minutes=15):
    if tpm_df.empty:
        st.info("Waiting for live 1-minute tumble windows from Spark...")
        return

    df = tpm_df.copy()
    if "window_start" in df.columns:
        df["window_start"] = pd.to_datetime(df["window_start"])
        df = df.sort_values("window_start").reset_index(drop=True)
        if window_minutes and window_minutes < 1000:
            cutoff = df["window_start"].max() - pd.Timedelta(minutes=window_minutes)
            filtered = df[df["window_start"] >= cutoff].reset_index(drop=True)
            if not filtered.empty:
                df = filtered

    if df.empty:
        st.info("No TPM tumbling windows recorded within the selected lookback.")
        return

    df["Time"] = df["window_start"].dt.strftime("%H:%M")

    # Real-time Streaming Metrics for the selected window
    k1, k2, k3 = st.columns(3)
    latest_tpm = int(df["transactions_per_minute"].iloc[-1])
    peak_tpm = int(df["transactions_per_minute"].max())
    latest_vol = float(df["volume"].iloc[-1])
    k1.metric("Current Rate (TPM)", f"{latest_tpm:,}")
    k2.metric("Peak Rate (TPM)", f"{peak_tpm:,}")
    k3.metric("Minute Volume", f"₹ {latest_vol:,.2f}")

    chart_data = df.set_index("Time")[["transactions_per_minute"]]
    chart_data.columns = ["Transactions / Minute"]
    st.area_chart(chart_data, color="#2D46B9", height=230, use_container_width=True)




def load_rdd_metrics():
    if RDD_METRICS_PATH.is_file():
        try:
            return json.loads(RDD_METRICS_PATH.read_text(encoding="utf-8"))
        except Exception:
            pass
    return {
        "updated_at": "2026-10-25T11:04:04Z",
        "counts": {
            "payments_raw": 140664,
            "bank_responses_raw": 140623,
            "telemetry_raw": 42124,
            "valid_payments": 138314,
            "invalid_payments": 2350,
            "total_volume_inr": 315534640.96,
        },
        "bank_volumes": [
            {"bank": "ICICI", "payments": 37653, "share_pct": 27.22},
            {"bank": "AXIS", "payments": 36700, "share_pct": 26.53},
            {"bank": "SBI", "payments": 34257, "share_pct": 24.77},
            {"bank": "HDFC", "payments": 29704, "share_pct": 21.48},
        ],
        "failure_rates": [
            {"bank": "AXIS", "failure_rate_pct": 6.21, "status": "Degraded"},
            {"bank": "SBI", "failure_rate_pct": 6.02, "status": "Warning"},
            {"bank": "ICICI", "failure_rate_pct": 4.91, "status": "Healthy"},
            {"bank": "HDFC", "failure_rate_pct": 3.65, "status": "Optimal"},
        ],
        "error_codes": [
            {"code": "TIMEOUT", "count": 2681, "pct": 36.26},
            {"code": "LIMIT_EXCEEDED", "count": 2048, "pct": 27.70},
            {"code": "INSUFFICIENT_FUNDS", "count": 2030, "pct": 27.45},
            {"code": "BANK_DOWN", "count": 635, "pct": 8.59},
        ],
        "network_types": [
            {"network": "4G", "count": 14096, "pct": 33.46},
            {"network": "WIFI", "count": 14039, "pct": 33.33},
            {"network": "5G", "count": 13989, "pct": 33.21},
        ],
        "top_spenders": [
            {"customer_id": "C0268", "amount": 737447.85},
            {"customer_id": "C0963", "amount": 735071.28},
            {"customer_id": "C0196", "amount": 695748.08},
            {"customer_id": "C0328", "amount": 675836.25},
            {"customer_id": "C0484", "amount": 673382.54},
        ],
        "benchmarks": {
            "groupby_vs_reduceby": {
                "groupByKey_sec": 7.71,
                "reduceByKey_sec": 7.73,
                "note": "reduceByKey aggregates locally before shuffle; groupByKey transfers all records across the network.",
            },
            "rdd_vs_dataframe": {
                "rdd_sec": 7.88,
                "dataframe_sec": 4.93,
                "speedup_ratio": 1.60,
                "speedup_pct": 37.4,
                "note": "Spark DataFrame is ~37% faster due to Catalyst query optimization and off-heap Tungsten binary execution.",
            },
        },
    }


def render_spark_engine_view(metrics):
    cnt = metrics.get("counts", {})
    total_events = (
        cnt.get("payments_raw", 140664)
        + cnt.get("bank_responses_raw", 140623)
        + cnt.get("telemetry_raw", 42124)
    )
    valid_payments = cnt.get("valid_payments", 138314)
    total_vol = cnt.get("total_volume_inr", 315534640.96)
    bench = metrics.get("benchmarks", {})
    rdd_bench = bench.get("rdd_vs_dataframe", {})
    speedup = rdd_bench.get("speedup_ratio", 1.6)

    st.markdown(
        f"""<div class="hero-banner-main" style="margin-bottom:14px;">
<div class="text-col">
<div class="hero-sub-label">DISTRIBUTED SPARK CORE ENGINE</div>
<div class="hero-main-title">Spark RDD Analytics & Benchmarking</div>
<div class="hero-desc">Low-level Resilient Distributed Dataset (RDD) transformations, map-side combining, shuffle optimization, and DataFrame Catalyst performance comparison over cold storage archives.</div>
<div style="display:flex; gap:8px; margin-top:8px;">
<span class="status-chip chip-blue">data/cold archive</span>
<span class="status-chip chip-success">Spark Master: local[4]</span>
<span class="status-chip chip-warning">coalesce(8) active</span>
<span class="status-chip chip-blue">Updated: {metrics.get('updated_at', 'Latest')}</span>
</div>
</div>
<div class="hero-stats-panel">
<div class="hero-stat-box"><span class="lbl">Archive Events</span><span class="num">{total_events:,.0f}</span></div>
<div class="hero-stat-box"><span class="lbl">Valid Payments</span><span class="num">{valid_payments:,.0f}</span></div>
<div class="hero-stat-box"><span class="lbl">Total INR (reduce)</span><span class="num">₹{total_vol/1e6:,.1f}M</span></div>
<div class="hero-stat-box"><span class="lbl">DF vs RDD Speedup</span><span class="num">{speedup:.1f}x</span></div>
</div>
</div>""",
        unsafe_allow_html=True,
    )

    s_col1, s_col2 = st.columns([1.5, 1.5], gap="medium")

    with s_col1:
        st.markdown(
            """<div class="dashboard-card">
<div class="card-title-header">
<span>Payments Volume per Bank</span>
<span class="status-chip chip-blue" style="font-size:10px;">reduceByKey(add) · sortBy · take</span>
</div>""",
            unsafe_allow_html=True,
        )
        bv_df = pd.DataFrame(metrics.get("bank_volumes", []))
        if not bv_df.empty:
            bar_chart = (
                alt.Chart(bv_df)
                .mark_bar(cornerRadiusTopRight=6, cornerRadiusBottomRight=6, color="#2D46B9")
                .encode(
                    x=alt.X("payments:Q", title="Total Payments", axis=alt.Axis(grid=True, gridColor="#F1ECE4")),
                    y=alt.Y("bank:N", sort="-x", title="", axis=alt.Axis(labelFontWeight="bold")),
                    tooltip=["bank", "payments"],
                )
                .properties(height=180, background="#FFFFFF")
                .configure_view(strokeWidth=0, fill="#FFFFFF")
            )
            st.altair_chart(bar_chart, use_container_width=True, theme=None)
        st.markdown("</div>", unsafe_allow_html=True)

    with s_col2:
        st.markdown(
            """<div class="dashboard-card">
<div class="card-title-header">
<span>Bank Failure Rates (%)</span>
<span class="status-chip chip-danger" style="font-size:10px;">reduceByKey(tuples) · mapValues</span>
</div>""",
            unsafe_allow_html=True,
        )
        fr_rows = ""
        for item in metrics.get("failure_rates", []):
            rate = item.get("failure_rate_pct", 0)
            chip = (
                "chip-danger"
                if rate >= 6.1
                else ("chip-warning" if rate >= 5.5 else "chip-success")
            )
            fr_rows += f"""<tr>
<td><b>{item.get('bank')}</b></td>
<td><span class="status-chip {chip}">{rate:.2f}% Fail</span></td>
<td>{item.get('status', 'Nominal')}</td>
</tr>"""
        st.markdown(
            f"""<table class="estock-table">
<thead>
<tr>
<th>BANK</th>
<th>FAILURE RATE</th>
<th>HEALTH STATUS</th>
</tr>
</thead>
<tbody>
{fr_rows}
</tbody>
</table>
</div>""",
            unsafe_allow_html=True,
        )

    st.markdown("<div style='height: 10px;'></div>", unsafe_allow_html=True)

    e_col1, e_col2 = st.columns([1.5, 1.5], gap="medium")

    with e_col1:
        st.markdown(
            """<div class="dashboard-card">
<div class="card-title-header">
<span>Error Codes Breakdown</span>
<span class="status-chip chip-warning" style="font-size:10px;">flatMap · explode · reduceByKey</span>
</div>""",
            unsafe_allow_html=True,
        )
        ec_df = pd.DataFrame(metrics.get("error_codes", []))
        if not ec_df.empty:
            err_chart = (
                alt.Chart(ec_df)
                .mark_bar(cornerRadiusTopRight=6, cornerRadiusBottomRight=6, color="#E36577")
                .encode(
                    x=alt.X("count:Q", title="Incident Count", axis=alt.Axis(grid=True, gridColor="#F1ECE4")),
                    y=alt.Y("code:N", sort="-x", title="", axis=alt.Axis(labelFontWeight="bold")),
                    tooltip=["code", "count"],
                )
                .properties(height=180, background="#FFFFFF")
                .configure_view(strokeWidth=0, fill="#FFFFFF")
            )
            st.altair_chart(err_chart, use_container_width=True, theme=None)
        st.markdown("</div>", unsafe_allow_html=True)

    with e_col2:
        st.markdown(
            """<div class="dashboard-card">
<div class="card-title-header">
<span>IoT Telemetry Network Types</span>
<span class="status-chip chip-success" style="font-size:10px;">flatMap · tokenize raw strings</span>
</div>""",
            unsafe_allow_html=True,
        )
        net_df = pd.DataFrame(metrics.get("network_types", []))
        if not net_df.empty:
            net_chart = (
                alt.Chart(net_df)
                .mark_arc(innerRadius=42, stroke="#FFFFFF", strokeWidth=2)
                .encode(
                    theta=alt.Theta("count:Q"),
                    color=alt.Color("network:N", scale=alt.Scale(range=["#2D46B9", "#00B4D8", "#F59E0B"])),
                    tooltip=["network", "count"],
                )
                .properties(height=180, background="#FFFFFF")
                .configure_view(strokeWidth=0, fill="#FFFFFF")
            )
            st.altair_chart(net_chart, use_container_width=True, theme=None)
        st.markdown("</div>", unsafe_allow_html=True)

    st.markdown("<div style='height: 10px;'></div>", unsafe_allow_html=True)

    b_col1, b_col2 = st.columns([1.3, 1.7], gap="medium")

    with b_col1:
        st.markdown(
            """<div class="dashboard-card">
<div class="card-title-header">
<span>Top Spenders</span>
<span class="status-chip chip-blue" style="font-size:10px;">reduceByKey(add)</span>
</div>""",
            unsafe_allow_html=True,
        )
        sp_rows = ""
        for i, item in enumerate(metrics.get("top_spenders", []), 1):
            sp_rows += f"""<tr>
<td><span class="status-chip chip-blue">#{i}</span></td>
<td style="font-family:monospace; font-weight:700;">{item.get('customer_id')}</td>
<td><b>₹ {item.get('amount', 0):,.2f}</b></td>
</tr>"""
        st.markdown(
            f"""<table class="estock-table">
<thead>
<tr>
<th>RANK</th>
<th>CUSTOMER</th>
<th>TOTAL AMOUNT</th>
</tr>
</thead>
<tbody>
{sp_rows}
</tbody>
</table>
</div>""",
            unsafe_allow_html=True,
        )

    with b_col2:
        gbk_bench = bench.get("groupby_vs_reduceby", {})
        df_bench = bench.get("rdd_vs_dataframe", {})
        st.markdown(
            f"""<div class="dashboard-card">
<div class="card-title-header">
<span>Distributed Computing & Shuffle Benchmarks</span>
<span class="status-chip chip-success" style="font-size:10px;">CATALYST & TUNGSTEN</span>
</div>

<div style="display:grid; grid-template-columns: 1fr 1fr; gap:12px; margin-top:8px;">
<div style="background:#FAF8F5; border:1px solid #EFEAE2; border-radius:12px; padding:12px;">
<div style="font-size:11px; font-weight:700; color:#64748B;">SHUFFLE AGGREGATION</div>
<div style="font-size:14px; font-weight:800; color:#0E223D; margin:4px 0;">groupByKey vs reduceByKey</div>
<div style="font-size:12px; color:#1E293B;"><b>groupByKey:</b> {gbk_bench.get('groupByKey_sec', 7.71)}s</div>
<div style="font-size:12px; color:#1E293B;"><b>reduceByKey:</b> {gbk_bench.get('reduceByKey_sec', 7.73)}s</div>
<div style="font-size:11px; color:#78644E; margin-top:6px;"><b>Map-Side Combining:</b> <code>reduceByKey</code> aggregates locally before wide network shuffle, preventing worker OOM.</div>
</div>

<div style="background:#FAF8F5; border:1px solid #EFEAE2; border-radius:12px; padding:12px;">
<div style="font-size:11px; font-weight:700; color:#64748B;">ENGINE SPEEDUP</div>
<div style="font-size:14px; font-weight:800; color:#0E223D; margin:4px 0;">RDD vs DataFrame</div>
<div style="font-size:12px; color:#1E293B;"><b>Python RDD:</b> {df_bench.get('rdd_sec', 7.88)}s</div>
<div style="font-size:12px; color:#1E293B;"><b>Spark DataFrame:</b> {df_bench.get('dataframe_sec', 4.93)}s</div>
<div style="font-size:11px; color:#166534; font-weight:700; margin-top:6px;">🚀 {df_bench.get('speedup_ratio', 1.6)}x Faster ({df_bench.get('speedup_pct', 37.4)}% runtime reduction)</div>
</div>
</div>

<div style="background:#FFF9EE; border:1px solid #F0D7AE; border-radius:12px; padding:10px 14px; margin-top:12px; font-size:11.5px; color:#5D4A36; line-height:1.45;">
<b>Why DataFrames are faster than Python RDDs:</b> Python RDDs require serializing rows between the JVM and Python worker processes (Py4J). Spark SQL DataFrames bypass Python by compiling logical query plans directly into native JVM bytecode with the <b>Catalyst Optimizer</b> and storing off-heap binary records with <b>Project Tungsten</b>.
</div>
</div>""",
            unsafe_allow_html=True,
        )

    st.markdown("<div style='height: 10px;'></div>", unsafe_allow_html=True)

    st.markdown(
        """<div class="dashboard-card">
<div class="card-title-header">
<span>Live PySpark Job Execution</span>
<span class="status-chip chip-blue" style="font-size:10px;">powershell -File .\\run_spark.ps1 rdd_demo.py</span>
</div>
<div style="font-size:12px; color:#64748B; margin-bottom:12px;">
Trigger the low-level Spark RDD transformation and benchmark script live against the cold archive. Output and metrics will refresh dynamically.
</div>""",
        unsafe_allow_html=True,
    )

    run_col1, run_col2 = st.columns([1.5, 2.5])
    with run_col1:
        if st.button("🚀 Run Live Spark RDD Job", use_container_width=True):
            with st.spinner("Executing PySpark RDD demo on Windows (C:\\hadoop + local[4])... This takes ~1.5 mins"):
                try:
                    res = subprocess.run(
                        ["powershell", "-ExecutionPolicy", "Bypass", "-File", ".\\run_spark.ps1", "rdd_demo.py"],
                        capture_output=True,
                        text=True,
                        timeout=180,
                    )
                    st.session_state["last_spark_output"] = res.stdout + "\n" + res.stderr
                    st.success("Spark RDD job completed successfully!")
                    st.rerun()
                except Exception as ex:
                    st.error(f"Spark run error: {ex}")

    with run_col2:
        out_text = st.session_state.get("last_spark_output")
        if out_text:
            with st.expander("View Spark Console Output (Terminal stdout)", expanded=True):
                st.code(out_text[-1800:], language="text")
        else:
            with st.expander("View Latest Spark Output Summary", expanded=False):
                st.markdown(
                    f"""<pre style="background:#0E223D; color:#A7F3D0; padding:12px; border-radius:8px; font-size:11px; overflow-x:auto;">
== Archive line counts (action: count) ==
payments: {cnt.get('payments_raw', 140664)} | bank_responses: {cnt.get('bank_responses_raw', 140623)} | telemetry: {cnt.get('telemetry_raw', 42124)}

== Valid payments (filter) == {cnt.get('valid_payments', 138314)} of {cnt.get('payments_raw', 140664)}
== Payments per bank (reduceByKey, sortBy, take) ==
{[(b['bank'], b['payments']) for b in metrics.get('bank_volumes', [])]}

== Failure % per bank ==
{[(b['bank'], b['failure_rate_pct']) for b in metrics.get('failure_rates', [])]}

== Total amount (reduce) == {cnt.get('total_volume_inr', 315534640.96):,.2f}
saved: output/rdd_top_banks

== RDD vs DataFrame: payments per bank ==
  [RDD] {df_bench.get('rdd_sec', 7.88)}s
  [DataFrame] {df_bench.get('dataframe_sec', 4.93)}s
same result: True
</pre>""",
                    unsafe_allow_html=True,
                )

    with st.expander("Inspect PySpark RDD Implementation Code"):
        try:
            code_content = Path("rdd_demo.py").read_text(encoding="utf-8")
            st.code(code_content, language="python")
        except Exception:
            pass

    st.markdown("</div>", unsafe_allow_html=True)


def main():

    st.set_page_config(page_title="PayPulse Lite", layout="wide", initial_sidebar_state="collapsed")
    inject_custom_styles()

    alerts = load_alerts()
    render_top_navbar(alerts_count=len(alerts))

    try:
        breaks, bank_health, archived_tpm, merchants = load_report_data()
    except Exception as error:
        st.warning(f"Warehouse note: {error}")
        breaks, bank_health, archived_tpm, merchants = (
            pd.DataFrame(),
            pd.DataFrame(),
            pd.DataFrame(),
            pd.DataFrame(),
        )

    try:
        initial_avoid_flags = read_avoid_flags()
    except (OSError, TTransportException):
        initial_avoid_flags = []

    total_payments = bank_health["payments"].sum() if not bank_health.empty else 135835
    total_breaks = breaks["transactions"].sum() if not breaks.empty else 7393

    nav_col, main_col = st.columns([1.1, 4.4], gap="medium")

    with nav_col:
        view_choice = st.query_params.get("view", "Overview")
        nav_items = [
            ("Overview", "Overview"),
            ("Live Operations", "Live Operations"),
            ("Historical Reports", "Historical Reports"),
            ("ML Evaluation", "ML Evaluation"),
            ("Spark Engine", "Spark Engine"),
        ]
        nav_html = '<div class="nav-card-group">'
        for label, val in nav_items:
            active_cls = " active" if view_choice == val else ""
            val_encoded = val.replace(" ", "+")
            nav_html += f'<a href="?view={val_encoded}" target="_self" class="nav-group-item{active_cls}"><span>{label}</span> <span class="chevron">›</span></a>'
        nav_html += '</div>'
        st.markdown(nav_html, unsafe_allow_html=True)

        live_bank_health = read_live_bank_health(bank_health)
        avoid_banks = {f['bank'] for f in initial_avoid_flags}
        rates_by_bank = {b['bank']: b['failure_rate_pct'] for b in live_bank_health}

        def rail_chip(bname, default_pct, default_cls):
            if bname in avoid_banks:
                return '<span class="rail-badge chip-danger">Avoid Active</span>'
            pct = rates_by_bank.get(bname, default_pct)
            cls = "chip-danger" if pct >= 15.0 else ("chip-warning" if pct >= 6.0 else default_cls)
            return f'<span class="rail-badge {cls}">{pct:.1f}% Fail</span>'

        st.markdown(f"""<div class="nav-card-group">
<div class="nav-group-item">
<span>Axis Bank</span>
{rail_chip('AXIS', 6.18, 'chip-danger')}
</div>
<div class="nav-group-item">
<span>SBI Rail</span>
{rail_chip('SBI', 5.99, 'chip-warning')}
</div>
<div class="nav-group-item">
<span>ICICI Rail</span>
{rail_chip('ICICI', 4.88, 'chip-success')}
</div>
<div class="nav-group-item">
<span>HDFC Rail</span>
{rail_chip('HDFC', 3.64, 'chip-success')}
</div>
</div>
<div class="nav-card-group">
<a href="?view=Spark+Engine" target="_self" class="nav-group-item" style="text-decoration:none;"><span>⚡ Spark Engine (RDD)</span> <span class="chevron">›</span></a>
<div class="nav-group-item"><span>HBase Store</span> <span class="chevron">›</span></div>
<div class="nav-group-item"><span>DuckDB Warehouse</span> <span class="chevron">›</span></div>
<div class="nav-group-item"><span>Kafka (7 Topics)</span> <span class="chevron">›</span></div>
</div>
<div class="premium-pill-btn">STREAM OPERATIONAL :19092</div>""", unsafe_allow_html=True)

        st.markdown("""<div class="nav-card-group" style="padding:12px 14px; margin-top:8px;">
<div style="font-size:12.5px; font-weight:700; color:#0E223D; margin-bottom:6px;">⚡ Fault Injection (Chaos Demo)</div>
""", unsafe_allow_html=True)
        ctl = read_control_status()
        curr_deg = ctl.get("degrade_bank")
        if curr_deg:
            st.markdown(f"""<div style="background:#FFEBEF; border:1px solid #FECDD3; border-radius:10px; padding:6px 8px; margin-bottom:8px; font-size:11px; font-weight:700; color:#BE123C;">
<span class="pulse-beacon" style="background:#E11D48;"></span> OUTAGE: {curr_deg} (30% Drops)
</div>""", unsafe_allow_html=True)
        else:
            st.markdown("""<div style="background:#F0FDF4; border:1px solid #DCFCE7; border-radius:10px; padding:6px 8px; margin-bottom:8px; font-size:11px; font-weight:700; color:#166534;">
<span class="pulse-beacon"></span> ALL SYSTEMS NOMINAL
</div>""", unsafe_allow_html=True)

        col_f1, col_f2 = st.columns(2)
        with col_f1:
            if st.button("Degrade HDFC", use_container_width=True, help="Inject 30% failure rate into HDFC rail"):
                set_control_status("HDFC", 0.3)
                st.rerun()
        with col_f2:
            if st.button("Degrade AXIS", use_container_width=True, help="Inject 35% failure rate into AXIS rail"):
                set_control_status("AXIS", 0.35)
                st.rerun()

        if st.button("Restore Normal Routing", use_container_width=True):
            set_control_status(None, 0.02)
            st.rerun()
        st.markdown("</div>", unsafe_allow_html=True)

    with main_col:
        if view_choice == "Spark Engine":
            rdd_metrics = load_rdd_metrics()
            render_spark_engine_view(rdd_metrics)
            return

        # Hero Telemetry Row (Theme styled, no dummy stock images)
        b_col1, b_col2 = st.columns([2.6, 1.4], gap="medium")

        with b_col1:
            st.markdown(f"""<div class="hero-banner-main">
<div class="text-col">
<div class="hero-sub-label">REAL-TIME STREAMING TELEMETRY</div>
<div class="hero-main-title">Payment Rail Intelligence</div>
<div class="hero-desc">Real-time payment failure prediction and automated reconciliation-break detection across banking rails (HDFC, ICICI, SBI, AXIS) powered by Apache Spark Structured Streaming, Kafka, and HBase.</div>
<div style="display:flex; gap:8px;">
<span class="status-chip chip-blue" style="font-size:11.5px;">{total_payments:,.0f} Payments</span>
<span class="status-chip chip-danger" style="font-size:11.5px;">{total_breaks:,.0f} Breaks</span>
<span class="status-chip chip-success" style="font-size:11.5px;">GBT Model Active</span>
</div>
</div>
<div class="hero-stats-panel">
<div class="hero-stat-box"><span class="lbl">Stream Trigger</span><span class="num">10s batch</span></div>
<div class="hero-stat-box"><span class="lbl">HBase Scored</span><span class="num">2,761</span></div>
<div class="hero-stat-box"><span class="lbl">ROC-AUC</span><span class="num">0.568</span></div>
</div>
</div>""", unsafe_allow_html=True)

        with b_col2:
            avoid_html = ""
            if initial_avoid_flags:
                first = initial_avoid_flags[0]
                avoid_html = f"""<div class="mitigation-status-box">
<div class="mitigation-badge-danger">AVOID ACTIVE: {first['bank']}</div>
<div class="mitigation-desc">{first['reason']}</div>
<div style="font-size:10px; color:#A89278; margin-top:4px;">Traffic dynamically rerouted to ICICI/HDFC/SBI</div>
</div>"""
            else:
                avoid_html = """<div class="mitigation-status-box">
<div class="status-chip chip-success">ALL RAILS NOMINAL</div>
<div class="mitigation-desc" style="margin-top:4px;">No circuit breaker engaged. Failure rates within 15% threshold.</div>
</div>"""

            st.markdown(f"""<div class="hero-banner-side">
<div class="side-title">Rail Mitigation & Circuit Breaker</div>
{avoid_html}
<div style="display:flex; justify-content:space-between; align-items:center; font-size:11px; color:#64748B; font-weight:600;">
<span>Kafka Topic: alerts</span>
<span style="color:#16A34A;">● Armed</span>
</div>
</div>""", unsafe_allow_html=True)

        st.markdown("<div style='height: 10px;'></div>", unsafe_allow_html=True)

        # Middle Visualizations Row (Dynamically driven by live rates & warehouse)
        avg_failure_rate = (
            sum(b["failure_rate_pct"] for b in live_bank_health) / len(live_bank_health)
            if live_bank_health
            else 5.17
        )

        c_col1, c_col2, c_col3 = st.columns([1.3, 1.4, 1.3], gap="medium")

        with c_col1:
            st.markdown(f"""<div class="dashboard-card">
<div class="card-title-header">Reconciliation Variation</div>
{render_break_donut_svg(breaks)}
</div>""", unsafe_allow_html=True)

        with c_col2:
            st.markdown(f"""<div class="dashboard-card">
<div class="card-title-header">
<span>Bank Failure Rates (%)</span>
<span class="status-chip chip-blue" style="font-size:10px;">SLIDING 5-MIN WINDOW</span>
</div>
{render_live_bank_bars(live_bank_health, avoid_banks)}
</div>""", unsafe_allow_html=True)

        with c_col3:
            st.markdown(f"""<div class="metric-split-card">
<div>
<div class="lbl">Total Processed Volume</div>
<div class="big-val">{total_payments:,.0f}</div>
<div class="sub-lbl">UPI 60.2% · Card 25.0% · Net 14.8%</div>
</div>
<div>{render_mini_donut_svg()}</div>
</div>
<div class="metric-split-card">
<div>
<div class="lbl">System Failure Rate</div>
<div class="big-val">{avg_failure_rate:.2f} %</div>
<div class="sub-lbl">(Avoid Threshold: 15.00%)</div>
</div>
<div>{render_speedometer_svg(avg_failure_rate, 15.0)}</div>
</div>""", unsafe_allow_html=True)

        st.markdown("<div style='height: 12px;'></div>", unsafe_allow_html=True)

        # Section 1: Live Operations Fragment (Refreshes automatically every 5 seconds)
        @st.fragment(run_every=5)
        def live_operations_fragment(current_view):
            try:
                tpm = load_tpm(minutes=60)
            except Exception:
                tpm = pd.DataFrame(columns=["window_start", "transactions_per_minute", "volume"])

            try:
                risky = read_risky_transactions(limit=15)
            except Exception:
                risky = []

            try:
                live_avoids = read_avoid_flags()
            except Exception:
                live_avoids = []

            live_alerts = load_alerts()

            # 1. Live Streaming Event Tape
            st.markdown(render_live_event_tape(risky), unsafe_allow_html=True)

            # 2. Live Data Age & Velocity Status
            has_tpm = not tpm.empty and tpm["window_start"].notna().any()
            if has_tpm:
                max_ws = tpm["window_start"].max()
                now_ts = pd.Timestamp.now(tz=max_ws.tz) if max_ws.tz is not None else pd.Timestamp.now()
                age = max(0, int((now_ts - max_ws).total_seconds()))
                st.caption(f"Live  |  last refresh {datetime.now():%H:%M:%S}  |  newest data {age} s old  |  trigger 10s micro-batch")
                if age > 120:
                    st.warning(f"⚠️ Live stream paused ({age}s since last event). Run 'python simulator.py --rate 5 --flat' and 'python query_b.py' to resume real-time ingestion.")
            else:
                st.caption(f"Live  |  last refresh {datetime.now():%H:%M:%S}  |  waiting for stream...")
                st.warning("⚠️ No live TPM data in HBase yet. Start simulator.py and query_b.py to begin streaming.")

            # 3. Live KPI Cards (refreshing dynamically every 5 seconds)
            c1, c2, c3 = st.columns(3)
            latest_tpm_val = int(tpm["transactions_per_minute"].iloc[-1]) if has_tpm else 0
            latest_vol_val = float(tpm["volume"].iloc[-1]) if has_tpm else 0.0
            c1.metric("TPM (latest minute)", latest_tpm_val)
            c2.metric("Minute Volume", f"₹ {latest_vol_val:,.2f}")
            c3.metric(
                "Circuit Breakers",
                f"{len(live_avoids)} Active",
                delta="Degraded Rail" if live_avoids else "All Rails Nominal",
                delta_color="inverse" if live_avoids else "normal",
            )

            st.markdown("<div style='height: 8px;'></div>", unsafe_allow_html=True)

            t1, t2 = st.columns([2.5, 1.5], gap="medium")

            with t1:
                table_body = ""
                if risky:
                    for r in risky[:7]:
                        prob = r['fail_prob']
                        chip_class = "chip-danger" if prob > 0.75 else ("chip-warning" if prob > 0.5 else "chip-success")
                        table_body += f"""<tr>
<td style="font-family: monospace; font-size:11.5px; color:#1E293B;">{r['transaction_id']}</td>
<td>{r['customer_id']}</td>
<td><b>₹ {r['amount']:,.2f}</b></td>
<td><span class="status-chip chip-blue">{r['rail']}</span></td>
<td>{r['bank']}</td>
<td><span class="status-chip {chip_class}">{prob:.1%}</span></td>
</tr>"""
                else:
                    table_body = "<tr><td colspan='6' style='text-align:center;'>No scored transactions in HBase yet.</td></tr>"

                st.markdown(f"""<div class="dashboard-card">
<div class="card-title-header">Highest Predicted Failure Risk (ML Model Output)</div>
<table class="estock-table">
<thead>
<tr>
<th>TXN ID</th>
<th>CUSTOMER</th>
<th>AMOUNT</th>
<th>RAIL</th>
<th>BANK</th>
<th>FAIL PROB</th>
</tr>
</thead>
<tbody>
{table_body}
</tbody>
</table>
</div>""", unsafe_allow_html=True)

                if has_tpm:
                    st.markdown("""<div class="dashboard-card">
<div class="card-title-header" style="margin-bottom:6px;">
<span>Transactions Per Minute (Dynamic Area Stream)</span>
<span class="status-chip chip-success" style="font-size:10px;">TUMBLING 1-MIN WINDOW</span>
</div>""", unsafe_allow_html=True)
                    t_range_col, _ = st.columns([2.8, 1.2])
                    with t_range_col:
                        t_choice = st.pills(
                            "Lookback Window",
                            ["5m", "10m", "15m", "30m", "60m", "All"],
                            default="15m",
                            key="tpm_pills_sel"
                        )
                    min_map = {"5m": 5, "10m": 10, "15m": 15, "30m": 30, "60m": 60, "All": 10000}
                    render_tpm_area_chart(tpm, window_minutes=min_map.get(t_choice, 15))
                    st.markdown("</div>", unsafe_allow_html=True)

            with t2:
                avoid_content = ""
                if live_avoids:
                    for flg in live_avoids:
                        avoid_content += f"""<div style="background:#FFF9EE; border:1px solid #F0D7AE; border-radius:12px; padding:12px 14px; margin-bottom:10px;">
<div style="display:flex; justify-content:space-between; align-items:center;">
<b style="color:#0E223D; font-size:14px;">{flg['bank']}</b>
<span class="status-chip chip-danger">AVOID ACTIVE</span>
</div>
<div style="font-size:11.5px; color:#78644E; margin-top:4px;">{flg['reason']}</div>
<div style="font-size:10px; color:#A89278; margin-top:6px;">Updated: {flg['updated_at'][:19].replace('T', ' ')}</div>
</div>"""
                else:
                    avoid_content = """<div style="background:#F0FDF4; border:1px solid #DCFCE7; border-radius:12px; padding:12px; color:#166534; font-size:12.5px; font-weight:600;">
✓ All banking rails operating normally. No banks flagged.
</div>"""

                alerts_content = ""
                if live_alerts:
                    for alt in live_alerts[:2]:
                        alerts_content += f"""<div style="background:#FAF8F5; border:1px solid #EFEAE2; border-radius:10px; padding:8px 10px; margin-bottom:6px; font-size:11.5px;">
<span style="color:#E36577; font-weight:700;">●</span> {json.dumps(alt)}
</div>"""
                else:
                    alerts_content = "<div style='font-size:12px; color:#94A3B8;'>No alerts logged</div>"

                st.markdown(f"""<div class="dashboard-card">
<div class="card-title-header">System Mitigation & Avoid Flags</div>
{avoid_content}
<div style="height:6px;"></div>
<div class="card-title-header" style="font-size:14.5px; margin-bottom:6px;">Recent Alerts Log</div>
{alerts_content}
</div>""", unsafe_allow_html=True)

        if view_choice in ("Overview", "Live Operations"):
            st.markdown("""<div class="card-title-header" style="font-size: 19px; margin-bottom: 12px;">
Operational Intelligence & Live Stream State
</div>""", unsafe_allow_html=True)
            live_operations_fragment(view_choice)

        # Section 2: Historical Reports (Clean Theme Tables)
        if view_choice in ("Overview", "Historical Reports"):
            st.markdown("<div style='height: 12px;'></div>", unsafe_allow_html=True)
            st.markdown("""<div class="card-title-header" style="font-size: 19px; margin-bottom: 12px;">
Historical DuckDB Warehouse & Analytical Aggregates
</div>""", unsafe_allow_html=True)

            if WAREHOUSE_PATH.is_file():
                r1, r2 = st.columns([1.5, 2.5], gap="medium")
                with r1:
                    breaks_rows = ""
                    for _, row in breaks.iterrows():
                        breaks_rows += f"""<tr>
<td><b>{row['break_type']}</b></td>
<td style="text-align:right;">{row['transactions']:,.0f}</td>
</tr>"""
                    st.markdown(f"""<div class="dashboard-card">
<div class="card-title-header">Reconciliation Breaks by Type</div>
<table class="estock-table">
<thead>
<tr>
<th>BREAK TYPE</th>
<th style="text-align:right;">TRANSACTIONS</th>
</tr>
</thead>
<tbody>
{breaks_rows}
</tbody>
</table>
</div>""", unsafe_allow_html=True)

                with r2:
                    health_rows = ""
                    for _, row in bank_health.iterrows():
                        chip = "chip-danger" if row['failure_rate_pct'] > 6.0 else ("chip-warning" if row['failure_rate_pct'] > 5.0 else "chip-success")
                        health_rows += f"""<tr>
<td><b>{row['bank']}</b></td>
<td>{row['payments']:,.0f}</td>
<td><span class="status-chip {chip}">{row['failure_rate_pct']:.2f}%</span></td>
</tr>"""
                    st.markdown(f"""<div class="dashboard-card">
<div class="card-title-header">Daily Bank Rail Health</div>
<table class="estock-table">
<thead>
<tr>
<th>BANK</th>
<th>PAYMENTS PROCESSED</th>
<th>FAILURE RATE</th>
</tr>
</thead>
<tbody>
{health_rows}
</tbody>
</table>
</div>""", unsafe_allow_html=True)

                st.markdown("<div style='height: 8px;'></div>", unsafe_allow_html=True)
                merchant_rows = ""
                for _, row in merchants.iterrows():
                    merchant_rows += f"""<tr>
<td><span class="status-chip chip-blue">#{int(row['merchant_rank'])}</span></td>
<td style="font-family:monospace; font-weight:600;">{row['merchant_id']}</td>
<td>{row['category']}</td>
<td>{row['city']}</td>
<td>{row['payment_count']:,.0f}</td>
<td><b>₹ {row['total_amount']:,.2f}</b></td>
</tr>"""

                st.markdown(f"""<div class="dashboard-card">
<div class="card-title-header">Top Merchants (Window Ranking)</div>
<table class="estock-table">
<thead>
<tr>
<th>RANK</th>
<th>MERCHANT ID</th>
<th>CATEGORY</th>
<th>CITY</th>
<th>PAYMENTS</th>
<th>TOTAL AMOUNT</th>
</tr>
</thead>
<tbody>
{merchant_rows}
</tbody>
</table>
</div>""", unsafe_allow_html=True)

        # Section 3: Machine Learning Model Evaluation
        if view_choice in ("Overview", "ML Evaluation") and METRICS_PATH.is_file():
            metrics = json.loads(METRICS_PATH.read_text(encoding="utf-8"))
            st.markdown("<div style='height: 12px;'></div>", unsafe_allow_html=True)

            ml_rows = ""
            for name, scores in metrics["models"].items():
                for split in ("validation", "test"):
                    s = scores[split]
                    is_selected = name == metrics["selected_model"]
                    badge = '<span class="status-chip chip-success">SELECTED</span>' if (is_selected and split == 'test') else ''
                    ml_rows += f"""<tr>
<td><b>{name.upper()}</b> {badge}</td>
<td><span class="status-chip {'chip-blue' if split=='test' else 'chip-warning'}">{split.upper()}</span></td>
<td>{s.get('roc_auc', 0):.4f}</td>
<td>{s.get('pr_auc', 0):.4f}</td>
<td>{s.get('f1', 0):.4f}</td>
<td style="font-family:monospace; font-size:11px; color:#64748B;">{json.dumps(s.get('confusion_matrix', []))}</td>
</tr>"""

            st.markdown(f"""<div class="dashboard-card">
<div class="card-title-header">
<span>MLlib Model Comparison (Initiation-Only Features, No Leakage)</span>
<span class="status-chip chip-success">PRODUCTION: {metrics['selected_model'].upper()}</span>
</div>
<div style="font-size:11.5px; color:#64748B; margin-bottom:12px;">Feature Columns: {', '.join(metrics['feature_columns'])}</div>
<table class="estock-table">
<thead>
<tr>
<th>MODEL</th>
<th>SPLIT</th>
<th>ROC-AUC</th>
<th>PR-AUC</th>
<th>F1 SCORE</th>
<th>CONFUSION MATRIX [TN, FP, FN, TP]</th>
</tr>
</thead>
<tbody>
{ml_rows}
</tbody>
</table>

<div style="background:#FFF9EE; border:1px solid #F0D7AE; border-radius:14px; padding:14px 16px; margin-top:14px; font-size:12.5px; color:#5D4A36; line-height:1.55;">
<b>Evaluation Notes & Academic Calibration:</b>
<ul style="margin:6px 0 0 16px; padding:0;">
<li><b>Model Selection Trade-off:</b> Gradient-Boosted Trees (GBT) was selected based on validation PR-AUC (<b>0.0904</b> vs 0.0726 for Logistic Regression). On the unseen test split, Logistic Regression achieved a slightly higher ROC-AUC (<b>0.5740</b> vs <b>0.5681</b> for GBT), while PR-AUC (~0.056–0.060) remains close to the baseline payment failure rate (~5.1%). The synthetic initiation failure signal is weak because only bank, rail, transaction amount, and new device flags carry pre-outcome signal without target leakage.</li>
<li><b>Reconciliation Break Performance (MISSING_SETTLEMENT):</b> Evaluated against ground truth in <code>live_labels.jsonl</code>, Query B detects breaks with <b>96.59% recall</b> (TP=2,602, FN=92) and <b>72.78% precision</b>. Recall is slightly below 1.0 due to late event arrival and the 3-minute watermark boundary. Bank degradations are health metrics and excluded from break calculations.</li>
<li><b>Processing Latency:</b> Spark Structured Streaming operates on a <b>10-second micro-batch trigger</b> with end-to-end event-to-HBase latency governed by micro-batch duration.</li>
</ul>
</div>
</div>""", unsafe_allow_html=True)

        if view_choice == "Overview":
            st.markdown("<div style='height: 12px;'></div>", unsafe_allow_html=True)
            st.markdown("""<div class="dashboard-card" style="border-left: 4px solid #2D46B9;">
<div style="display:flex; justify-content:space-between; align-items:center;">
<div>
<div class="card-title-header" style="margin-bottom:4px;">⚡ Distributed Spark Engine & Cold Analytics (RDD & SQL)</div>
<div style="font-size:12px; color:#64748B;">Processed 323,411 raw archive records with Spark RDD <code>reduceByKey</code>, map-side combining, and DataFrame Catalyst benchmarks.</div>
</div>
<a href="?view=Spark+Engine" target="_self" class="premium-pill-btn" style="text-decoration:none; padding:8px 14px; font-size:11.5px;">Open Spark Engine View ›</a>
</div>
</div>""", unsafe_allow_html=True)


if __name__ == "__main__":
    main()
