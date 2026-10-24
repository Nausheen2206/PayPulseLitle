import json
from pathlib import Path

import duckdb
import happybase
import pandas as pd
import streamlit as st
from thriftpy2.transport import TTransportException

from settings import HBASE_HOST, HBASE_PORT

WAREHOUSE_PATH = Path("data/warehouse.duckdb")
METRICS_PATH = Path("data/ml_metrics.json")
ALERT_LOG = Path("data/alerts.log")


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
            LIMIT 20
        """).df()
        return breaks, bank_health, tpm, merchants
    finally:
        connection.close()


@st.cache_data(ttl=8, show_spinner=False)
def load_hbase_live():
    connection = happybase.Connection(
        HBASE_HOST,
        port=HBASE_PORT,
        timeout=5000,
    )
    try:
        connection.open()
        metrics_table = connection.table("rail_metrics")
        tpm = []
        for row_key, values in metrics_table.scan(
            row_prefix=b"ALL#ALL#",
            columns=[
                b"m:window_start",
                b"m:txn_count",
                b"m:volume",
            ],
            limit=100,
        ):
            tpm.append({
                "window_start": values.get(b"m:window_start", b"").decode("utf-8"),
                "transactions_per_minute": int(
                    values.get(b"m:txn_count", b"0").decode("ascii")
                ),
                "volume": float(values.get(b"m:volume", b"0").decode("ascii")),
            })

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
        for _, values in transactions_table.scan(columns=columns, limit=20000):
            raw_probability = values.get(b"r:fail_prob")
            if raw_probability is None:
                continue
            transactions.append({
                "transaction_id": values.get(b"d:transaction_id", b"").decode("utf-8"),
                "customer_id": values.get(b"d:customer_id", b"").decode("utf-8"),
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

        avoid_flags = []
        for row_key, values in metrics_table.scan(
            row_prefix=b"AVOID#",
            columns=[b"m:bank", b"m:avoid", b"m:reason", b"m:updated_at"],
        ):
            avoid_flags.append({
                "bank": values.get(b"m:bank", b"").decode("utf-8"),
                "avoid": values.get(b"m:avoid", b"false").decode("ascii"),
                "reason": values.get(b"m:reason", b"").decode("utf-8"),
                "updated_at": values.get(b"m:updated_at", b"").decode("utf-8"),
            })
        return tpm, transactions[:20], avoid_flags
    finally:
        connection.close()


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


def render_reports():
    st.subheader("Historical reports")
    if not WAREHOUSE_PATH.is_file():
        st.info("Run `python etl.py` to build the DuckDB reports.")
        return

    breaks, bank_health, tpm, merchants = load_report_data()
    col1, col2 = st.columns(2)
    with col1:
        st.markdown("**Detected breaks by type**")
        st.bar_chart(breaks.set_index("break_type"), y="transactions")
    with col2:
        st.markdown("**Payment failure rate by bank**")
        st.bar_chart(bank_health.set_index("bank"), y="failure_rate_pct")

    st.markdown("**Transactions per minute (archive)**")
    if not tpm.empty:
        st.line_chart(tpm.set_index("minute_start"), y="transactions_per_minute")
    else:
        st.info("No archived TPM windows yet.")

    st.markdown("**Top merchants**")
    st.dataframe(merchants, use_container_width=True, hide_index=True)

    st.markdown("**ML model evaluation**")
    if not METRICS_PATH.is_file():
        st.info("Run `python train_model.py` to train and evaluate ML models.")
        return
    metrics = json.loads(METRICS_PATH.read_text(encoding="utf-8"))
    st.caption(
        f"Selected by validation PR-AUC: {metrics['selected_model']} | "
        f"features: {', '.join(metrics['feature_columns'])}"
    )
    model_rows = []
    for name, scores in metrics["models"].items():
        for split in ("validation", "test"):
            row = {"model": name, "split": split}
            row.update(scores[split])
            row["confusion_matrix"] = json.dumps(row["confusion_matrix"])
            model_rows.append(row)
    st.dataframe(pd.DataFrame(model_rows), use_container_width=True, hide_index=True)


@st.fragment(run_every="10s")
def render_live_ops():
    st.subheader("Live operations (refreshes every 10 seconds)")
    try:
        tpm, risky, avoid_flags = load_hbase_live()
    except (OSError, TTransportException) as error:
        st.error(
            f"Cannot connect to HBase at {HBASE_HOST}:{HBASE_PORT}: {error}. "
            "Start the HBase service and run init_hbase.py."
        )
        return

    if tpm:
        tpm_frame = pd.DataFrame(tpm).sort_values("window_start")
        st.markdown("**Live TPM from HBase**")
        st.line_chart(
            tpm_frame.set_index("window_start"),
            y="transactions_per_minute",
        )
        latest = tpm_frame.iloc[-1]
        st.metric(
            "Latest transactions per minute",
            int(latest["transactions_per_minute"]),
        )
    else:
        st.info("No TPM rows in HBase yet; start Query B and the HBase writer.")

    st.markdown("**Highest predicted failure risk**")
    if risky:
        st.dataframe(pd.DataFrame(risky), use_container_width=True, hide_index=True)
    else:
        st.info("No scored transactions in HBase yet.")

    st.markdown("**Bank avoid flags**")
    if avoid_flags:
        st.dataframe(
            pd.DataFrame(avoid_flags),
            use_container_width=True,
            hide_index=True,
        )
    else:
        st.info("No banks currently have an avoid flag.")

    st.markdown("**Recent alerts**")
    alerts = load_alerts()
    if alerts:
        st.dataframe(pd.DataFrame(alerts), use_container_width=True, hide_index=True)
    else:
        st.info("No notifier alerts have been logged yet.")


def main():
    st.set_page_config(page_title="PayPulse Lite", layout="wide")
    st.title("PayPulse Lite")
    st.caption("Real-time payment rail intelligence and reconciliation monitoring")
    reports_tab, live_tab = st.tabs(["Reports", "Live Ops"])
    with reports_tab:
        render_reports()
    with live_tab:
        render_live_ops()


if __name__ == "__main__":
    main()
