import argparse
import hashlib
import json
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path

import happybase
from kafka import KafkaConsumer, KafkaProducer
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
from settings import (
    HBASE_HOST,
    HBASE_PORT,
    HBASE_TIMEOUT_MS,
    KAFKA_BOOTSTRAP_SERVERS,
)


METRICS_PATH = Path("data/metrics/rail_health")
STATE_PATH = Path("data/monitoring.sqlite")
ALERT_LOG = Path("data/alerts.log")
ALERT_TOPIC = "alerts"
HEALTH_SCHEMA = StructType([
    StructField("window_start", TimestampType()),
    StructField("window_end", TimestampType()),
    StructField("bank", StringType()),
    StructField("rail", StringType()),
    StructField("responses", LongType()),
    StructField("failures", LongType()),
    StructField("success_rate", DoubleType()),
    StructField("avg_latency_ms", DoubleType()),
    StructField("batch_id", LongType()),
    StructField("written_at", TimestampType()),
])


def as_utc(value):
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def set_bank_avoid(bank, reason, avoid=True):
    if not bank:
        raise ValueError("bank is required to update the HBase avoid flag")
    connection = happybase.Connection(
        HBASE_HOST, port=HBASE_PORT, timeout=HBASE_TIMEOUT_MS
    )
    try:
        connection.open()
        table = connection.table("rail_metrics")
        row_key = f"AVOID#{bank}".encode("utf-8")
        table.put(row_key, {
            b"m:bank": bank.encode("utf-8"),
            b"m:avoid": b"true" if avoid else b"false",
            b"m:reason": reason.encode("utf-8"),
            b"m:updated_at": datetime.now(timezone.utc).isoformat().encode("ascii"),
        })
    finally:
        connection.close()


def initialize_state():
    STATE_PATH.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(STATE_PATH, timeout=30)
    connection.execute("PRAGMA journal_mode=WAL")
    connection.executescript("""
        CREATE TABLE IF NOT EXISTS bank_windows (
            bank TEXT NOT NULL,
            window_start INTEGER NOT NULL,
            window_end INTEGER NOT NULL,
            responses INTEGER NOT NULL,
            failures INTEGER NOT NULL,
            observed_at INTEGER NOT NULL,
            PRIMARY KEY (bank, window_start)
        );
        CREATE TABLE IF NOT EXISTS alert_cooldowns (
            bank TEXT PRIMARY KEY,
            last_alert_at INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS active_avoids (
            bank TEXT PRIMARY KEY,
            avoided_at INTEGER NOT NULL,
            reason TEXT
        );
    """)
    connection.commit()
    sync_existing_hbase_avoids(connection)
    return connection


def sync_existing_hbase_avoids(connection):
    try:
        h_conn = happybase.Connection(
            HBASE_HOST, port=HBASE_PORT, timeout=HBASE_TIMEOUT_MS
        )
        h_conn.open()
        tbl = h_conn.table("rail_metrics")
        now = int(time.time())
        for _, values in tbl.scan(row_prefix=b"AVOID#"):
            is_avoid = values.get(b"m:avoid", b"false").decode("ascii").lower() == "true"
            bank = values.get(b"m:bank", b"").decode("utf-8")
            reason = values.get(b"m:reason", b"").decode("utf-8")
            updated_str = values.get(b"m:updated_at", b"").decode("ascii")
            if is_avoid and bank:
                try:
                    updated_ts = int(datetime.fromisoformat(updated_str).timestamp())
                except Exception:
                    updated_ts = now - 601
                connection.execute(
                    """INSERT OR IGNORE INTO active_avoids (bank, avoided_at, reason)
                       VALUES (?, ?, ?)""",
                    (bank, updated_ts, reason),
                )
        connection.commit()
        h_conn.close()
    except Exception as e:
        print(f"[monitor] note: could not sync initial HBase avoids: {e}")


def process_health_batch(batch_df, batch_id, producer, threshold, cooldown_seconds):
    if batch_df.isEmpty():
        return
    latest_version = Window.partitionBy(
        "bank", "rail", "window_start"
    ).orderBy(F.col("batch_id").desc(), F.col("written_at").desc())
    latest = (
        batch_df.filter(
            F.col("bank").isNotNull()
            & F.col("rail").isNotNull()
            & F.col("window_start").isNotNull()
            & F.col("window_end").isNotNull()
            & (F.col("responses") > 0)
        )
        .withColumn("_rank", F.row_number().over(latest_version))
        .filter(F.col("_rank") == 1)
        .groupBy("bank", "window_start", "window_end")
        .agg(
            F.sum("responses").cast("long").alias("responses"),
            F.sum("failures").cast("long").alias("failures"),
            F.max("written_at").alias("written_at"),
        )
        .collect()
    )
    now = int(time.time())
    freshness_cutoff = now - 15 * 60
    connection = initialize_state()
    alerts = []
    try:
        connection.execute("BEGIN IMMEDIATE")
        for row in latest:
            start = int(as_utc(row["window_start"]).timestamp())
            end = int(as_utc(row["window_end"]).timestamp())
            observed = (
                int(as_utc(row["written_at"]).timestamp())
                if row["written_at"] is not None
                else now
            )
            if end < freshness_cutoff:
                continue
            connection.execute(
                """INSERT INTO bank_windows
                   (bank, window_start, window_end, responses, failures, observed_at)
                   VALUES (?, ?, ?, ?, ?, ?)
                   ON CONFLICT(bank, window_start) DO UPDATE SET
                     window_end=excluded.window_end,
                     responses=excluded.responses,
                     failures=excluded.failures,
                     observed_at=MAX(bank_windows.observed_at, excluded.observed_at)""",
                (
                    row["bank"],
                    start,
                    end,
                    int(row["responses"]),
                    int(row["failures"] or 0),
                    observed,
                ),
            )

        banks = [
            row[0]
            for row in connection.execute(
                "SELECT DISTINCT bank FROM bank_windows"
            ).fetchall()
        ]
        for bank in banks:
            windows = connection.execute(
                """SELECT window_start, window_end, responses, failures
                   FROM bank_windows
                   WHERE bank = ? AND window_end >= ?
                   ORDER BY window_start DESC
                   LIMIT 2""",
                (bank, freshness_cutoff),
            ).fetchall()
            if len(windows) != 2:
                continue
            newest, previous = windows
            if newest[0] - previous[0] != 60:
                continue
            if min(newest[2], previous[2]) <= 0:
                continue
            latest_rate = newest[3] / newest[2]
            previous_rate = previous[3] / previous[2]
            if latest_rate <= threshold or previous_rate <= threshold:
                continue
            state = connection.execute(
                "SELECT last_alert_at FROM alert_cooldowns WHERE bank = ?",
                (bank,),
            ).fetchone()
            if state and now - state[0] < cooldown_seconds:
                continue
            latest_start = datetime.fromtimestamp(
                newest[0], timezone.utc
            ).isoformat()
            previous_start = datetime.fromtimestamp(
                previous[0], timezone.utc
            ).isoformat()
            alert_id = hashlib.sha256(
                f"{bank}|{previous[0]}|{newest[0]}".encode("utf-8")
            ).hexdigest()
            alerts.append({
                "alert_id": alert_id,
                "alert_type": "BANK_FAILURE_RATE_HIGH",
                "bank": bank,
                "threshold": threshold,
                "previous_window_start": previous_start,
                "previous_failure_rate": previous_rate,
                "current_window_start": latest_start,
                "current_failure_rate": latest_rate,
                "created_at": datetime.now(timezone.utc).isoformat(),
                "recommended_action": "AVOID",
                "batch_id": batch_id,
            })
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()

    for alert in alerts:
        payload = json.dumps(alert, separators=(",", ":")).encode("utf-8")
        producer.send(
            ALERT_TOPIC,
            key=alert["bank"].encode("utf-8"),
            value=payload,
        ).get(timeout=15)
        avoid_reason = (
            f"Failure rate {alert['current_failure_rate']:.1%} exceeded "
            f"{threshold:.1%} in two consecutive windows."
        )
        set_bank_avoid(alert["bank"], reason=avoid_reason, avoid=True)
        state = initialize_state()
        try:
            state.execute(
                """INSERT INTO alert_cooldowns (bank, last_alert_at)
                   VALUES (?, ?)
                   ON CONFLICT(bank) DO UPDATE SET last_alert_at=excluded.last_alert_at""",
                (alert["bank"], now),
            )
            state.execute(
                """INSERT INTO active_avoids (bank, avoided_at, reason)
                   VALUES (?, ?, ?)
                   ON CONFLICT(bank) DO UPDATE SET avoided_at=excluded.avoided_at, reason=excluded.reason""",
                (alert["bank"], now, avoid_reason),
            )
            state.commit()
        finally:
            state.close()
        print(
            f"[alert] {alert['alert_id']} bank={alert['bank']} "
            f"failure_rate={alert['current_failure_rate']:.1%}; "
            "published and HBase avoid flag set"
        )

    # Auto-expire or clear AVOID flags when bank health recovers (<15% for 2 windows) or after 10 minutes
    recovering_banks = []
    state = initialize_state()
    try:
        active = state.execute(
            "SELECT bank, avoided_at, reason FROM active_avoids"
        ).fetchall()
        for bank, avoided_at, _ in active:
            time_expired = (now - avoided_at) >= 600
            windows = state.execute(
                """SELECT window_start, window_end, responses, failures
                   FROM bank_windows
                   WHERE bank = ?
                   ORDER BY window_start DESC
                   LIMIT 2""",
                (bank,),
            ).fetchall()
            rate_normalized = False
            latest_r = 0.0
            if len(windows) == 2:
                newest, previous = windows
                if newest[2] > 0 and previous[2] > 0:
                    latest_r = newest[3] / newest[2]
                    prev_r = previous[3] / previous[2]
                    if latest_r <= threshold and prev_r <= threshold:
                        rate_normalized = True
            elif time_expired:
                pass

            if time_expired or rate_normalized:
                cause = (
                    f"failure rate normalized to {latest_r:.1%} (< {threshold:.1%} for 2 windows)"
                    if rate_normalized
                    else "10-minute cooldown expired"
                )
                recovering_banks.append((bank, cause, latest_r))
                state.execute("DELETE FROM active_avoids WHERE bank = ?", (bank,))
        state.commit()
    finally:
        state.close()

    for bank, cause, rate in recovering_banks:
        clear_reason = f"Failure rate normalized ({cause})"
        set_bank_avoid(bank, reason=clear_reason, avoid=False)
        recovery_alert = {
            "alert_id": hashlib.sha256(f"CLEAR|{bank}|{now}".encode("utf-8")).hexdigest(),
            "alert_type": "BANK_RECOVERY",
            "bank": bank,
            "current_failure_rate": rate,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "recommended_action": "RESUME_NORMAL_ROUTING",
            "reason": clear_reason,
        }
        producer.send(
            ALERT_TOPIC,
            key=bank.encode("utf-8"),
            value=json.dumps(recovery_alert, separators=(",", ":")).encode("utf-8"),
        )
        print(f"[recovery] bank={bank} avoid flag cleared in HBase: {cause}")


def monitor(threshold, cooldown_minutes):
    if not METRICS_PATH.is_dir():
        raise FileNotFoundError(
            f"Query B rail-health output not found: {METRICS_PATH}; run query_b.py first."
        )
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("paypulse_bank_monitor")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        acks="all",
        value_serializer=None,
    )
    stream = (
        spark.readStream.schema(HEALTH_SCHEMA)
        .option("maxFilesPerTrigger", 20)
        .json(METRICS_PATH.as_posix())
    )
    query = (
        stream.writeStream.foreachBatch(
            lambda batch, batch_id: process_health_batch(
                batch,
                batch_id,
                producer,
                threshold,
                cooldown_minutes * 60,
            )
        )
        .option("checkpointLocation", "checkpoints/monitoring")
        .trigger(processingTime="10 seconds")
        .start()
    )
    print(
        f"Bank monitor running: alert threshold > {threshold:.1%} "
        f"for 2 consecutive windows; cooldown={cooldown_minutes} minutes."
    )
    try:
        query.awaitTermination()
    finally:
        producer.flush()
        producer.close()
        spark.stop()


def notify(from_beginning):
    consumer = KafkaConsumer(
        ALERT_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id="paypulse-alert-notifier",
        auto_offset_reset="earliest" if from_beginning else "latest",
        enable_auto_commit=True,
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
    )
    ALERT_LOG.parent.mkdir(parents=True, exist_ok=True)
    print(f"Alert notifier listening on Kafka topic '{ALERT_TOPIC}'. Ctrl+C to stop.")
    try:
        with ALERT_LOG.open("a", encoding="utf-8") as log:
            for record in consumer:
                message = json.dumps(record.value, sort_keys=True)
                print(f"[notification] {message}")
                log.write(message + "\n")
                log.flush()
    finally:
        consumer.close()


def main():
    parser = argparse.ArgumentParser(
        description="Monitor bank health, publish alerts, and update HBase avoid flags."
    )
    subparsers = parser.add_subparsers(dest="mode", required=True)
    monitor_parser = subparsers.add_parser("monitor")
    monitor_parser.add_argument("--threshold", type=float, default=0.15)
    monitor_parser.add_argument("--cooldown-minutes", type=int, default=30)
    notify_parser = subparsers.add_parser("notify")
    notify_parser.add_argument("--from-beginning", action="store_true")
    args = parser.parse_args()

    if args.mode == "monitor":
        if not 0 < args.threshold < 1:
            parser.error("--threshold must be between 0 and 1")
        if args.cooldown_minutes < 1:
            parser.error("--cooldown-minutes must be at least 1")
        monitor(args.threshold, args.cooldown_minutes)
    else:
        notify(args.from_beginning)


if __name__ == "__main__":
    main()
