import argparse
import hashlib
import json
import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path

import happybase
from settings import HBASE_BATCH_SIZE, HBASE_HOST, HBASE_PORT, HBASE_TIMEOUT_MS
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


OUTPUT_ROOT = Path("data/processed")
METRICS_ROOT = Path("data/metrics")
CHECKPOINT_ROOT = Path("checkpoints/hbase_writer")
INDEX_PATH = Path("data/hbase_txn_index.sqlite")
MAX_TS_MS = 9_999_999_999_999

EVENT_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("source_topic", StringType()),
    StructField("event_type", StringType()),
    StructField("transaction_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("merchant_id", StringType()),
    StructField("event_time", TimestampType()),
    StructField("amount", DoubleType()),
    StructField("currency", StringType()),
    StructField("rail", StringType()),
    StructField("bank", StringType()),
    StructField("status", StringType()),
    StructField("response_code", StringType()),
    StructField("response_time_ms", LongType()),
    StructField("error_code", StringType()),
    StructField("settlement_type", StringType()),
    StructField("device_id", StringType()),
    StructField("device_os", StringType()),
    StructField("is_new_device", BooleanType()),
    StructField("city", StringType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("telemetry_network", StringType()),
    StructField("telemetry_battery", IntegerType()),
    StructField("session_id", StringType()),
    StructField("page", StringType()),
    StructField("amount_shown", DoubleType()),
    StructField("retry_count", IntegerType()),
    StructField("error_hint", StringType()),
    StructField("raw_payload", StringType()),
    StructField("ingest_time", TimestampType()),
])

RAIL_METRIC_SCHEMA = StructType([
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

TPM_SCHEMA = StructType([
    StructField("window_start", TimestampType()),
    StructField("window_end", TimestampType()),
    StructField("txn_count", LongType()),
    StructField("volume", DoubleType()),
    StructField("batch_id", LongType()),
    StructField("written_at", TimestampType()),
])

BREAK_SCHEMA = StructType([
    StructField("transaction_id", StringType()),
    StructField("bank", StringType()),
    StructField("rail", StringType()),
    StructField("debit_time", TimestampType()),
    StructField("break_type", StringType()),
    StructField("batch_id", LongType()),
    StructField("written_at", TimestampType()),
])

EVENT_TOPICS = ("payments", "bank_responses", "settlements", "device_telemetry")
DB_LOCK = threading.Lock()


def timestamp_millis(value):
    if value is None:
        raise ValueError("Transaction event_time is required for the HBase row key")
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return int(value.timestamp() * 1000)


def transaction_row_key(customer_id, event_time, transaction_id):
    if not customer_id or not transaction_id:
        raise ValueError("customer_id and transaction_id are required for transactions")
    salt = hashlib.sha256(customer_id.encode("utf-8")).hexdigest()[:2]
    reverse_timestamp = MAX_TS_MS - timestamp_millis(event_time)
    return (
        f"{salt}#{customer_id}#{reverse_timestamp:019d}#{transaction_id}"
        .encode("utf-8")
    )


def text(value):
    if value is None:
        return None
    return str(value).encode("utf-8")


def cell_values(family, values):
    return {
        f"{family}:{qualifier}".encode("ascii"): text(value)
        for qualifier, value in values.items()
        if value is not None
    }


def init_index():
    INDEX_PATH.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(INDEX_PATH, timeout=30)
    db.execute("PRAGMA journal_mode=WAL")
    db.executescript("""
        CREATE TABLE IF NOT EXISTS transaction_keys (
            transaction_id TEXT PRIMARY KEY,
            row_key BLOB NOT NULL,
            customer_id TEXT NOT NULL,
            event_time TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS processed_events (
            event_id TEXT PRIMARY KEY
        );
        CREATE TABLE IF NOT EXISTS customer_hour_counts (
            customer_id TEXT NOT NULL,
            hour TEXT NOT NULL,
            event_count INTEGER NOT NULL,
            PRIMARY KEY (customer_id, hour)
        );
        CREATE TABLE IF NOT EXISTS customer_last_seen (
            customer_id TEXT PRIMARY KEY,
            event_time TEXT NOT NULL,
            device_id TEXT,
            device_os TEXT,
            city TEXT,
            latitude TEXT,
            longitude TEXT
        );
        CREATE TABLE IF NOT EXISTS pending_events (
            event_id TEXT PRIMARY KEY,
            transaction_id TEXT NOT NULL,
            source_topic TEXT NOT NULL,
            payload TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS pending_breaks (
            transaction_id TEXT PRIMARY KEY,
            payload TEXT NOT NULL
        );
    """)
    db.commit()
    return db


def event_timestamp_text(value):
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc).isoformat()
    if value is None:
        return None
    parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc).isoformat()


def merge_cells(mutations, table, row_key, values):
    if values:
        mutations.setdefault((table, row_key), {}).update(values)


def record_reconciliation_break(db, event, mutations):
    transaction_id = event["transaction_id"]
    stored = db.execute(
        "SELECT row_key FROM transaction_keys WHERE transaction_id = ?",
        (transaction_id,),
    ).fetchone()
    if not stored:
        db.execute(
            """INSERT INTO pending_breaks (transaction_id, payload)
               VALUES (?, ?)
               ON CONFLICT(transaction_id) DO UPDATE SET payload=excluded.payload""",
            (transaction_id, json.dumps(event, default=str, sort_keys=True)),
        )
        return False

    debit_time = event["debit_time"]
    if isinstance(debit_time, datetime):
        debit_time = debit_time.isoformat()
    merge_cells(
        mutations,
        "transactions",
        stored[0],
        cell_values("s", {
            "status": event["break_type"],
            "break_type": event["break_type"],
            "debit_time": debit_time,
            "bank": event.get("bank"),
            "rail": event.get("rail"),
        }),
    )
    return True


def apply_event(db, event, mutations):
    topic = event.get("source_topic")
    event_id = event.get("event_id") or hashlib.sha256(
        (event.get("raw_payload") or json.dumps(event, sort_keys=True)).encode("utf-8")
    ).hexdigest()
    transaction_id = event.get("transaction_id")
    event_time = event_timestamp_text(event.get("event_time"))

    if db.execute(
        "SELECT 1 FROM processed_events WHERE event_id = ?", (event_id,)
    ).fetchone():
        return

    if topic == "payments":
        if not transaction_id or not event.get("customer_id") or not event_time:
            raise ValueError(f"Invalid normalized payment event {event_id}")
        row_key = transaction_row_key(
            event["customer_id"], event["event_time"], transaction_id
        )
        db.execute(
            """INSERT INTO transaction_keys
               (transaction_id, row_key, customer_id, event_time)
               VALUES (?, ?, ?, ?)
               ON CONFLICT(transaction_id) DO NOTHING""",
            (transaction_id, row_key, event["customer_id"], event_time),
        )
        stored = db.execute(
            "SELECT row_key, customer_id, event_time FROM transaction_keys "
            "WHERE transaction_id = ?",
            (transaction_id,),
        ).fetchone()
        row_key, customer_id, stored_time = stored
        merge_cells(
            mutations,
            "transactions",
            row_key,
            cell_values("d", {
                "event_id": event_id,
                "transaction_id": transaction_id,
                "customer_id": customer_id,
                "merchant_id": event.get("merchant_id"),
                "event_time": event_time,
                "amount": event.get("amount"),
                "currency": event.get("currency"),
                "rail": event.get("rail"),
                "bank": event.get("bank"),
                "status": event.get("status"),
                "device_id": event.get("device_id"),
                "device_os": event.get("device_os"),
                "is_new_device": event.get("is_new_device"),
                "city": event.get("city"),
                "latitude": event.get("latitude"),
                "longitude": event.get("longitude"),
            }),
        )
        hour = datetime.fromisoformat(stored_time).strftime("%H")
        db.execute(
            """INSERT INTO customer_hour_counts (customer_id, hour, event_count)
               VALUES (?, ?, 1)
               ON CONFLICT(customer_id, hour)
               DO UPDATE SET event_count = event_count + 1""",
            (customer_id, hour),
        )
        count = db.execute(
            "SELECT event_count FROM customer_hour_counts "
            "WHERE customer_id = ? AND hour = ?",
            (customer_id, hour),
        ).fetchone()[0]
        merge_cells(
            mutations,
            "customer_behavior",
            customer_id.encode("utf-8"),
            cell_values("h", {f"h{hour}": count}),
        )

        last_seen = db.execute(
            "SELECT event_time FROM customer_last_seen WHERE customer_id = ?",
            (customer_id,),
        ).fetchone()
        if not last_seen or event_time >= last_seen[0]:
            last_values = {
                "event_time": event_time,
                "device_id": event.get("device_id"),
                "device_os": event.get("device_os"),
                "city": event.get("city"),
                "latitude": event.get("latitude"),
                "longitude": event.get("longitude"),
            }
            db.execute(
                """INSERT INTO customer_last_seen
                   (customer_id, event_time, device_id, device_os, city, latitude, longitude)
                   VALUES (?, ?, ?, ?, ?, ?, ?)
                   ON CONFLICT(customer_id) DO UPDATE SET
                     event_time=excluded.event_time,
                     device_id=excluded.device_id,
                     device_os=excluded.device_os,
                     city=excluded.city,
                     latitude=excluded.latitude,
                     longitude=excluded.longitude""",
                (
                    customer_id,
                    event_time,
                    text(event.get("device_id")),
                    text(event.get("device_os")),
                    text(event.get("city")),
                    text(event.get("latitude")),
                    text(event.get("longitude")),
                ),
            )
            merge_cells(
                mutations,
                "customer_behavior",
                customer_id.encode("utf-8"),
                cell_values("t", last_values),
            )

        db.execute(
            "INSERT INTO processed_events (event_id) VALUES (?)", (event_id,)
        )
        pending = db.execute(
            "SELECT event_id, source_topic, payload FROM pending_events "
            "WHERE transaction_id = ? ORDER BY source_topic",
            (transaction_id,),
        ).fetchall()
        for pending_id, pending_topic, payload in pending:
            db.execute(
                "DELETE FROM pending_events WHERE event_id = ?", (pending_id,)
            )
            pending_event = json.loads(payload)
            pending_event["source_topic"] = pending_topic
            apply_event(db, pending_event, mutations)
        pending_breaks = db.execute(
            "SELECT payload FROM pending_breaks WHERE transaction_id = ?",
            (transaction_id,),
        ).fetchall()
        for (payload,) in pending_breaks:
            record_reconciliation_break(db, json.loads(payload), mutations)
            db.execute(
                "DELETE FROM pending_breaks WHERE transaction_id = ?",
                (transaction_id,),
            )
        return

    if topic not in ("bank_responses", "settlements"):
        if topic == "device_telemetry":
            customer_id = event.get("customer_id")
            if customer_id and event_time:
                last_seen = db.execute(
                    "SELECT event_time FROM customer_last_seen WHERE customer_id = ?",
                    (customer_id,),
                ).fetchone()
                if not last_seen or event_time >= last_seen[0]:
                    last_values = {
                        "event_time": event_time,
                        "device_id": event.get("device_id"),
                        "device_os": event.get("device_os"),
                        "city": event.get("city"),
                        "latitude": event.get("latitude"),
                        "longitude": event.get("longitude"),
                    }
                    db.execute(
                        """INSERT INTO customer_last_seen
                           (customer_id, event_time, device_id, device_os, city,
                            latitude, longitude)
                           VALUES (?, ?, ?, ?, ?, ?, ?)
                           ON CONFLICT(customer_id) DO UPDATE SET
                             event_time=excluded.event_time,
                             device_id=excluded.device_id,
                             device_os=excluded.device_os,
                             city=excluded.city,
                             latitude=excluded.latitude,
                             longitude=excluded.longitude""",
                        (
                            customer_id,
                            event_time,
                            text(event.get("device_id")),
                            text(event.get("device_os")),
                            text(event.get("city")),
                            text(event.get("latitude")),
                            text(event.get("longitude")),
                        ),
                    )
                    merge_cells(
                        mutations,
                        "customer_behavior",
                        customer_id.encode("utf-8"),
                        cell_values("t", last_values),
                    )
        db.execute("INSERT INTO processed_events (event_id) VALUES (?)", (event_id,))
        return

    key = db.execute(
        "SELECT row_key FROM transaction_keys WHERE transaction_id = ?",
        (transaction_id,),
    ).fetchone()
    if not key:
        db.execute(
            """INSERT INTO pending_events
               (event_id, transaction_id, source_topic, payload)
               VALUES (?, ?, ?, ?)
               ON CONFLICT(event_id) DO NOTHING""",
            (
                event_id,
                transaction_id or "",
                topic,
                json.dumps(event, default=str, sort_keys=True),
            ),
        )
        return

    row_key = key[0]
    if topic == "bank_responses":
        values = cell_values("b", {
            "event_id": event_id,
            "event_time": event_time,
            "status": event.get("status"),
            "response_code": event.get("response_code"),
            "response_time_ms": event.get("response_time_ms"),
            "error_code": event.get("error_code"),
            "bank": event.get("bank"),
            "rail": event.get("rail"),
        })
    else:
        values = cell_values("s", {
            "event_id": event_id,
            "event_time": event_time,
            "status": event.get("status"),
            "amount": event.get("amount"),
            "settlement_type": event.get("settlement_type"),
        })
    merge_cells(mutations, "transactions", row_key, values)
    db.execute("INSERT INTO processed_events (event_id) VALUES (?)", (event_id,))


def write_hbase_mutations(mutations):
    connection = happybase.Connection(
        HBASE_HOST, port=HBASE_PORT, timeout=HBASE_TIMEOUT_MS
    )
    try:
        connection.open()
        tables = {
            "transactions": connection.table("transactions"),
            "customer_behavior": connection.table("customer_behavior"),
        }
        for table_name, table in tables.items():
            table_mutations = [
                (row_key, values)
                for (mutation_table, row_key), values in mutations.items()
                if mutation_table == table_name
            ]
            with table.batch(batch_size=HBASE_BATCH_SIZE) as batch:
                for row_key, values in table_mutations:
                    batch.put(row_key, values)
    finally:
        connection.close()


def process_events(batch_df, batch_id):
    if batch_df.isEmpty():
        return
    priority = F.when(F.col("source_topic") == "payments", 0).otherwise(1)
    records = [
        row.asDict(recursive=True)
        for row in batch_df.withColumn("_priority", priority)
        .orderBy("_priority", "event_time", "event_id")
        .drop("_priority")
        .collect()
    ]
    db = init_index()
    mutations = {}
    try:
        with DB_LOCK:
            db.execute("BEGIN IMMEDIATE")
            try:
                for event in records:
                    apply_event(db, event, mutations)
                write_hbase_mutations(mutations)
                db.commit()
            except Exception:
                db.rollback()
                raise
    finally:
        db.close()
    print(
        f"[hbase events] batch {batch_id}: "
        f"{len(records)} input records, {len(mutations)} row updates"
    )


def process_rail_metrics(batch_df, batch_id):
    if batch_df.isEmpty():
        return
    rows = batch_df.collect()
    connection = happybase.Connection(
        HBASE_HOST, port=HBASE_PORT, timeout=HBASE_TIMEOUT_MS
    )
    try:
        connection.open()
        table = connection.table("rail_metrics")
        with table.batch(batch_size=HBASE_BATCH_SIZE) as batch:
            for row in rows:
                item = row.asDict(recursive=True)
                bank = item.get("bank")
                rail = item.get("rail")
                window_start = item.get("window_start")
                if not bank or not rail or window_start is None:
                    raise ValueError(f"Invalid rail metric row: {item}")
                reverse_timestamp = MAX_TS_MS - timestamp_millis(window_start)
                row_key = (
                    f"{bank}#{rail}#{reverse_timestamp:019d}".encode("utf-8")
                )
                batch.put(row_key, cell_values("m", {
                    "bank": bank,
                    "rail": rail,
                    "window_start": window_start.isoformat(),
                    "window_end": item.get("window_end").isoformat(),
                    "responses": item.get("responses"),
                    "failures": item.get("failures"),
                    "success_rate": item.get("success_rate"),
                    "avg_latency_ms": item.get("avg_latency_ms"),
                    "batch_id": item.get("batch_id", batch_id),
                    "written_at": item.get("written_at").isoformat(),
                }))
    finally:
        connection.close()
    print(f"[hbase rail_metrics] batch {batch_id}: {len(rows)} rows")


def process_tpm(batch_df, batch_id):
    if batch_df.isEmpty():
        return
    rows = batch_df.collect()
    connection = happybase.Connection(
        HBASE_HOST, port=HBASE_PORT, timeout=HBASE_TIMEOUT_MS
    )
    try:
        connection.open()
        table = connection.table("rail_metrics")
        with table.batch(batch_size=HBASE_BATCH_SIZE) as batch:
            for row in rows:
                item = row.asDict(recursive=True)
                window_start = item.get("window_start")
                window_end = item.get("window_end")
                if window_start is None or window_end is None:
                    raise ValueError(f"Invalid TPM row: {item}")
                reverse_timestamp = MAX_TS_MS - timestamp_millis(window_start)
                row_key = (
                    f"ALL#ALL#{reverse_timestamp:019d}".encode("utf-8")
                )
                batch.put(row_key, cell_values("m", {
                    "bank": "ALL",
                    "rail": "ALL",
                    "window_start": window_start.isoformat(),
                    "window_end": window_end.isoformat(),
                    "txn_count": item.get("txn_count"),
                    "volume": item.get("volume"),
                    "batch_id": item.get("batch_id", batch_id),
                    "written_at": (
                        item["written_at"].isoformat()
                        if item.get("written_at") is not None
                        else None
                    ),
                }))
    finally:
        connection.close()
    print(f"[hbase tpm] batch {batch_id}: {len(rows)} rows")


def process_breaks(batch_df, batch_id):
    if batch_df.isEmpty():
        return
    rows = batch_df.collect()
    db = init_index()
    connection = happybase.Connection(
        HBASE_HOST, port=HBASE_PORT, timeout=HBASE_TIMEOUT_MS
    )
    updated = 0
    pending = 0
    try:
        connection.open()
        table = connection.table("transactions")
        with DB_LOCK:
            db.execute("BEGIN IMMEDIATE")
            try:
                mutations = {}
                for row in rows:
                    if record_reconciliation_break(
                        db, row.asDict(recursive=True), mutations
                    ):
                        updated += 1
                    else:
                        pending += 1
                if mutations:
                    with table.batch(batch_size=HBASE_BATCH_SIZE) as batch:
                        for (table_name, row_key), values in mutations.items():
                            if table_name == "transactions":
                                batch.put(row_key, values)
                db.commit()
            except Exception:
                db.rollback()
                raise
    finally:
        db.close()
        connection.close()
    print(
        f"[hbase reconciliation] batch {batch_id}: "
        f"{updated} rows updated, {pending} awaiting payment rows"
    )


def event_stream(spark):
    streams = []
    for topic in EVENT_TOPICS:
        path = str(OUTPUT_ROOT / topic)
        if not Path(path).is_dir():
            raise FileNotFoundError(
                f"Query A output is missing: {path}; run query_a.py first."
            )
        stream = (
            spark.readStream.schema(EVENT_SCHEMA)
            .option("maxFilesPerTrigger", 100)
            .json(path)
            .withColumn("source_topic", F.lit(topic))
        )
        streams.append(stream)
    combined = streams[0]
    for stream in streams[1:]:
        combined = combined.unionByName(stream)
    return combined


def start_query(df, checkpoint, callback):
    return (
        df.writeStream.foreachBatch(callback)
        .option("checkpointLocation", str(checkpoint))
        .trigger(processingTime="10 seconds")
        .start()
    )


def main():
    parser = argparse.ArgumentParser(
        description="Write Query A and Query B outputs to HBase."
    )
    parser.add_argument(
        "--events-only",
        action="store_true",
        help="Skip the Query B rail-metric and reconciliation-break files.",
    )
    args = parser.parse_args()

    from init_hbase import main as initialize_hbase

    initialize_hbase()
    spark = (
        SparkSession.builder.master("local[4]")
        .appName("paypulse_hbase_writer")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    queries = [
        start_query(
            event_stream(spark),
            CHECKPOINT_ROOT / "events",
            process_events,
        )
    ]

    if not args.events_only:
        rail_path = METRICS_ROOT / "rail_health"
        tpm_path = METRICS_ROOT / "tpm"
        breaks_path = METRICS_ROOT / "recon_breaks"
        if not rail_path.is_dir() or not tpm_path.is_dir():
            raise FileNotFoundError(
                "Query B rail-health or TPM output is missing under data/metrics; "
                "run query_b.py first or use --events-only."
            )
        breaks_path.mkdir(parents=True, exist_ok=True)
        rail_stream = (
            spark.readStream.schema(RAIL_METRIC_SCHEMA)
            .option("maxFilesPerTrigger", 100)
            .json(str(rail_path))
        )
        break_stream = (
            spark.readStream.schema(BREAK_SCHEMA)
            .option("maxFilesPerTrigger", 100)
            .json(str(breaks_path))
        )
        tpm_stream = (
            spark.readStream.schema(TPM_SCHEMA)
            .option("maxFilesPerTrigger", 100)
            .json(str(tpm_path))
        )
        queries.extend([
            start_query(
                rail_stream,
                CHECKPOINT_ROOT / "rail_metrics",
                process_rail_metrics,
            ),
            start_query(
                break_stream,
                CHECKPOINT_ROOT / "reconciliation_breaks",
                process_breaks,
            ),
            start_query(
                tpm_stream,
                CHECKPOINT_ROOT / "tpm",
                process_tpm,
            ),
        ])

    print(
        "HBase writer running for transaction/customer records"
        + (
            ""
            if args.events_only
            else ", rail metrics, TPM, and reconciliation breaks"
        )
        + ". Ctrl+C to stop."
    )
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
