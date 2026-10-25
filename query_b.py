import os
import sys
from pathlib import Path

if "HADOOP_HOME" not in os.environ:
    os.environ["HADOOP_HOME"] = "C:\\hadoop"
    os.environ["PATH"] = "C:\\hadoop\\bin;" + os.environ.get("PATH", "")

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from settings import KAFKA_BOOTSTRAP_SERVERS

START = sys.argv[1] if len(sys.argv) > 1 else "latest"   # "earliest" replays the Kafka backlog
WM = "3 minutes"       # watermark (covers the simulator's up-to-120 s late events)
MATCH = "2 minutes"    # a settlement must arrive within this event-time window after the debit

spark = (SparkSession.builder.master("local[4]").appName("query_b")
         .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1")
         .config("spark.sql.shuffle.partitions", "4")
         .config("spark.sql.session.timeZone", "Asia/Kolkata")
         .config("spark.driver.memory", "2g")
         .config("spark.sql.streaming.checkpointFileManagerClass", "org.apache.spark.sql.execution.streaming.FileSystemBasedCheckpointFileManager")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

try:
    jvm = spark._jvm
    clazz = jvm.java.lang.Class.forName("org.apache.hadoop.io.nativeio.NativeIO")
    field = clazz.getDeclaredField("nativeLoaded")
    field.setAccessible(True)
    field.set(None, False)
except Exception:
    pass

PAY_SCHEMA = ("event_id string, transaction_id string, customer_id string, merchant_id string, "
              "event_time string, amount double, currency string, payment_method string, "
              "bank string, status string")
BANK_SCHEMA = ("event_id string, transaction_id string, bank string, payment_method string, "
               "event_time string, response_code string, bank_status string, "
               "response_time_ms long, error_code string")
SETT_SCHEMA = ("event_id string, transaction_id string, merchant_id string, event_time string, "
               "settlement_status string, settled_amount double, settlement_type string")


def source(topic, schema):
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
           .option("subscribe", topic)
           .option("startingOffsets", START)
           .option("maxOffsetsPerTrigger", 20000)
           .option("failOnDataLoss", "false")
           .load())
    return (raw.select(F.from_json(F.col("value").cast("string"), schema).alias("j"))
               .select("j.*")
               .withColumn("event_ts", F.col("event_time").cast("timestamp"))
               .filter(F.col("event_ts").isNotNull() & F.col("transaction_id").isNotNull()))


payments = (source("payments", PAY_SCHEMA)
            .filter((F.col("amount") > 0) & F.col("customer_id").isNotNull()))
bank = source("bank_responses", BANK_SCHEMA)
settle = source("settlements", SETT_SCHEMA)

# ---- 1. TPM: 1-minute tumbling window ----
tpm = (payments.withWatermark("event_ts", WM)
       .dropDuplicates(["event_id", "event_ts"])
       .groupBy(F.window("event_ts", "1 minute"))
       .agg(F.count("*").alias("txn_count"), F.round(F.sum("amount"), 2).alias("volume"))
       .select(F.col("window.start").alias("window_start"),
               F.col("window.end").alias("window_end"), "txn_count", "volume"))

# ---- 2. Bank/rail health: 5-minute window, 1-minute slide ----
health = (bank.withWatermark("event_ts", WM)
          .dropDuplicates(["event_id", "event_ts"])
          .groupBy(F.window("event_ts", "5 minutes", "1 minute"), "bank", "payment_method")
          .agg(F.count("*").alias("responses"),
               F.sum(F.when(F.col("bank_status") == "DEBIT_FAILED", 1).otherwise(0)).alias("failures"),
               F.round(F.avg("response_time_ms"), 1).alias("avg_latency_ms"))
          .select(F.col("window.start").alias("window_start"),
                  F.col("window.end").alias("window_end"),
                  "bank", F.col("payment_method").alias("rail"), "responses", "failures",
                  F.round(1 - F.col("failures") / F.col("responses"), 4).alias("success_rate"),
                  "avg_latency_ms"))

# ---- 3. Reconciliation: successful debit with no settlement (stream-stream left outer join) ----
debits = (bank.filter(F.col("bank_status") == "DEBIT_SUCCESS")
          .select(F.col("transaction_id").alias("b_txn"), "bank",
                  F.col("payment_method").alias("rail"), F.col("event_ts").alias("b_time"))
          .withWatermark("b_time", WM))
settlements = (settle.select(F.col("transaction_id").alias("s_txn"), F.col("event_ts").alias("s_time"))
               .withWatermark("s_time", WM))
breaks = (debits.join(
              settlements,
              F.expr(f"b_txn = s_txn AND s_time >= b_time AND s_time <= b_time + interval {MATCH}"),
              "leftOuter")
          .filter(F.col("s_txn").isNull())
          .select(F.col("b_txn").alias("transaction_id"), "bank", "rail",
                  F.col("b_time").alias("debit_time"),
                  F.lit("MISSING_SETTLEMENT").alias("break_type")))


def write_tpm_to_hbase(batch_df, batch_id):
    try:
        from datetime import datetime, timezone
        import happybase
        from settings import HBASE_HOST, HBASE_PORT
        rows = batch_df.collect()
        conn = happybase.Connection(HBASE_HOST, port=HBASE_PORT, timeout=5000)
        conn.open()
        table = conn.table("rail_metrics")
        MAX_TS_MS = 9999999999999
        with table.batch() as batch:
            for row in rows:
                item = row.asDict(recursive=True)
                ws = item.get("window_start")
                we = item.get("window_end")
                if not ws or not we:
                    continue
                ts_ms = int(ws.timestamp() * 1000) if hasattr(ws, "timestamp") else int(datetime.fromisoformat(str(ws)).timestamp() * 1000)
                reverse_timestamp = MAX_TS_MS - ts_ms
                row_key = f"ALL#ALL#{reverse_timestamp:019d}".encode("utf-8")
                batch.put(row_key, {
                    b"m:bank": b"ALL",
                    b"m:rail": b"ALL",
                    b"m:window_start": ws.isoformat().encode("utf-8") if hasattr(ws, "isoformat") else str(ws).encode("utf-8"),
                    b"m:window_end": we.isoformat().encode("utf-8") if hasattr(we, "isoformat") else str(we).encode("utf-8"),
                    b"m:txn_count": str(item.get("txn_count", 0)).encode("ascii"),
                    b"m:volume": str(item.get("volume", 0.0)).encode("ascii"),
                    b"m:batch_id": str(batch_id).encode("ascii"),
                    b"m:written_at": datetime.now(timezone.utc).isoformat().encode("ascii"),
                })
        conn.close()
    except Exception as err:
        print(f"[query_b] Note: could not write TPM to HBase: {err}")


def make_sink(name):
    def sink(df, batch_id):
        if df.isEmpty():
            return
        out = (df.withColumn("batch_id", F.lit(batch_id))
                 .withColumn("written_at", F.current_timestamp())).cache()
        out.write.mode("append").json(f"data/metrics/{name}")
        print(f"[{name}] batch {batch_id}: {out.count()} rows")
        if name == "tpm":
            write_tpm_to_hbase(out, batch_id)
        out.unpersist()
    return sink


def start(df, name, mode):
    return (df.writeStream.outputMode(mode)
            .foreachBatch(make_sink(name))
            .option("checkpointLocation", f"checkpoints/b_{name}")
            .trigger(processingTime="10 seconds")
            .start())


start(tpm, "tpm", "update")
start(health, "rail_health", "update")
start(breaks, "recon_breaks", "append")
print("Query B running (tpm, rail_health, recon_breaks). Ctrl+C to stop.")
spark.streams.awaitAnyTermination()