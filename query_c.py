import os
from datetime import datetime, timezone
from pathlib import Path

if "HADOOP_HOME" not in os.environ:
    os.environ["HADOOP_HOME"] = "C:\\hadoop"
    os.environ["PATH"] = "C:\\hadoop\\bin;" + os.environ.get("PATH", "")

import happybase
from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
from pyspark.ml.functions import vector_to_array

from hbase_writer import HBASE_HOST, HBASE_PORT, transaction_row_key
from settings import HBASE_BATCH_SIZE, HBASE_TIMEOUT_MS


MODEL_PATH = Path("models/selected_pipeline")
PAYMENTS_PATH = Path("data/processed/payments")
RAIL_HEALTH_PATH = Path("data/metrics/rail_health")
CHECKPOINT_PATH = Path("checkpoints/query_c")
SCORED_ROOT = Path("data/scored")

PAYMENT_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("transaction_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("merchant_id", StringType()),
    StructField("event_time", TimestampType()),
    StructField("amount", DoubleType()),
    StructField("rail", StringType()),
    StructField("bank", StringType()),
    StructField("device_id", StringType()),
    StructField("device_os", StringType()),
    StructField("is_new_device", BooleanType()),
])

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


def latest_prior_bank_rates(spark, batch):
    paths = list(RAIL_HEALTH_PATH.glob("*.json"))
    if not paths:
        print(
            "[query_c] No completed Query B bank-health windows available; "
            "using the training baseline rate of 0.0 for this batch."
        )
        return batch.withColumn("bank_recent_failure_rate", F.lit(0.0))

    health = (
        spark.read.schema(HEALTH_SCHEMA)
        .json(RAIL_HEALTH_PATH.as_posix())
        .filter(
            F.col("bank").isNotNull()
            & F.col("rail").isNotNull()
            & F.col("window_end").isNotNull()
            & F.col("success_rate").isNotNull()
        )
    )
    latest_version = Window.partitionBy(
        "bank", "rail", "window_start"
    ).orderBy(F.col("batch_id").desc(), F.col("written_at").desc())
    health = (
        health.withColumn("_version", F.row_number().over(latest_version))
        .filter(F.col("_version") == 1)
        .drop("_version")
    )

    payments = batch.alias("p")
    metrics = health.alias("h")
    matched = payments.join(
        metrics,
        (F.col("p.bank") == F.col("h.bank"))
        & (F.col("p.rail") == F.col("h.rail"))
        & (F.col("h.window_end") <= F.col("p.event_time")),
        "left",
    )
    latest_prior_window = Window.partitionBy(F.col("p.event_id")).orderBy(
        F.col("h.window_end").desc_nulls_last()
    )
    return (
        matched.withColumn("_metric_rank", F.row_number().over(latest_prior_window))
        .filter(F.col("_metric_rank") == 1)
        .select(
            *[F.col(f"p.{name}").alias(name) for name in PAYMENT_SCHEMA.fieldNames()],
            F.coalesce(1.0 - F.col("h.success_rate"), F.lit(0.0))
            .alias("bank_recent_failure_rate"),
        )
    )


def score_batch(model, spark, batch, batch_id):
    if batch.isEmpty():
        return

    enriched = latest_prior_bank_rates(spark, batch)
    features = (
        enriched.withColumn("hour", F.hour("event_time"))
        .withColumn("is_new_device_numeric", F.col("is_new_device").cast("double"))
        .fillna({"is_new_device_numeric": 0.0})
        .filter(
            F.col("transaction_id").isNotNull()
            & F.col("customer_id").isNotNull()
            & F.col("amount").isNotNull()
            & (F.col("amount") > 0)
            & F.col("bank").isNotNull()
            & F.col("rail").isNotNull()
            & F.col("event_time").isNotNull()
        )
    )
    predictions = (
        model.transform(features)
        .withColumn("fail_prob", vector_to_array("probability")[1])
        .withColumn("model_name", F.lit("selected_pipeline"))
        .withColumn("scored_at", F.current_timestamp())
        .select(
            "event_id",
            "transaction_id",
            "customer_id",
            "merchant_id",
            "event_time",
            "amount",
            "rail",
            "bank",
            "device_id",
            "device_os",
            "is_new_device",
            "bank_recent_failure_rate",
            "fail_prob",
            "model_name",
            "scored_at",
        )
        .cache()
    )
    try:
        rows = predictions.collect()
        connection = happybase.Connection(
            HBASE_HOST,
            port=HBASE_PORT,
            timeout=HBASE_TIMEOUT_MS,
        )
        try:
            connection.open()
            table = connection.table("transactions")
            with table.batch(batch_size=HBASE_BATCH_SIZE) as hbase_batch:
                for row in rows:
                    item = row.asDict(recursive=True)
                    row_key = transaction_row_key(
                        item["customer_id"],
                        item["event_time"],
                        item["transaction_id"],
                    )
                    hbase_batch.put(row_key, {
                        b"r:fail_prob": repr(float(item["fail_prob"])).encode("ascii"),
                        b"r:model": item["model_name"].encode("utf-8"),
                        b"r:scored_at": item["scored_at"]
                        .astimezone(timezone.utc)
                        .isoformat()
                        .encode("ascii"),
                    })
        finally:
            connection.close()

        batch_output = SCORED_ROOT / f"batch_id={batch_id}"
        predictions.write.mode("overwrite").json(batch_output.as_posix())
        print(f"[query_c] batch {batch_id}: scored {len(rows)} payments")
    finally:
        predictions.unpersist()


def main():
    if not MODEL_PATH.is_dir():
        raise FileNotFoundError(
            f"Selected ML model not found: {MODEL_PATH}; run train_model.py first."
        )
    if not PAYMENTS_PATH.is_dir():
        raise FileNotFoundError(
            f"Query A payment output not found: {PAYMENTS_PATH}; run query_a.py first."
        )

    from init_hbase import main as initialize_hbase

    initialize_hbase()
    spark = (
        SparkSession.builder.master("local[4]")
        .appName("paypulse_query_c")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    try:
        jvm = spark._jvm
        clazz = jvm.java.lang.Class.forName("org.apache.hadoop.io.nativeio.NativeIO")
        field = clazz.getDeclaredField("nativeLoaded")
        field.setAccessible(True)
        field.set(None, False)
    except Exception:
        pass
    spark.sparkContext.setLogLevel("WARN")
    model = PipelineModel.load(MODEL_PATH.as_posix())

    payments = (
        spark.readStream.schema(PAYMENT_SCHEMA)
        .option("maxFilesPerTrigger", 20)
        .json(PAYMENTS_PATH.as_posix())
        .filter(F.col("event_id").isNotNull())
        .withWatermark("event_time", "10 minutes")
        .dropDuplicates(["event_id"])
    )

    query = (
        payments.writeStream.foreachBatch(
            lambda batch, batch_id: score_batch(model, spark, batch, batch_id)
        )
        .option("checkpointLocation", CHECKPOINT_PATH.as_posix())
        .trigger(processingTime="10 seconds")
        .start()
    )
    print(
        "Query C running: scoring normalized payments and writing fail_prob "
        "to HBase. Ctrl+C to stop."
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
