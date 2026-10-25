import argparse
import os
from pathlib import Path

if "HADOOP_HOME" not in os.environ:
    os.environ["HADOOP_HOME"] = "C:\\hadoop"
    os.environ["PATH"] = "C:\\hadoop\\bin;" + os.environ.get("PATH", "")

import yaml
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)
from settings import KAFKA_BOOTSTRAP_SERVERS


TOPICS = (
    "payments",
    "bank_responses",
    "settlements",
    "device_telemetry",
    "clickstream",
)
MAPPINGS_PATH = Path("mappings.yaml")
CHECKPOINT_ROOT = Path("checkpoints/query_a")
OUTPUT_ROOT = Path("data/processed")

SCHEMAS = {
    "payments": StructType([
        StructField("event_id", StringType()),
        StructField("event_type", StringType()),
        StructField("transaction_id", StringType()),
        StructField("customer_id", StringType()),
        StructField("merchant_id", StringType()),
        StructField("event_time", StringType()),
        StructField("amount", DoubleType()),
        StructField("currency", StringType()),
        StructField("payment_method", StringType()),
        StructField("bank", StringType()),
        StructField("status", StringType()),
        StructField("device", StructType([
            StructField("device_id", StringType()),
            StructField("os", StringType()),
            StructField("is_new", BooleanType()),
        ])),
        StructField("location", StructType([
            StructField("city", StringType()),
            StructField("lat", DoubleType()),
            StructField("lon", DoubleType()),
        ])),
    ]),
    "bank_responses": StructType([
        StructField("event_id", StringType()),
        StructField("transaction_id", StringType()),
        StructField("bank", StringType()),
        StructField("payment_method", StringType()),
        StructField("event_time", StringType()),
        StructField("response_code", StringType()),
        StructField("bank_status", StringType()),
        StructField("response_time_ms", IntegerType()),
        StructField("error_code", StringType()),
    ]),
    "settlements": StructType([
        StructField("event_id", StringType()),
        StructField("transaction_id", StringType()),
        StructField("merchant_id", StringType()),
        StructField("event_time", StringType()),
        StructField("settlement_status", StringType()),
        StructField("settled_amount", DoubleType()),
        StructField("settlement_type", StringType()),
    ]),
    "clickstream": StructType([
        StructField("ts", StringType()),
        StructField("session_id", StringType()),
        StructField("customer_id", StringType()),
        StructField("event", StringType()),
        StructField("page", StringType()),
        StructField("rail", StringType()),
        StructField("amount_shown", DoubleType()),
        StructField("retry_count", IntegerType()),
        StructField("error_hint", StringType()),
    ]),
}

OUTPUT_COLUMNS = [
    "event_id",
    "source_topic",
    "event_type",
    "transaction_id",
    "customer_id",
    "merchant_id",
    "event_time",
    "amount",
    "currency",
    "rail",
    "bank",
    "status",
    "response_code",
    "response_time_ms",
    "error_code",
    "settlement_type",
    "device_id",
    "device_os",
    "is_new_device",
    "city",
    "latitude",
    "longitude",
    "telemetry_network",
    "telemetry_battery",
    "session_id",
    "page",
    "amount_shown",
    "retry_count",
    "error_hint",
    "raw_payload",
    "ingest_time",
]

OUTPUT_TYPES = {
    "event_id": "string",
    "source_topic": "string",
    "event_type": "string",
    "transaction_id": "string",
    "customer_id": "string",
    "merchant_id": "string",
    "event_time": "timestamp",
    "amount": "double",
    "currency": "string",
    "rail": "string",
    "bank": "string",
    "status": "string",
    "response_code": "string",
    "response_time_ms": "int",
    "error_code": "string",
    "settlement_type": "string",
    "device_id": "string",
    "device_os": "string",
    "is_new_device": "boolean",
    "city": "string",
    "latitude": "double",
    "longitude": "double",
    "telemetry_network": "string",
    "telemetry_battery": "int",
    "session_id": "string",
    "page": "string",
    "amount_shown": "double",
    "retry_count": "int",
    "error_hint": "string",
    "raw_payload": "string",
    "ingest_time": "timestamp",
}


def load_mappings():
    with MAPPINGS_PATH.open(encoding="utf-8") as mappings_file:
        mappings = yaml.safe_load(mappings_file)
    if not isinstance(mappings, dict) or not mappings.get("fields"):
        raise ValueError(f"Invalid field mapping configuration: {MAPPINGS_PATH}")
    return mappings


def mapped_column(topic, field, mappings):
    source = mappings.get("fields", {}).get(topic, {}).get(field)
    return F.col(source) if source else F.lit(None)


def parse_json_topic(spark, topic, mappings, starting_offsets):
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .option("maxOffsetsPerTrigger", 10000)
        .option("failOnDataLoss", "false")
        .load()
        .select(
            F.col("value").cast("string").alias("raw_payload"),
            F.col("timestamp").alias("ingest_time"),
        )
    )
    parsed = raw.select(
        "raw_payload",
        "ingest_time",
        F.from_json("raw_payload", SCHEMAS[topic]).alias("record"),
    ).withColumn("_parse_error", F.col("record").isNull())
    parsed = parsed.select(
        "record.*",
        "_parse_error",
        "raw_payload",
        "ingest_time",
    )

    fields = [
        mapped_column(topic, name, mappings).alias(name)
        for name in mappings.get("fields", {}).get(topic, {})
    ]
    return parsed.select(
        *fields,
        "_parse_error",
        "raw_payload",
        "ingest_time",
    )


def parse_telemetry(spark, starting_offsets):
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", "device_telemetry")
        .option("startingOffsets", starting_offsets)
        .option("maxOffsetsPerTrigger", 10000)
        .option("failOnDataLoss", "false")
        .load()
        .select(
            F.col("value").cast("string").alias("raw_payload"),
            F.col("timestamp").alias("ingest_time"),
        )
    )
    patterns = {
        "event_time": r"^(\S+)",
        "device_id": r"\bdev=([^\s]+)",
        "device_os": r"\bos=([^\s]+)",
        "telemetry_network": r"\bnet=([^\s]+)",
        "telemetry_battery": r"\bbattery=([^\s]+)",
        "latitude": r"\blat=([^\s]+)",
        "longitude": r"\blon=([^\s]+)",
        "customer_id": r"\bcust=([^\s]+)",
    }
    extracted = raw
    for name, pattern in patterns.items():
        extracted = extracted.withColumn(name, F.regexp_extract("raw_payload", pattern, 1))
    return extracted.select(
        F.sha2("raw_payload", 256).alias("event_id"),
        F.lit("device_telemetry").alias("source_topic"),
        F.lit("DEVICE_TELEMETRY").alias("event_type"),
        F.lit(None).cast("string").alias("transaction_id"),
        "customer_id",
        F.lit(None).cast("string").alias("merchant_id"),
        F.to_timestamp("event_time").alias("event_time"),
        F.lit(None).cast("double").alias("amount"),
        F.lit(None).cast("string").alias("currency"),
        F.lit(None).cast("string").alias("rail"),
        F.lit(None).cast("string").alias("bank"),
        F.lit(None).cast("string").alias("status"),
        F.lit(None).cast("string").alias("response_code"),
        F.lit(None).cast("int").alias("response_time_ms"),
        F.lit(None).cast("string").alias("error_code"),
        F.lit(None).cast("string").alias("settlement_type"),
        "device_id",
        "device_os",
        F.lit(None).cast("boolean").alias("is_new_device"),
        F.lit(None).cast("string").alias("city"),
        F.col("latitude").cast("double").alias("latitude"),
        F.col("longitude").cast("double").alias("longitude"),
        "telemetry_network",
        F.col("telemetry_battery").cast("int").alias("telemetry_battery"),
        F.lit(None).cast("string").alias("session_id"),
        F.lit(None).cast("string").alias("page"),
        F.lit(None).cast("double").alias("amount_shown"),
        F.lit(None).cast("int").alias("retry_count"),
        F.lit(None).cast("string").alias("error_hint"),
        "raw_payload",
        "ingest_time",
    ).withColumn("_parse_error", F.lit(False))


def normalize(topic, records, mappings):
    if topic == "device_telemetry":
        standardization = mappings.get("standardization", {})
        for name in standardization.get("uppercase", []):
            if name in records.columns:
                records = records.withColumn(name, F.upper(F.trim(F.col(name))))
        return records

    event_time = F.to_timestamp("event_time")
    event_id = F.col("event_id")
    if topic == "clickstream":
        event_id = F.sha2("raw_payload", 256)

    columns = {
        name: (
            F.col(name)
            if name in records.columns
            else F.lit(None).cast(OUTPUT_TYPES[name])
        )
        for name in OUTPUT_COLUMNS
    }
    columns.update({
        "event_id": event_id,
        "source_topic": F.lit(topic),
        "event_time": event_time,
        "raw_payload": F.col("raw_payload"),
        "ingest_time": F.col("ingest_time"),
    })
    if topic == "clickstream":
        columns["status"] = F.upper(F.col("event_type"))

    normalized = records.select(
        *[expression.alias(name) for name, expression in columns.items()],
        "_parse_error",
    )
    standardization = mappings.get("standardization", {})
    for name in standardization.get("uppercase", []):
        if name in normalized.columns:
            normalized = normalized.withColumn(name, F.upper(F.trim(F.col(name))))
    return normalized


def reason_code(topic, mappings):
    required_by_topic = {
        "payments": [
            "event_id", "transaction_id", "customer_id", "merchant_id",
            "event_time", "amount", "currency", "rail", "bank", "status",
        ],
        "bank_responses": [
            "event_id", "transaction_id", "bank", "rail", "event_time", "status",
        ],
        "settlements": [
            "event_id", "transaction_id", "merchant_id", "event_time", "status", "amount",
        ],
        "device_telemetry": [
            "event_id", "customer_id", "event_time", "device_id", "device_os",
            "telemetry_network", "telemetry_battery",
        ],
        "clickstream": [
            "event_id", "event_type", "customer_id", "event_time", "session_id",
        ],
    }
    required_missing = None
    for field in required_by_topic[topic]:
        missing = F.col(field).isNull() | (F.trim(F.col(field).cast("string")) == "")
        required_missing = missing if required_missing is None else required_missing | missing

    reasons = (
        F.when(F.col("_parse_error"), F.lit("PAYLOAD_PARSE_ERROR"))
        .when(F.col("event_time").isNull(), F.lit("INVALID_EVENT_TIME"))
        .when(required_missing, F.lit("MISSING_REQUIRED_FIELD"))
    )
    validation = mappings.get("validation", {})

    if topic == "payments":
        reasons = (
            reasons
            .when(F.col("amount") <= 0, F.lit("NON_POSITIVE_AMOUNT"))
            .when(F.upper(F.trim(F.col("currency"))) != "INR", F.lit("INVALID_CURRENCY"))
            .when(
                ~F.upper(F.trim(F.col("status"))).isin(*validation["payment_status"]),
                F.lit("INVALID_STATUS"),
            )
        )
    elif topic == "bank_responses":
        reasons = reasons.when(
            ~F.upper(F.trim(F.col("status"))).isin(*validation["bank_response_status"]),
            F.lit("INVALID_STATUS"),
        )
    elif topic == "settlements":
        reasons = (
            reasons
            .when(F.col("amount") <= 0, F.lit("NON_POSITIVE_AMOUNT"))
            .when(
                ~F.upper(F.trim(F.col("status"))).isin(*validation["settlement_status"]),
                F.lit("INVALID_STATUS"),
            )
        )
    elif topic == "clickstream":
        reasons = reasons.when(
            ~F.upper(F.trim(F.col("event_type"))).isin(*validation["clickstream_event"]),
            F.lit("INVALID_EVENT_TYPE"),
        )
    return reasons


def main():
    parser = argparse.ArgumentParser(description="Parse and validate PayPulse Kafka events.")
    parser.add_argument(
        "--topic",
        choices=TOPICS,
        action="append",
        help="Process only this input topic; may be specified more than once.",
    )
    parser.add_argument("--starting-offsets", choices=("latest", "earliest"), default="latest")
    args = parser.parse_args()
    mappings = load_mappings()

    spark = (
        SparkSession.builder.master("local[4]")
        .appName("paypulse_query_a")
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1",
        )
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

    topics = args.topic or TOPICS
    queries = []
    for topic in topics:
        if topic == "device_telemetry":
            source = parse_telemetry(spark, args.starting_offsets)
        else:
            source = parse_json_topic(spark, topic, mappings, args.starting_offsets)
            source = normalize(topic, source, mappings)

        checked = source.withColumn("reason_code", reason_code(topic, mappings))
        invalid = checked.filter(F.col("reason_code").isNotNull())
        quarantine_records = invalid.drop("_parse_error")
        quarantine_value = F.to_json(F.struct(*quarantine_records.columns)).alias("value")
        quarantine = quarantine_records.select(
            F.coalesce(F.col("event_id"), F.sha2("raw_payload", 256))
            .cast("string")
            .alias("key"),
            quarantine_value,
        )
        quarantine_query = (
            quarantine.writeStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
            .option("topic", "quarantine")
            .option(
                "checkpointLocation",
                str(CHECKPOINT_ROOT / f"{topic}_quarantine"),
            )
            .outputMode("append")
            .trigger(processingTime="5 seconds")
            .start()
        )

        valid = checked.filter(F.col("reason_code").isNull()).drop(
            "reason_code",
            "_parse_error",
        )
        payment_currency = mappings.get("standardization", {}).get("payment_currency")
        if payment_currency:
            valid = valid.withColumn(
                "currency",
                F.when(F.col("source_topic") == "payments", F.lit(payment_currency))
                .otherwise(F.col("currency")),
            )
        deduplicated = (
            valid.withWatermark("event_time", "10 minutes")
            .dropDuplicates(["event_id"])
        )
        clean_query = (
            deduplicated.writeStream.format("json")
            .option("path", str(OUTPUT_ROOT / topic))
            .option(
                "checkpointLocation",
                str(CHECKPOINT_ROOT / f"{topic}_clean"),
            )
            .outputMode("append")
            .trigger(processingTime="5 seconds")
            .start()
        )
        queries.extend((quarantine_query, clean_query))

    print(
        "Query A running for "
        f"{', '.join(topics)}; invalid records -> Kafka quarantine, "
        f"validated/deduplicated records -> {OUTPUT_ROOT}. Ctrl+C to stop."
    )
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
