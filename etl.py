import json
from pathlib import Path

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


COLD_ROOT = Path("data/cold")
SILVER_ROOT = Path("data/silver")
GOLD_ROOT = Path("data/gold")
MASTER_ROOT = Path("data/master")
LABELS_PATH = Path("data/live_labels.jsonl")
WAREHOUSE_PATH = Path("data/warehouse.duckdb")
AUDIT_PATH = Path("data/etl_audit.json")

PAYMENT_SCHEMA = StructType([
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
])
BANK_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("transaction_id", StringType()),
    StructField("bank", StringType()),
    StructField("payment_method", StringType()),
    StructField("event_time", StringType()),
    StructField("response_code", StringType()),
    StructField("bank_status", StringType()),
    StructField("response_time_ms", IntegerType()),
    StructField("error_code", StringType()),
])
SETTLEMENT_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("transaction_id", StringType()),
    StructField("merchant_id", StringType()),
    StructField("event_time", StringType()),
    StructField("settlement_status", StringType()),
    StructField("settled_amount", DoubleType()),
    StructField("settlement_type", StringType()),
])
CLICKSTREAM_SCHEMA = StructType([
    StructField("ts", StringType()),
    StructField("session_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("event", StringType()),
    StructField("page", StringType()),
    StructField("rail", StringType()),
    StructField("amount_shown", DoubleType()),
    StructField("retry_count", IntegerType()),
    StructField("error_hint", StringType()),
])
LABEL_SCHEMA = StructType([
    StructField("transaction_id", StringType()),
    StructField("bank", StringType()),
    StructField("label", StringType()),
    StructField("failed", BooleanType()),
])

SILVER_SCHEMA = StructType([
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
    StructField("response_time_ms", IntegerType()),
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
    StructField("ingest_date", StringType()),
])


def empty_values():
    return {
        "event_id": F.lit(None).cast("string"),
        "event_type": F.lit(None).cast("string"),
        "transaction_id": F.lit(None).cast("string"),
        "customer_id": F.lit(None).cast("string"),
        "merchant_id": F.lit(None).cast("string"),
        "event_time": F.lit(None).cast("string"),
        "amount": F.lit(None).cast("double"),
        "currency": F.lit(None).cast("string"),
        "rail": F.lit(None).cast("string"),
        "bank": F.lit(None).cast("string"),
        "status": F.lit(None).cast("string"),
        "response_code": F.lit(None).cast("string"),
        "response_time_ms": F.lit(None).cast("int"),
        "error_code": F.lit(None).cast("string"),
        "settlement_type": F.lit(None).cast("string"),
        "device_id": F.lit(None).cast("string"),
        "device_os": F.lit(None).cast("string"),
        "is_new_device": F.lit(None).cast("boolean"),
        "city": F.lit(None).cast("string"),
        "latitude": F.lit(None).cast("double"),
        "longitude": F.lit(None).cast("double"),
        "telemetry_network": F.lit(None).cast("string"),
        "telemetry_battery": F.lit(None).cast("int"),
        "session_id": F.lit(None).cast("string"),
        "page": F.lit(None).cast("string"),
        "amount_shown": F.lit(None).cast("double"),
        "retry_count": F.lit(None).cast("int"),
        "error_hint": F.lit(None).cast("string"),
    }


def text_topic(spark, topic):
    path = COLD_ROOT / f"topic={topic}" / "dt=*" / "part-*.txt"
    if not list((COLD_ROOT / f"topic={topic}").glob("dt=*")):
        raise FileNotFoundError(f"Cold archive for {topic} was not found: {path}")
    return (
        spark.read.text(path.as_posix())
        .withColumnRenamed("value", "raw_payload")
        .withColumn("ingest_date", F.input_file_name())
    )


def parse_topic(spark, topic):
    raw = text_topic(spark, topic)
    ingest_date = F.regexp_extract("ingest_date", r"dt=(\d{4}-\d{2}-\d{2})", 1)
    fields = empty_values()

    if topic in ("payments", "bank_responses", "settlements", "clickstream"):
        schemas = {
            "payments": PAYMENT_SCHEMA,
            "bank_responses": BANK_SCHEMA,
            "settlements": SETTLEMENT_SCHEMA,
            "clickstream": CLICKSTREAM_SCHEMA,
        }
        parsed = raw.withColumn(
            "_record", F.from_json("raw_payload", schemas[topic])
        )
        source_columns = {
            "payments": {
                "event_id": F.col("_record.event_id"),
                "event_type": F.col("_record.event_type"),
                "transaction_id": F.col("_record.transaction_id"),
                "customer_id": F.col("_record.customer_id"),
                "merchant_id": F.col("_record.merchant_id"),
                "event_time": F.col("_record.event_time"),
                "amount": F.col("_record.amount"),
                "currency": F.col("_record.currency"),
                "rail": F.col("_record.payment_method"),
                "bank": F.col("_record.bank"),
                "status": F.col("_record.status"),
                "device_id": F.col("_record.device.device_id"),
                "device_os": F.col("_record.device.os"),
                "is_new_device": F.col("_record.device.is_new"),
                "city": F.col("_record.location.city"),
                "latitude": F.col("_record.location.lat"),
                "longitude": F.col("_record.location.lon"),
            },
            "bank_responses": {
                "event_id": F.col("_record.event_id"),
                "transaction_id": F.col("_record.transaction_id"),
                "bank": F.col("_record.bank"),
                "rail": F.col("_record.payment_method"),
                "event_time": F.col("_record.event_time"),
                "status": F.col("_record.bank_status"),
                "response_code": F.col("_record.response_code"),
                "response_time_ms": F.col("_record.response_time_ms"),
                "error_code": F.col("_record.error_code"),
            },
            "settlements": {
                "event_id": F.col("_record.event_id"),
                "transaction_id": F.col("_record.transaction_id"),
                "merchant_id": F.col("_record.merchant_id"),
                "event_time": F.col("_record.event_time"),
                "status": F.col("_record.settlement_status"),
                "amount": F.col("_record.settled_amount"),
                "settlement_type": F.col("_record.settlement_type"),
            },
            "clickstream": {
                "event_type": F.col("_record.event"),
                "transaction_id": F.lit(None).cast("string"),
                "customer_id": F.col("_record.customer_id"),
                "event_time": F.col("_record.ts"),
                "rail": F.col("_record.rail"),
                "session_id": F.col("_record.session_id"),
                "page": F.col("_record.page"),
                "amount_shown": F.col("_record.amount_shown"),
                "retry_count": F.col("_record.retry_count"),
                "error_hint": F.col("_record.error_hint"),
            },
        }
        for name, expression in source_columns[topic].items():
            fields[name] = expression
        fields["event_id"] = source_columns[topic].get(
            "event_id", F.sha2("raw_payload", 256)
        )
        parsed = parsed.select(
            F.lit(topic).alias("source_topic"),
            *[expression.alias(name) for name, expression in fields.items()],
            "raw_payload",
            ingest_date.alias("ingest_date"),
            F.col("_record").isNull().alias("_parse_error"),
        )
    else:
        raw = raw.withColumn("event_time", F.regexp_extract("raw_payload", r"^(\S+)", 1))
        patterns = {
            "device_id": r"\bdev=([^\s]+)",
            "device_os": r"\bos=([^\s]+)",
            "telemetry_network": r"\bnet=([^\s]+)",
            "telemetry_battery": r"\bbattery=([^\s]+)",
            "latitude": r"\blat=([^\s]+)",
            "longitude": r"\blon=([^\s]+)",
            "customer_id": r"\bcust=([^\s]+)",
        }
        for name, pattern in patterns.items():
            raw = raw.withColumn(name, F.regexp_extract("raw_payload", pattern, 1))
        parsed = raw.select(
            F.sha2("raw_payload", 256).alias("event_id"),
            F.lit(topic).alias("source_topic"),
            F.lit("DEVICE_TELEMETRY").alias("event_type"),
            F.lit(None).cast("string").alias("transaction_id"),
            F.col("customer_id"),
            F.lit(None).cast("string").alias("merchant_id"),
            F.col("event_time"),
            F.lit(None).cast("double").alias("amount"),
            F.lit(None).cast("string").alias("currency"),
            F.lit(None).cast("string").alias("rail"),
            F.lit(None).cast("string").alias("bank"),
            F.lit(None).cast("string").alias("status"),
            F.lit(None).cast("string").alias("response_code"),
            F.lit(None).cast("int").alias("response_time_ms"),
            F.lit(None).cast("string").alias("error_code"),
            F.lit(None).cast("string").alias("settlement_type"),
            F.col("device_id"),
            F.col("device_os"),
            F.lit(None).cast("boolean").alias("is_new_device"),
            F.lit(None).cast("string").alias("city"),
            F.col("latitude").cast("double").alias("latitude"),
            F.col("longitude").cast("double").alias("longitude"),
            F.col("telemetry_network"),
            F.col("telemetry_battery").cast("int").alias("telemetry_battery"),
            F.lit(None).cast("string").alias("session_id"),
            F.lit(None).cast("string").alias("page"),
            F.lit(None).cast("double").alias("amount_shown"),
            F.lit(None).cast("int").alias("retry_count"),
            F.lit(None).cast("string").alias("error_hint"),
            "raw_payload",
            ingest_date.alias("ingest_date"),
            F.lit(False).alias("_parse_error"),
        )

    return parsed.withColumn("event_time", F.to_timestamp("event_time"))


def validation_reason(topic):
    missing_fields = {
        "payments": (
            "event_id", "transaction_id", "customer_id", "merchant_id",
            "event_time", "amount", "currency", "rail", "bank", "status",
        ),
        "bank_responses": (
            "event_id", "transaction_id", "bank", "rail", "event_time", "status",
        ),
        "settlements": (
            "event_id", "transaction_id", "merchant_id", "event_time",
            "status", "amount",
        ),
        "device_telemetry": (
            "event_id", "customer_id", "event_time", "device_id", "device_os",
            "telemetry_network", "telemetry_battery",
        ),
        "clickstream": (
            "event_id", "event_type", "customer_id", "event_time", "session_id",
        ),
    }
    missing = None
    for name in missing_fields[topic]:
        absent = F.col(name).isNull() | (
            F.trim(F.col(name).cast("string")) == ""
        )
        missing = absent if missing is None else missing | absent

    reason = (
        F.when(F.col("_parse_error"), "PAYLOAD_PARSE_ERROR")
        .when(F.col("event_time").isNull(), "INVALID_EVENT_TIME")
        .when(missing, "MISSING_REQUIRED_FIELD")
    )
    if topic == "payments":
        return (
            reason.when(F.col("amount") <= 0, "NON_POSITIVE_AMOUNT")
            .when(F.upper(F.trim("currency")) != "INR", "INVALID_CURRENCY")
            .when(~F.upper(F.trim("status")).isin("INITIATED"), "INVALID_STATUS")
        )
    if topic == "bank_responses":
        return reason.when(
            ~F.upper(F.trim("status")).isin("DEBIT_SUCCESS", "DEBIT_FAILED"),
            "INVALID_STATUS",
        )
    if topic == "settlements":
        return (
            reason.when(F.col("amount") <= 0, "NON_POSITIVE_AMOUNT")
            .when(~F.upper(F.trim("status")).isin("SETTLED"), "INVALID_STATUS")
        )
    if topic == "clickstream":
        return reason.when(
            ~F.upper(F.trim("event_type")).isin("PAGE_VIEW", "SELECT_RAIL", "RETRY"),
            "INVALID_EVENT_TYPE",
        )
    return reason


def build_topic(spark, topic):
    parsed = parse_topic(spark, topic)
    event_key = F.when(
        F.col("event_id").isNotNull() & (F.trim("event_id") != ""),
        F.col("event_id"),
    ).otherwise(F.concat(F.lit("invalid_"), F.monotonically_increasing_id()))
    ranked = (
        parsed.withColumn("_dedupe_key", event_key)
        .withColumn(
            "_duplicate_rank",
            F.row_number().over(
                Window.partitionBy("_dedupe_key").orderBy("ingest_date", "raw_payload")
            ),
        )
    )
    duplicates = ranked.filter(
        (F.col("event_id").isNotNull()) & (F.col("_duplicate_rank") > 1)
    )
    unique = ranked.filter(F.col("_duplicate_rank") == 1)
    classified = unique.withColumn("reason_code", validation_reason(topic))
    quarantined = classified.filter(F.col("reason_code").isNotNull())
    valid = classified.filter(F.col("reason_code").isNull())

    valid = valid.withColumn("event_type", F.upper(F.trim("event_type")))
    for column in (
        "currency", "rail", "bank", "status", "response_code", "error_code",
        "settlement_type", "telemetry_network",
    ):
        valid = valid.withColumn(column, F.upper(F.trim(F.col(column))))
    if topic == "payments":
        valid = valid.withColumn("currency", F.lit("INR"))

    valid.select(*[field.name for field in SILVER_SCHEMA.fields]).write.mode(
        "overwrite"
    ).parquet((SILVER_ROOT / topic).as_posix())
    quarantined.select(
        "event_id", "source_topic", "raw_payload", "reason_code", "ingest_date"
    ).write.mode("overwrite").parquet(
        (SILVER_ROOT / "quarantine" / topic).as_posix()
    )

    total_count = parsed.count()
    duplicate_count = duplicates.count()
    valid_count = valid.count()
    quarantined_count = quarantined.count()
    if total_count != duplicate_count + valid_count + quarantined_count:
        raise AssertionError(
            f"{topic}: input {total_count} != duplicates {duplicate_count} "
            f"+ valid {valid_count} + quarantined {quarantined_count}"
        )
    audit = {
        "input": total_count,
        "duplicates": duplicate_count,
        "valid": valid_count,
        "quarantined": quarantined_count,
    }
    print(
        f"[{topic}] input={total_count}, valid={valid_count}, "
        f"quarantined={quarantined_count}, duplicates={duplicate_count}"
    )
    return valid, audit


def write_gold(spark, events):
    payments = events.filter(F.col("source_topic") == "payments")
    responses = events.filter(F.col("source_topic") == "bank_responses")
    settlements = events.filter(F.col("source_topic") == "settlements")

    response_window = Window.partitionBy("transaction_id").orderBy("event_time")
    response_rows = (
        responses.filter(F.col("transaction_id").isNotNull())
        .withColumn("_row", F.row_number().over(response_window))
        .filter(F.col("_row") == 1)
        .select(
            "transaction_id",
            F.col("event_time").alias("response_time"),
            F.col("status").alias("bank_status"),
            F.col("response_time_ms").alias("bank_response_time_ms"),
            F.col("error_code").alias("bank_error_code"),
        )
    )
    settlement_rows = (
        settlements.filter(F.col("transaction_id").isNotNull())
        .groupBy("transaction_id")
        .agg(
            F.min("event_time").alias("settlement_time"),
            F.first("status", ignorenulls=True).alias("settlement_status"),
            F.first("amount", ignorenulls=True).alias("settled_amount"),
        )
    )

    if LABELS_PATH.is_file():
        labels = (
            spark.read.schema(LABEL_SCHEMA).json(LABELS_PATH.as_posix())
            .filter(F.col("transaction_id").isNotNull())
            .dropDuplicates(["transaction_id"])
        )
    else:
        labels = spark.createDataFrame(
            [], "transaction_id string, bank string, label string, failed boolean"
        )

    response_history = (
        responses.filter(F.col("bank").isNotNull())
        .withColumn("hour_bucket", F.date_trunc("hour", "event_time"))
        .groupBy("bank", "hour_bucket")
        .agg(
            F.count("*").alias("_hour_responses"),
            F.sum(F.when(F.col("status") == "DEBIT_FAILED", 1).otherwise(0))
            .alias("_hour_failures"),
        )
        .withColumn("_hour_epoch", F.col("hour_bucket").cast("long"))
    )
    history_window = (
        Window.partitionBy("bank")
        .orderBy("_hour_epoch")
        .rangeBetween(-3600, -1)
    )
    bank_features = response_history.withColumn(
        "bank_recent_failure_rate",
        F.when(
            F.sum("_hour_responses").over(history_window) > 0,
            F.sum("_hour_failures").over(history_window)
            / F.sum("_hour_responses").over(history_window),
        ).otherwise(F.lit(0.0)),
    ).select("bank", "hour_bucket", "bank_recent_failure_rate")

    payment_rows = payments.filter(F.col("transaction_id").isNotNull())
    payments_per_txn = Window.partitionBy("transaction_id").orderBy("event_time")
    payment_rows = (
        payment_rows.withColumn("_row", F.row_number().over(payments_per_txn))
        .filter(F.col("_row") == 1)
        .drop("_row")
        .withColumn("hour", F.hour("event_time"))
        .withColumn("hour_bucket", F.date_trunc("hour", "event_time"))
    )
    gold = (
        payment_rows.join(response_rows, "transaction_id", "left")
        .join(settlement_rows, "transaction_id", "left")
        .join(labels.select("transaction_id", "label", "failed"), "transaction_id", "left")
        .join(bank_features, ["bank", "hour_bucket"], "left")
        .withColumn(
            "failed",
            F.coalesce(
                F.col("failed"),
                F.col("bank_status") == F.lit("DEBIT_FAILED"),
            ),
        )
        .withColumn(
            "label",
            F.coalesce(
                F.col("label"),
                F.when(F.col("settlement_status").isNull(), "MISSING_SETTLEMENT")
                .otherwise("NORMAL"),
            ),
        )
        .withColumn(
            "bank_recent_failure_rate",
            F.coalesce(F.col("bank_recent_failure_rate"), F.lit(0.0)),
        )
        .withColumn("event_date", F.to_date("event_time"))
        .drop("hour_bucket")
    )
    gold.write.mode("overwrite").parquet(
        (GOLD_ROOT / "transactions").as_posix()
    )

    daily_bank_rail = (
        gold.groupBy("event_date", "bank", "rail")
        .agg(
            F.count("*").alias("payment_count"),
            F.round(F.sum("amount"), 2).alias("total_amount"),
            F.avg(F.col("failed").cast("double")).alias("failure_rate"),
        )
    )
    daily_bank_rail.write.mode("overwrite").parquet(
        (GOLD_ROOT / "daily_bank_rail").as_posix()
    )

    breaks_by_day = (
        gold.filter(F.col("label") != "NORMAL")
        .groupBy("event_date", "bank", "label")
        .agg(F.count("*").alias("break_count"))
    )
    breaks_by_day.write.mode("overwrite").parquet(
        (GOLD_ROOT / "breaks_by_day").as_posix()
    )

    tpm = (
        gold.withColumn("minute_start", F.date_trunc("minute", "event_time"))
        .groupBy("minute_start", "bank", "rail")
        .agg(F.count("*").alias("transactions_per_minute"))
    )
    tpm.write.mode("overwrite").parquet((GOLD_ROOT / "tpm").as_posix())

    merchants_path = MASTER_ROOT / "merchants.csv"
    if merchants_path.is_file():
        merchants = (
            spark.read.option("header", True)
            .csv(merchants_path.as_posix())
        )
        top_merchants = (
            gold.groupBy("merchant_id")
            .agg(
                F.count("*").alias("payment_count"),
                F.round(F.sum("amount"), 2).alias("total_amount"),
            )
            .join(merchants, "merchant_id", "left")
            .withColumn(
                "merchant_rank",
                F.rank().over(Window.orderBy(F.desc("total_amount"))),
            )
        )
        top_merchants.write.mode("overwrite").parquet(
            (GOLD_ROOT / "top_merchants").as_posix()
        )
    return gold


def build_warehouse():
    import duckdb

    WAREHOUSE_PATH.parent.mkdir(parents=True, exist_ok=True)
    connection = duckdb.connect(str(WAREHOUSE_PATH))
    tables = {
        "transactions": "transactions",
        "daily_bank_rail": "daily_bank_rail",
        "breaks_by_day": "breaks_by_day",
        "tpm": "tpm",
        "top_merchants": "top_merchants",
    }
    try:
        for table, folder in tables.items():
            path = GOLD_ROOT / folder
            if list(path.glob("**/*.parquet")):
                parquet_glob = (path / "**" / "*.parquet").as_posix()
                connection.execute(
                    f"CREATE OR REPLACE TABLE {table} AS "
                    f"SELECT * FROM read_parquet('{parquet_glob}')"
                )
                print(f"[DuckDB] refreshed table {table}")
    finally:
        connection.close()


def main():
    if not COLD_ROOT.is_dir():
        raise FileNotFoundError(f"Cold archive directory not found: {COLD_ROOT}")
    spark = (
        SparkSession.builder.master("local[4]")
        .appName("paypulse_batch_etl")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    SILVER_ROOT.mkdir(parents=True, exist_ok=True)
    GOLD_ROOT.mkdir(parents=True, exist_ok=True)

    audits = {}
    valid_topics = []
    for topic in (
        "payments",
        "bank_responses",
        "settlements",
        "device_telemetry",
        "clickstream",
    ):
        valid, audit = build_topic(spark, topic)
        audits[topic] = audit
        valid_topics.append(valid.select(*[f.name for f in SILVER_SCHEMA.fields]))

    events = valid_topics[0]
    for topic_events in valid_topics[1:]:
        events = events.unionByName(topic_events)
    events.write.mode("overwrite").partitionBy("source_topic").parquet(
        (SILVER_ROOT / "events").as_posix()
    )
    write_gold(spark, events)
    build_warehouse()
    AUDIT_PATH.parent.mkdir(parents=True, exist_ok=True)
    AUDIT_PATH.write_text(json.dumps(audits, indent=2), encoding="utf-8")
    print(f"Batch ETL complete. Audit totals: {AUDIT_PATH}")
    spark.stop()


if __name__ == "__main__":
    main()
