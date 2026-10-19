from pathlib import Path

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


COLD = "data/cold"
LABELS = Path("data/live_labels.jsonl")

payment_schema = StructType([
    StructField("event_id", StringType()),
    StructField("transaction_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("merchant_id", StringType()),
    StructField("event_time", StringType()),
    StructField("amount", DoubleType()),
    StructField("currency", StringType()),
    StructField("payment_method", StringType()),
    StructField("bank", StringType()),
    StructField("status", StringType()),
])
response_schema = StructType([
    StructField("event_id", StringType()),
    StructField("transaction_id", StringType()),
    StructField("bank", StringType()),
    StructField("payment_method", StringType()),
    StructField("event_time", StringType()),
    StructField("bank_status", StringType()),
    StructField("response_time_ms", IntegerType()),
    StructField("error_code", StringType()),
])
label_schema = StructType([
    StructField("transaction_id", StringType()),
    StructField("bank", StringType()),
    StructField("label", StringType()),
    StructField("failed", BooleanType()),
])


def read_json_topic(spark, topic, schema):
    return (
        spark.read.text(f"{COLD}/topic={topic}/dt=*/part-*.txt")
        .select(F.from_json(F.col("value"), schema).alias("record"))
        .select("record.*")
    )


def show_query(spark, title, sql, rows=40):
    print(f"\n== {title} ==")
    spark.sql(sql).show(rows, truncate=False)


def main():
    if not LABELS.is_file():
        raise FileNotFoundError(f"Ground-truth labels file not found: {LABELS}")

    spark = (
        SparkSession.builder.master("local[4]")
        .appName("paypulse_spark_sql_demo")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "Asia/Kolkata")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    payments = (
        read_json_topic(spark, "payments", payment_schema)
        .withColumn("event_time", F.to_timestamp("event_time"))
        .filter(
            F.col("event_id").isNotNull()
            & F.col("event_time").isNotNull()
            & F.col("amount").isNotNull()
            & (F.col("amount") > 0)
            & (F.col("currency") == "INR")
            & (F.col("status") == "INITIATED")
        )
        .dropDuplicates(["event_id"])
        .cache()
    )
    responses = (
        read_json_topic(spark, "bank_responses", response_schema)
        .withColumn("event_time", F.to_timestamp("event_time"))
        .filter(
            F.col("event_id").isNotNull()
            & F.col("transaction_id").isNotNull()
            & F.col("event_time").isNotNull()
            & F.col("bank").isNotNull()
        )
        .dropDuplicates(["event_id"])
        .cache()
    )
    labels = (
        spark.read.text(str(LABELS))
        .select(F.from_json(F.col("value"), label_schema).alias("record"))
        .select("record.*")
        .filter(
            F.col("transaction_id").isNotNull()
            & F.col("label").isin("BANK_DEGRADATION", "MISSING_SETTLEMENT")
        )
        .dropDuplicates(["transaction_id"])
    )

    payments.createOrReplaceTempView("payments")
    responses.createOrReplaceTempView("bank_responses")
    labels.createOrReplaceTempView("break_labels")

    show_query(
        spark,
        "1. Bank failure rate from response events",
        """
        SELECT bank,
               COUNT(*) AS response_count,
               SUM(CASE WHEN bank_status = 'DEBIT_FAILED' THEN 1 ELSE 0 END)
                   AS failed_count,
               ROUND(
                   100.0 * SUM(CASE WHEN bank_status = 'DEBIT_FAILED' THEN 1 ELSE 0 END)
                   / COUNT(*),
                   2
               ) AS failure_rate_pct
        FROM bank_responses
        GROUP BY bank
        ORDER BY failure_rate_pct DESC
        """,
    )

    show_query(
        spark,
        "2. Payment volume by event-time hour and rail",
        """
        SELECT date_trunc('hour', event_time) AS event_hour,
               payment_method AS rail,
               COUNT(*) AS payment_count,
               ROUND(SUM(amount), 2) AS total_amount
        FROM payments
        GROUP BY date_trunc('hour', event_time), payment_method
        ORDER BY event_hour, rail
        """,
    )

    show_query(
        spark,
        "3. Ground-truth breaks by event-time day and type",
        """
        WITH response_times AS (
            SELECT transaction_id, MIN(event_time) AS event_time
            FROM bank_responses
            GROUP BY transaction_id
        )
        SELECT to_date(r.event_time) AS event_day,
               l.label AS break_type,
               l.bank,
               COUNT(*) AS transaction_count
        FROM break_labels l
        INNER JOIN response_times r USING (transaction_id)
        GROUP BY to_date(r.event_time), l.label, l.bank
        ORDER BY event_day, break_type, l.bank
        """,
    )

    show_query(
        spark,
        "4. Top merchants by amount (SQL RANK)",
        """
        WITH merchant_totals AS (
            SELECT merchant_id,
                   COUNT(*) AS payment_count,
                   ROUND(SUM(amount), 2) AS total_amount
            FROM payments
            WHERE merchant_id IS NOT NULL
            GROUP BY merchant_id
        )
        SELECT merchant_id,
               payment_count,
               total_amount,
               RANK() OVER (ORDER BY total_amount DESC) AS merchant_rank
        FROM merchant_totals
        ORDER BY merchant_rank, merchant_id
        LIMIT 20
        """,
    )

    show_query(
        spark,
        "5. Transactions per minute and trailing five-minute moving average",
        """
        WITH per_minute AS (
            SELECT window(event_time, '1 minute').start AS minute_start,
                   COUNT(*) AS transactions_per_minute
            FROM payments
            GROUP BY window(event_time, '1 minute')
        )
        SELECT minute_start,
               transactions_per_minute,
               ROUND(
                   AVG(transactions_per_minute) OVER (
                       ORDER BY minute_start
                       ROWS BETWEEN 4 PRECEDING AND CURRENT ROW
                   ),
                   2
               ) AS five_minute_moving_average
        FROM per_minute
        ORDER BY minute_start
        """,
    )

    spark.stop()


if __name__ == "__main__":
    main()
