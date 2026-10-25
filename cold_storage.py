import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from settings import KAFKA_BOOTSTRAP_SERVERS

parser = argparse.ArgumentParser(description="Archive raw PayPulse Kafka messages.")
parser.add_argument(
    "--starting-offsets",
    choices=("earliest", "latest"),
    default="earliest",
    help="Use latest when restarting with a new checkpoint to avoid archiving old records again.",
)
args = parser.parse_args()

spark = (SparkSession.builder.master("local[4]").appName("cold_storage")
         .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1")
         .config("spark.sql.shuffle.partitions", "4")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

TOPICS = "payments,bank_responses,settlements,device_telemetry,clickstream"

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
       .option("subscribe", TOPICS)
       .option("startingOffsets", args.starting_offsets)
       .option("maxOffsetsPerTrigger", 50000)
       .option("failOnDataLoss", "false")
       .load())

# keep the message value exactly as received (raw archive), partitioned by topic and ingest date
cold = raw.select(
    F.col("topic"),
    F.date_format("timestamp", "yyyy-MM-dd").alias("dt"),
    F.col("value").cast("string").alias("value"),
)

query = (cold.writeStream
         .format("text")
         .partitionBy("topic", "dt")
         .option("path", "data/cold")
         .option("checkpointLocation", "checkpoints/cold")
         .trigger(processingTime="10 seconds")
         .outputMode("append")
         .start())

print("Cold storage archiver running. Ctrl+C to stop.")
query.awaitTermination()