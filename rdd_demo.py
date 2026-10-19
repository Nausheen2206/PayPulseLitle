import json
import shutil
import time
from operator import add

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (SparkSession.builder.master("local[4]").appName("rdd_demo")
         .config("spark.sql.shuffle.partitions", "4").getOrCreate())
sc = spark.sparkContext
sc.setLogLevel("WARN")

COLD = "data/cold"


def parse(line):
    try:
        return json.loads(line)
    except Exception:
        return None


def timed(label, fn):
    t = time.time()
    result = fn()
    print(f"  [{label}] {time.time() - t:.2f}s")
    return result


def is_valid(e):
    return (e.get("amount") is not None and e["amount"] > 0 and e.get("customer_id")
            and e.get("currency") == "INR" and e.get("status") == "INITIATED")


# coalesce(8): the archive has many small files, and textFile makes one task per file
payments_raw = sc.textFile(f"{COLD}/topic=payments/*/part-*").coalesce(8)
bank_raw = sc.textFile(f"{COLD}/topic=bank_responses/*/part-*").coalesce(8)
telemetry_raw = sc.textFile(f"{COLD}/topic=device_telemetry/*/part-*").coalesce(8)

print("== Archive line counts (action: count) ==")
print("payments:", payments_raw.count(), "| bank_responses:", bank_raw.count(),
      "| telemetry:", telemetry_raw.count())

# ---- transformations: map, filter (validation) ----
payments = payments_raw.map(parse).filter(lambda e: e is not None)
valid = payments.filter(is_valid).cache()
print("\n== Valid payments (filter) ==", valid.count(), "of", payments.count())
print("first():", valid.first()["transaction_id"])

# ---- reduceByKey, sortBy, take ----
by_bank = valid.map(lambda e: (e["bank"], 1)).reduceByKey(add)
top_banks = by_bank.sortBy(lambda kv: -kv[1])
print("\n== Payments per bank (reduceByKey, sortBy, take) ==")
print(top_banks.take(5))

# ---- failure % per bank (reduceByKey on tuples, mapValues) ----
bank = bank_raw.map(parse).filter(lambda e: e is not None and e.get("bank"))
fail_rate = (bank.map(lambda e: (e["bank"], (1, 1 if e.get("bank_status") == "DEBIT_FAILED" else 0)))
                 .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
                 .mapValues(lambda v: round(100 * v[1] / v[0], 2))
                 .sortBy(lambda kv: -kv[1]))
print("\n== Failure % per bank ==")
print(fail_rate.collect())          # collect: only on small results

# ---- flatMap: explode error codes ----
errors = (bank.flatMap(lambda e: [e["error_code"]] if e.get("error_code") else [])
              .map(lambda c: (c, 1)).reduceByKey(add).sortBy(lambda kv: -kv[1]))
print("\n== Error codes (flatMap) ==")
print(errors.collect())

# ---- flatMap: tokenize raw log lines (unstructured IoT data) ----
nets = (telemetry_raw.flatMap(lambda line: line.split())
                     .filter(lambda tok: tok.startswith("net="))
                     .map(lambda tok: (tok[4:], 1)).reduceByKey(add))
print("\n== Network type in telemetry logs (flatMap tokenise) ==")
print(nets.collect())

# ---- groupByKey vs reduceByKey (shuffle cost) ----
pairs = valid.map(lambda e: (e["customer_id"], e["amount"]))
print("\n== Average amount per customer: groupByKey vs reduceByKey ==")
g = timed("groupByKey", lambda: pairs.groupByKey().mapValues(lambda v: sum(v) / len(v)).count())
r = timed("reduceByKey", lambda: pairs.mapValues(lambda a: (a, 1))
          .reduceByKey(lambda x, y: (x[0] + y[0], x[1] + y[1])).count())
print("customers:", g, r)
print("top 5 spenders:", pairs.reduceByKey(add).sortBy(lambda kv: -kv[1]).take(5))

# ---- reduce (action) ----
total = valid.map(lambda e: e["amount"]).reduce(add)
print("\n== Total amount (reduce) ==", round(total, 2))

# ---- saveAsTextFile (action) ----
out = "output/rdd_top_banks"
shutil.rmtree(out, ignore_errors=True)
top_banks.saveAsTextFile(out)
print("saved:", out)

# ---- RDD vs DataFrame on the same job ----
print("\n== RDD vs DataFrame: payments per bank ==")
rdd_res = timed("RDD", lambda: dict(
    payments_raw.map(parse).filter(lambda e: e is not None).filter(is_valid)
    .map(lambda e: (e["bank"], 1)).reduceByKey(add).collect()))


def df_job():
    schema = "amount double, bank string, customer_id string, currency string, status string"
    df = spark.read.schema(schema).json(f"{COLD}/topic=payments/*/part-*")
    rows = (df.filter((F.col("amount") > 0) & F.col("customer_id").isNotNull()
                      & (F.col("currency") == "INR") & (F.col("status") == "INITIATED"))
              .groupBy("bank").count().collect())
    return {row["bank"]: row["count"] for row in rows}


df_res = timed("DataFrame", df_job)
print("same result:", rdd_res == df_res)