from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import psycopg2
from psycopg2.extras import execute_values

spark = (SparkSession.builder.appName("ledger")
    .config("spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,"
            "org.postgresql:postgresql:42.7.3")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

JDBC = "jdbc:postgresql://localhost:5432/ledger"
PROPS = {"user": "admin", "password": "admin", "driver": "org.postgresql.Driver"}

schema = StructType([
    StructField("transaction_id", StringType()),
    StructField("card_id", StringType()),
    StructField("merchant_id", StringType()),
    StructField("amount", DoubleType()),
    StructField("event_time", StringType()),
])

raw = (spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "localhost:19092")
    .option("subscribe", "payments")
    .option("startingOffsets", "latest").load()
    .select(col("value").cast("string").alias("raw"))
    .withColumn("d", from_json("raw", schema)))

is_valid = (col("d.transaction_id").isNotNull() & col("d.amount").isNotNull()
            & (col("d.amount") > 0) & col("d.event_time").isNotNull())

bad = raw.filter(~is_valid).select(
    col("raw").alias("raw_payload"),
    when(col("d").isNull(), "unparseable_json")
    .when(col("d.transaction_id").isNull(), "missing_transaction_id")
    .otherwise("invalid_amount").alias("failure_reason"))

def handle_bad(df, _):
    df.selectExpr("to_json(struct(*)) AS value").write.format("kafka") \
      .option("kafka.bootstrap.servers", "localhost:19092") \
      .option("topic", "payments_dlq").save()
    df.write.jdbc(JDBC, "quarantine_payments", "append", PROPS)

bad.writeStream.foreachBatch(handle_bad) \
   .option("checkpointLocation", "/tmp/ckpt/bad").start()

good = (raw.filter(is_valid).select("d.*")
    .withColumn("event_time", to_timestamp("event_time"))
    .withWatermark("event_time", "10 minutes")
    .dropDuplicates(["transaction_id", "event_time"]))

def handle_clean(df, _):
    df.write.jdbc(JDBC, "payments_clean", "append", PROPS)

good.writeStream.foreachBatch(handle_clean) \
    .option("checkpointLocation", "/tmp/ckpt/clean").start()

alerts = (good.groupBy(window("event_time", "5 minutes", "1 minute"), "card_id")
    .agg(count("*").alias("txn_count"), sum("amount").alias("total_amount"))
    .filter((col("txn_count") >= 5) | (col("total_amount") >= 10000)))

def handle_alerts(df, _):
    rows = [(r.card_id, r.window.start, r.window.end, r.txn_count, r.total_amount)
            for r in df.collect()]
    if not rows: return
    conn = psycopg2.connect(host="localhost", dbname="ledger", user="admin", password="admin")
    with conn, conn.cursor() as cur:
        execute_values(cur, """
            INSERT INTO fraud_alerts VALUES %s
            ON CONFLICT (card_id, window_start) DO UPDATE
            SET txn_count = EXCLUDED.txn_count, total_amount = EXCLUDED.total_amount,
                window_end = EXCLUDED.window_end""", rows)
    conn.close()

alerts.writeStream.outputMode("update").foreachBatch(handle_alerts) \
    .option("checkpointLocation", "/tmp/ckpt/alerts").start()

spark.streams.awaitAnyTermination()
