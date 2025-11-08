# kafka_to_raw.py
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, to_date, date_format

BROKERS  = os.getenv("BROKERS", "localhost:9092")
TOPICS   = os.getenv("TOPICS", "people.v1")   # comma-separated
OUT_BASE = os.getenv("OUT_BASE", "s3a://lakehouse/bronze")
CKP_BASE = os.getenv("CKP_BASE", "s3a://lakehouse/_checkpoints/bronze")

spark = (
    SparkSession.builder.appName("kafka->bronze")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", BROKERS)
    .option("subscribe", TOPICS)
    .option("startingOffsets", "earliest")
    .load()
)

out = (
    df
    .withColumn("value_str", col("value").cast("string"))  # raw JSON as string
    .withColumn("ts", current_timestamp())
    .withColumn("event_date", to_date(col("ts")))
    .withColumn("hour", date_format(col("ts"), "HH"))
    .withColumn("topic_str", col("topic").cast("string"))
)

query = (
    out.select("value_str", "topic_str", "event_date", "hour")
    .writeStream
    .format("json")
    .option("path", OUT_BASE)  # Spark uses partitionBy columns to build dirs
    .option("checkpointLocation", CKP_BASE)
    .partitionBy("topic_str", "event_date", "hour")
    .outputMode("append")
    .trigger(processingTime="10 seconds")
    .start()
)

query.awaitTermination()
