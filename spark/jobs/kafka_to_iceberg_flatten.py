# kafka_to_iceberg_flatten.py
import os
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.sql.functions import col, from_json, current_timestamp, to_timestamp

BROKERS = os.getenv("BROKERS", "localhost:9092")
TOPIC   = os.getenv("TOPIC", "people.v1")

CATALOG = os.getenv("CATALOG", "lakehouse")   # Spark Iceberg catalog name
NS      = os.getenv("NAMESPACE", "demo")
TABLE   = os.getenv("TABLE", "people_v1")

CKP = os.getenv("CKP_SILVER", "s3a://lakehouse/_checkpoints/silver/people_v1")

schema = StructType([
    StructField("event_id",   StringType(), True),
    StructField("first_name", StringType(), True),
    StructField("last_name",  StringType(), True),
    StructField("fav_food",   StringType(), True),
    StructField("event_time", StringType(), True),  # ISO8601
])

spark = (
    SparkSession.builder.appName("kafka->iceberg(flatten)")
    # Iceberg + Nessie (Spark side)
    .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.lakehouse.catalog-impl", "org.apache.iceberg.nessie.NessieCatalog")
    .config("spark.sql.catalog.lakehouse.uri", "http://nessie:19120/api/v2")
    .config("spark.sql.catalog.lakehouse.ref", "main")
    .config("spark.sql.catalog.lakehouse.warehouse", "s3a://lakehouse/")
    # S3A MinIO creds
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.access.key", "minio")
    .config("spark.hadoop.fs.s3a.secret.key", "minio12345")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", BROKERS)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "latest")
    .load()
)

parsed = (
    raw
    .select(from_json(col("value").cast("string"), schema).alias("j"))
    .select("j.*")
    .withColumn("event_ts", to_timestamp("event_time"))  # string→timestamp
    .withColumn("ingest_ts", current_timestamp())
    .drop("event_time")
)

# Create table once (idempotent)
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.{NS}.{TABLE} (
  event_id   string,
  first_name string,
  last_name  string,
  fav_food   string,
  event_ts   timestamp,
  ingest_ts  timestamp
)
USING iceberg
PARTITIONED BY (days(event_ts))
""")

# Continuous append into Iceberg
q = (
    parsed.select("event_id","first_name","last_name","fav_food","event_ts","ingest_ts")
    .writeStream
    .format("iceberg")
    .option("checkpointLocation", CKP)
    .trigger(processingTime="10 seconds")
    .toTable(f"{CATALOG}.{NS}.{TABLE}")
)

q.awaitTermination()
