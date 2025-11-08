➜  kafka-trino docker exec -it spark bash

# sanity: no JAVA tool opts present
env | egrep -i 'JAVA|SPARK.*OPTS'  # should print nothing relevant

# Bronze
export BROKERS=kafka:9092
/opt/spark/bin/spark-submit \
  --driver-memory 512m \
  --conf spark.executor.memory=512m \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
  --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.access.key=minio \
  --conf spark.hadoop.fs.s3a.secret.key=minio12345 \
  --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
  /workspace/spark/jobs/kafka_to_raw.py

  # Sylver
unset JAVA_TOOL_OPTIONS

export BROKERS=kafka:9092
/opt/spark/bin/spark-submit \
  --driver-memory 512m \
  --conf spark.executor.memory=512m \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2,org.apache.iceberg:iceberg-nessie:1.5.2,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  --conf spark.sql.catalog.lakehouse=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.lakehouse.catalog-impl=org.apache.iceberg.nessie.NessieCatalog \
  --conf spark.sql.catalog.lakehouse.uri=http://nessie:19120/api/v2 \
  --conf spark.sql.catalog.lakehouse.ref=main \
  --conf spark.sql.catalog.lakehouse.warehouse=s3a://lakehouse/ \
  --conf spark.sql.catalog.lakehouse.io-impl=org.apache.iceberg.hadoop.HadoopFileIO \
  --conf spark.sql.defaultCatalog=lakehouse \
  --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.access.key=minio \
  --conf spark.hadoop.fs.s3a.secret.key=minio12345 \
  --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
  --conf spark.hadoop.fs.s3.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
  --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
  /workspace/spark/jobs/kafka_to_iceberg_flatten.py




CREATE TABLE IF NOT EXISTS iceberg.demo.people_v1 (
  event_id   varchar,
  first_name varchar,
  last_name  varchar,
  fav_food   varchar,
  event_ts   timestamp,
  ingest_ts  timestamp
)
WITH (
  format = 'PARQUET',
  partitioning = ARRAY['day(event_ts)']
);
