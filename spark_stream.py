import os
import sys
import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, avg, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType

# --- CONFIGURATION ---
KAFKA_BROKER = os.getenv('KAFKA_BROKER', 'localhost:9092')
MINIO_ENDPOINT = os.getenv('MINIO_ENDPOINT', 'http://localhost:9000')
MINIO_ACCESS_KEY = 'admin'
MINIO_SECRET_KEY = 'password'

print(f"🔌 Connecting to Kafka at: {KAFKA_BROKER}")
print(f"💾 Connecting to MinIO at: {MINIO_ENDPOINT}")

logging.basicConfig(level=logging.INFO)

spark = SparkSession.builder \
    .appName("AlphaStream") \
    .master("local[*]") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.apache.hadoop:hadoop-aws:3.3.4") \
    .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT) \
    .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY) \
    .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY) \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Define Schema
schema = StructType([
    StructField("asset", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("timestamp", LongType(), True)
])

# 1. Read from Kafka
raw_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BROKER) \
    .option("subscribe", "market_prices") \
    .option("startingOffsets", "earliest") \
    .load()

# 2. Parse JSON
parsed_stream = raw_stream.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*") \
    .withColumn("timestamp", col("timestamp").cast("timestamp")) \
    .withWatermark("timestamp", "10 seconds") 

# 3. Calculate Moving Average
ma_stream = parsed_stream \
    .groupBy(
        window(col("timestamp"), "1 minute"),
        col("asset")
    ) \
    .agg(avg("price").alias("moving_avg_price"))

# 4. Write to MinIO
print("--- Writing Processed Data to S3 (MinIO) ---")
query = ma_stream.writeStream \
    .outputMode("append") \
    .format("parquet") \
    .option("path", "s3a://market-data/processed_averages") \
    .option("checkpointLocation", "s3a://market-data/checkpoints/ma_job") \
    .trigger(processingTime='10 seconds') \
    .start()

query.awaitTermination()