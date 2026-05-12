import os

# ── Java + Hadoop setup ────────────────────────────────────────────────────
os.environ['JAVA_HOME']   = r'C:\Program Files\Microsoft\jdk-11.0.31.11-hotspot'
os.environ['HADOOP_HOME'] = r'C:\hadoop'
os.environ['PATH']        = os.environ['PATH'] + r';C:\hadoop\bin'
os.environ['PYSPARK_PYTHON'] = 'python'
os.environ['PYSPARK_SUBMIT_ARGS'] = (
    '--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,'
    'io.delta:delta-spark_2.12:3.2.0 pyspark-shell'
)

from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, to_timestamp
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType
)

# ── Spark session ──────────────────────────────────────────────────────────
spark = SparkSession.builder \
    .appName("RealTimeOrdersPipeline") \
    .master("local[*]") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.sql.shuffle.partitions", "4") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")
print("✓ Spark session started")

# ── Schema ─────────────────────────────────────────────────────────────────
schema = StructType([
    StructField("order_id",        StringType()),
    StructField("customer_name",   StringType()),
    StructField("customer_email",  StringType()),
    StructField("product_name",    StringType()),
    StructField("category",        StringType()),
    StructField("quantity",        IntegerType()),
    StructField("unit_price",      IntegerType()),
    StructField("total_amount",    IntegerType()),
    StructField("city",            StringType()),
    StructField("status",          StringType()),
    StructField("order_timestamp", StringType()),
])

# ── Read from Kafka ────────────────────────────────────────────────────────
raw_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "orders") \
    .option("startingOffsets", "latest") \
    .load()

parsed = raw_stream.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")

# ── BRONZE — raw orders written to Delta Lake ──────────────────────────────
bronze_query = parsed.writeStream \
    .format("delta") \
    .outputMode("append") \
    .option("checkpointLocation", "../delta-output/checkpoints/bronze") \
    .option("path", "../delta-output/bronze/orders") \
    .trigger(processingTime="10 seconds") \
    .start()
print("✓ Bronze stream started — raw orders → Delta Lake")

# ── SILVER — cleaned and typed ─────────────────────────────────────────────
silver_df = parsed \
    .filter(col("total_amount") > 0) \
    .filter(col("status").isin("placed", "confirmed", "shipped")) \
    .withColumn("order_timestamp", to_timestamp(col("order_timestamp"))) \
    .withColumn("total_amount", col("total_amount").cast(DoubleType()))

silver_query = silver_df.writeStream \
    .format("delta") \
    .outputMode("append") \
    .option("checkpointLocation", "../delta-output/checkpoints/silver") \
    .option("path", "../delta-output/silver/orders") \
    .trigger(processingTime="10 seconds") \
    .start()
print("✓ Silver stream started — cleaned orders → Delta Lake")

# ── GOLD — live aggregations printed to console ────────────────────────────
gold_query = silver_df \
    .groupBy("city", "category") \
    .agg({"total_amount": "sum", "order_id": "count"}) \
    .writeStream \
    .format("console") \
    .outputMode("complete") \
    .option("truncate", False) \
    .trigger(processingTime="15 seconds") \
    .start()
print("✓ Gold stream started — aggregations print every 15 seconds")
print("\nPipeline running! Press Ctrl+C to stop.\n")

spark.streams.awaitAnyTermination()