from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_json, struct,
    window, sum, count, avg, max,
    round, expr
)
from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType, DoubleType
)

# ===============================================
# Create Spark Session
# ===============================================
spark = SparkSession.builder \
    .appName("StreamAggregations") \
    .master("local[*]") \
    .config("spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1") \
    .config("spark.sql.streaming.checkpointLocation", "/tmp/checkpoints") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("=" * 60)
print("📊 Real-Time Order Analytics Started!")
print("=" * 60)
print()

# ===============================================
# Define JSON Schema
# ===============================================
schema = StructType([
    StructField("order_id", StringType(), True),
    StructField("customer", StringType(), True),
    StructField("product", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("price", DoubleType(), True),
    StructField("total_amount", DoubleType(), True),
    StructField("timestamp", StringType(), True),
    StructField("status", StringType(), True)
])

# ===============================================
# Read from Kafka
# ===============================================
kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "orders-stream") \
    .option("startingOffsets", "latest") \
    .load()

# ===============================================
# Parse JSON Messages
# ===============================================
orders_df = kafka_df \
    .selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*") \
    .withColumn("event_time", 
        expr("CAST(timestamp AS TIMESTAMP)"))

print("✅ Connected to Kafka topic: orders-stream")
print()

# ===============================================
# Query 1: Simple Aggregation
# Count and revenue per product (running total)
# ===============================================
product_stats = orders_df \
    .filter(col("status") == "completed") \
    .groupBy("product") \
    .agg(
        count("order_id").alias("order_count"),
        round(sum("total_amount"), 2).alias("total_revenue"),
        round(avg("total_amount"), 2).alias("avg_order_value")
    )

# ===============================================
# Query 2: Time Window Aggregation
# Revenue per product per 30-second window
# ===============================================
windowed_stats = orders_df \
    .filter(col("status") == "completed") \
    .groupBy(
        window(col("event_time"), "30 seconds"),
        col("product")
    ) \
    .agg(
        count("order_id").alias("orders_in_window"),
        round(sum("total_amount"), 2).alias("window_revenue")
    )

# ===============================================
# Query 3: High Value Orders Alert
# Orders where total > $1000
# ===============================================
high_value = orders_df \
    .filter(col("total_amount") > 1000) \
    .select(
        "order_id", "customer",
        "product", "total_amount"
    )

# ===============================================
# Write Query 1 to Console
# ===============================================
query1 = product_stats.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", False) \
    .option("numRows", 10) \
    .queryName("ProductStats") \
    .start()

print("📊 Query 1: Product Statistics (complete mode)")

# ===============================================
# Write Query 2 to Console
# ===============================================
query2 = windowed_stats.writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", False) \
    .queryName("WindowedStats") \
    .start()

print("⏱️  Query 2: 30-Second Window Analytics (update mode)")

# ===============================================
# Write Query 3 (High Value) to Kafka Topic
# ===============================================
query3 = high_value \
    .select(
        col("order_id").alias("key"),
        to_json(struct("*")).alias("value")
    ) \
    .writeStream \
    .outputMode("append") \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("topic", "high-value-orders") \
    .option("checkpointLocation", "/tmp/checkpoints/high-value") \
    .queryName("HighValueAlerts") \
    .start()

print("🚨 Query 3: High Value Alerts → Kafka topic")
print()
print("🚀 All 3 streaming queries running!")
print("Start the producer in another terminal:")
print("python3 streaming_producer.py")
print()
print("Press Ctrl+C to stop all queries")

# Wait for all queries
spark.streams.awaitAnyTermination()