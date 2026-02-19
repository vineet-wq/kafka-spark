"""
COMPLETE REAL-TIME ORDER ANALYTICS PIPELINE

Architecture:
streaming_producer.py → Kafka (orders-stream) 
    → Spark (complete_pipeline.py)
        → Kafka (analytics-output) + console
    → high_value_monitor.py (reads high-value-orders)
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_json, struct,
    window, sum, count, avg, max,
    round, expr, when
)
from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType, DoubleType
)

# =============================================
# Initialize Spark
# =============================================
spark = SparkSession.builder \
    .appName("RealTimeOrderDashboard") \
    .master("local[*]") \
    .config("spark.jars.packages","org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1") \
    .config("spark.sql.shuffle.partitions","8")\
    .config("spark.default.partitions","8") \
    .config("spark.sql.autoBroadcastJoinThreshold","10mb") \
    .config("spark.executor.memory","2g") \
    .config("spark.driver.memory","2g") \
    .config("spark.memory.fraction","0.8") \
    .config("spark.ui.port","4040") \
    .config("spark.ui.enabled","true") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("=" * 60)
print("  🚀 REAL-TIME ORDER ANALYTICS DASHBOARD")
print("=" * 60)
print()

# =============================================
# Schema Definition
# =============================================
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

# =============================================
# Read from Kafka
# =============================================
raw_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "orders-stream") \
    .option("startingOffsets", "latest") \
    .load()

# =============================================
# Parse & Enrich
# =============================================
orders = raw_stream \
    .selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("d")) \
    .select("d.*") \
    .withColumn("event_time",
        expr("CAST(timestamp AS TIMESTAMP)")) \
    .withColumn("order_tier",
        when(col("total_amount") >= 1000, "PREMIUM")
        .when(col("total_amount") >= 500, "STANDARD")
        .otherwise("BASIC"))

# =============================================
# Dashboard 1: Live Product Leaderboard
# =============================================
product_leaderboard = orders \
    .filter(col("status") == "completed") \
    .groupBy("product") \
    .agg(
        count("order_id").alias("total_orders"),
        round(sum("total_amount"), 2).alias("total_revenue"),
        round(avg("total_amount"), 2).alias("avg_order_value"),
        count(when(col("order_tier") == "PREMIUM", 1))
            .alias("premium_orders")
    ) \
    .orderBy(col("total_revenue").desc())

# =============================================
# Dashboard 2: Customer Spending Tracker
# =============================================
customer_tracker = orders \
    .filter(col("status") == "completed") \
    .groupBy("customer") \
    .agg(
        count("order_id").alias("order_count"),
        round(sum("total_amount"), 2).alias("total_spent"),
        round(avg("total_amount"), 2).alias("avg_spent")
    ) \
    .orderBy(col("total_spent").desc())

# =============================================
# Dashboard 3: Order Tier Distribution
# =============================================
tier_stats = orders \
    .groupBy("order_tier") \
    .agg(
        count("order_id").alias("count"),
        round(sum("total_amount"), 2).alias("tier_revenue")
    )

# =============================================
# Alert: High Value Orders → Kafka
# =============================================
high_value_alerts = orders \
    .filter(col("total_amount") >= 1000) \
    .select(
        col("order_id").alias("key"),
        to_json(struct(
            "order_id", "customer",
            "product", "total_amount", "order_tier"
        )).alias("value")
    )

# =============================================
# Start All Queries
# =============================================
q1 = product_leaderboard.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", False) \
    .option("numRows", 10) \
    .queryName("ProductLeaderboard") \
    .trigger(processingTime='10 seconds') \
    .start()

q2 = customer_tracker.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", False) \
    .option("numRows", 10) \
    .queryName("CustomerTracker") \
    .trigger(processingTime='15 seconds') \
    .start()

q3 = tier_stats.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", False) \
    .queryName("TierDistribution") \
    .trigger(processingTime='20 seconds') \
    .start()

q4 = high_value_alerts.writeStream \
    .outputMode("append") \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("topic", "high-value-orders") \
    .option("checkpointLocation", "/tmp/checkpoints/alerts") \
    .queryName("HighValueAlerts") \
    .start()

print("✅ Dashboard 1: Product Leaderboard (every 10s)")
print("✅ Dashboard 2: Customer Tracker (every 15s)")
print("✅ Dashboard 3: Tier Distribution (every 20s)")
print("✅ Dashboard 4: High Value Alerts → Kafka")
print()
print("=" * 60)
print("Start producer: python3 streaming_producer.py")
print("Start monitor:  python3 high_value_monitor.py")
print("Press Ctrl+C to stop")
print("=" * 60)

spark.streams.awaitAnyTermination()