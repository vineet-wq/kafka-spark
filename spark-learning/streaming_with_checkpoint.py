from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, sum, count, round
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

spark = SparkSession.builder \
    .appName("CheckpointDemo") \
    .master("local[*]") \
    .config("spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

schema = StructType([
    StructField("order_id", StringType(), True),
    StructField("customer", StringType(), True),
    StructField("product", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("price", DoubleType(), True),
    StructField("total_amount", DoubleType(), True),
    StructField("status", StringType(), True)
])

kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "orders-stream") \
    .option("startingOffsets", "latest") \
    .load()

orders_df = kafka_df \
    .selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*")

revenue_df = orders_df \
    .filter(col("status") == "completed") \
    .groupBy("product") \
    .agg(
        count("order_id").alias("total_orders"),
        round(sum("total_amount"), 2).alias("total_revenue")
    )

# =============================================
# CHECKPOINTING - Saves progress to disk
# =============================================
query = revenue_df.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", False) \
    .option("checkpointLocation", "/tmp/checkpoints/revenue") \
    .start()

print("✅ Streaming with checkpointing enabled!")
print("📁 Checkpoint saved to: /tmp/checkpoints/revenue")
print()
print("Try this:")
print("1. Run the producer and watch data flow")
print("2. Stop this app (Ctrl+C)")
print("3. Restart it - it remembers where it left off!")
print()

query.awaitTermination()
