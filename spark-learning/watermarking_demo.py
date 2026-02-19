from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, window, sum,
    count, round, expr
)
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
    StructField("total_amount", DoubleType(), True),
    StructField("timestamp", StringType(), True),
    StructField("status", StringType(), True)
])
kafka_df=spark.readStream.format("kafka") \
    .option("kafka.bootstrap.servers","localhost:9092") \
    .option("startingOffsets","latest") \
    .option("subscribee","orders-stream") \
    .load()
orders_df = kafka_df \
    .selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*") \
    .withColumn("event_time",
        expr("CAST(timestamp AS TIMESTAMP)"))
windowed_revenue = orders_df \
    .withWatermark("event_time", "10 minutes") \
    .filter(col("status") == "completed") \
    .groupBy(
        window(col("event_time"), "1 minute"),
        col("product")
    ) \
    .agg(
        count("order_id").alias("orders"),
        round(sum("total_amount"), 2).alias("revenue")
    )
query=windowed_revenue.writeStream\
    .outputMode("update")\
    .format("console")\
    .option("truncate",False)\
    .start()
print("✅ Watermarking enabled!")
print("📊 Accepting late data up to 10 minutes")
print("⏱️  Grouping by 1-minute windows")
print()
print("Why watermarking matters:")
print("Without: Memory grows forever (never drops old windows)")
print("With: Drop windows older than 10 minutes → Memory efficient!")
print()
query.awaitTermination()