from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json,to_json,struct
from pyspark.sql.types import StructField,StructType,IntegerType,DoubleType, StringType
spark = SparkSession.builder.appName("ReadfromKafka").master("local[*]") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1") \
    .getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
print("=" * 60)
print("📦 Processing JSON Messages from Kafka")
print("=" * 60)
print()
schema = StructType([
    StructField("order_id", StringType(), True),
    StructField("customer", StringType(), True),
    StructField("product", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("price", DoubleType(), True)
])
kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "spark-input") \
    .load()
pared_df=kafka_df.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"),schema).alias("data")) \
    .select("data.*")
print("✅ Schema after JSON parsing:")
pared_df.printSchema()
print()
enriched_df=pared_df.withColumn("total_amount",col("quantity")*col("price"))
fitered_df=enriched_df.filter(col("total_amount")>100)
query=fitered_df.writeStream\
    .outputMode("append") \
    .format("console") \
    .option("truncate",False) \
    .start()
print("🚀 Processing JSON orders from Kafka...")
print("📝 Send JSON messages to 'spark-input' topic")
print()
query.awaitTermination()


