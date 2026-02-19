from pyspark.sql import SparkSession
from pyspark.sql.functions import col,from_json,expr
from pyspark.sql.types import StringType,StructField,StructType,IntegerType,DoubleType
spark = SparkSession.builder.appName("ReadfromKafka").master("local[*]") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1") \
    .getOrCreate()
print("version ======",spark.version)
spark.sparkContext.setLogLevel("ERROR")
print("🚀 Reading from Kafka in real-time...")
print()
kafka_df=spark.readStream.format("kafka") \
    .option("kafka.bootstrap.servers","localhost:9092") \
    .option("subscribe","spark-input") \
    .option("startingOffsets","earliest") \
    .load()
print("✅ Connected to Kafka!")
print("📊 Raw Kafka DataFrame Schema:")
kafka_df.printSchema()
print()
messages=kafka_df.selectExpr(
    "CAST(key AS STRING) as key",
    "CAST(value AS STRING) as value",
    "topic",
    "partition",
    "offset",
    "timestamp"    
)
query=messages.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate",False) \
    .start()
print("📝 Listening to Kafka topic 'spark-input'...")
print("Send messages using kafka-console-producer in another terminal")
print()
query.awaitTermination()