from pyspark.sql import SparkSession
spark=SparkSession.builder.appName("KafkaSpark") \
    .master("local[*]") \
    .config("spark.jars.packages","org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
    .getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
print("=" * 60)
print("✅ Spark with Kafka connector initialized!")
print(f"   Spark Version: {spark.version}")
print("=" * 60)
