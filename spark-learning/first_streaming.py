from pyspark.sql import SparkSession
from pyspark.sql.functions import col, explode, split

# Create Spark session with streaming support
spark = SparkSession.builder \
    .appName("FirstStreaming") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("=" * 50)
print("Real-time Word Count Application")
print("=" * 50)
print()

# ===============================================
# Create a streaming DataFrame
# ===============================================
# This listens to a socket on localhost:9999
# (We'll create the socket in a moment)

lines = spark.readStream \
    .format("socket") \
    .option("host", "localhost") \
    .option("port", 9999) \
    .load()

print("✅ Streaming source connected!")
print("📊 Schema:")
lines.printSchema()

# ===============================================
# Process the stream
# ===============================================
# Split lines into words
words = lines.select(
    explode(split(col("value"), " ")).alias("word")
)

# Count word occurrences
word_counts = words.groupBy("word").count()

# ===============================================
# Output the results
# ===============================================
query = word_counts.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", False) \
    .start()

print("🚀 Streaming query started!")
print("📝 Type words in the netcat terminal...")
print("Press Ctrl+C to stop")
print()

# Wait for query to finish (or Ctrl+C)
query.awaitTermination()