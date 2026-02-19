from pyspark.sql import SparkSession
spark=SparkSession.builder.appName("TransformationVsActions").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
data=[(i,f"item_{i}",i*10) for i in range(1,11)]
df=spark.createDataFrame(data,["id","name","value"])
print("="*50)
print("Transformations (Lazy - No Executuion Yet!)")
print("="*50)
filtered=df.filter(df.value>30)
selected=filtered.select("name","value")
doubled=selected.withColumn(
    "doubled_value",
    selected.value*2
)
print("✅ Transformations defined (nothing executed yet!)")
print("   Spark is just building an execution PLAN")
print()
print("=" * 50)
print("ACTIONS (Trigger actual execution!)")
print("=" * 50)
print("→ Calling .show() - NOW Spark executes!")
print(doubled.show())
print(f"→ Calling .count() - executes again!")
count=doubled.count()
print(f"   Count: {count}")
print(f"→ Calling .collect() - brings data to driver!")
rows=doubled.collect()
print(f"   First row: {rows[0]}")
spark.stop()
