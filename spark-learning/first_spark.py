from pyspark.sql import SparkSession
spark=SparkSession.builder.appName("Myfirstapp").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
print("Spark Session Created")
print(spark.version)
data=[
    (1, "Alice", 25, "Engineer"),
    (2, "Bob", 30, "Manager"),
    (3, "Charlie", 35, "Engineer"),
    (4, "Diana", 28, "Designer"),
    (5, "Eve", 32, "Manager"),
    (6, "Frank", 27, "Engineer"),   
]
columns = ["id", "name", "age", "role"]
df=spark.createDataFrame(data,columns)
print("DataFrame Created")
print()
print("=====All Data======")
print(df.show())
print("=====Schema=====")
print(df.printSchema())
print(f"Total Row {df.count()}")
print()
print("=== Names and Roles ===")
print(df.select("name","role").show())
print("=== Engineers Only ===")
print(df.filter(df.role=='Engineer').show())
print("=== Age > 28 ===")
print(df.filter(df.age>28).show())
print("=== Count by Role ===")
print(df.groupBy("role").count().show())
print("=== Average Age by Role ===")
print(df.groupBy("role").avg("age").show())
print("=== Sorted by Age ===")
print(df.orderBy("age").show())
print("=== Sorted by Age Descending ===")
print(df.orderBy(df.age.desc()).show())
spark.stop()

