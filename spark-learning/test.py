from pyspark.sql import SparkSession
from pyspark.sql.functions import col,round, when,avg,count,min,max,sum
from pyspark.sql.window import Window
from pyspark.sql.functions import rank, dense_rank, row_number, lag, lead, avg

spark = SparkSession.builder.appName("Practice").master("local[*]").getOrCreate()
# Dataset: Employee salaries
data = [
    (1, "Alice", "Engineering", 95000, "Senior"),
    (2, "Bob", "Engineering", 75000, "Mid"),
    (3, "Charlie", "Sales", 65000, "Junior"),
    (4, "Diana", "Sales", 85000, "Senior"),
    (5, "Eve", "Engineering", 70000, "Junior"),
    (6, "Frank", "HR", 60000, "Junior"),
    (7, "Grace", "HR", 80000, "Mid"),
    (8, "Henry", "Sales", 90000, "Senior"),
]

columns = ["id", "name", "department", "salary", "level"]
df = spark.createDataFrame(data, columns)

df.select("name").show()
df.select("id", "name", "department", "salary", "level").filter(col("department")=="Engineering").show()
df.withColumn("bonus",when(col("level")=="Senior",(0.1*col("salary"))+col("salary")).when(col("level")=="Mid",(0.5*col("salary"))+col("salary")).otherwise(col("salary"))).show()
df.withColumn("bonus",when(col("level")=="Senior",(0.1*col("salary"))+col("salary")).when(col("level")=="Mid",(0.5*col("salary"))+col("salary")).otherwise(col("salary"))).withColumn("annual_comp",(col("salary")+col("bonus"))).show()
df.withColumn("bonus",when(col("level")=="Senior",(0.1*col("salary"))+col("salary")).when(col("level")=="Mid",(0.5*col("salary"))+col("salary")).otherwise(col("salary"))).withColumn("annual_comp",(col("salary")+col("bonus"))).select("name", "department", "salary","bonus","annual_comp").groupBy("department").agg(round(avg("salary"),2).alias("avg_salary")).orderBy(col("avg_salary").desc()).show()
df.withColumn("bonus",when(col("level")=="Senior",(0.1*col("salary"))+col("salary")).when(col("level")=="Mid",(0.5*col("salary"))+col("salary")).otherwise(col("salary"))).withColumn("annual_comp",(col("salary")+col("bonus"))).orderBy(col("annual_comp").desc()).show()

df.groupBy("department").agg(count("id").alias("emp_count")).orderBy(col("emp_count").desc()).show()
df.groupBy("department").agg(max("salary").alias("max_salaries"),min("salary").alias("min_salaries")).orderBy(col("max_salaries").desc()).show()
df.groupBy("department").agg(sum("salary").alias("total_cost")).orderBy(col("total_cost").desc()).show()
df.groupBy("level").agg(avg("salary").alias("avg_salary")).orderBy(col("avg_salary").desc()).show()
df.groupBy("department").agg(sum("salary").alias("total_cost")).orderBy(col("total_cost").desc()).limit(1).show()

df.createOrReplaceTempView("employees")
spark.sql("""
          SELECT name as employee FROM employees 
          WHERE salary > 75000
          ORDER BY salary DESC
""").show()
spark.sql(""" 
          SELECT COUNT(name) AS employee_count FROM employees
          GROUP BY department
          ORDER BY employee_count DESC
""").show()
spark.sql(""" 
          SELECT name, salary FROM employees
          ORDER BY salary DESC LIMIT 3
""").show()
spark.sql(""" 
        SELECT department, avg(salary) as avg_salary
        FROM employees
        GROUP BY department
        HAVING avg_salary > 70000
""").show()
spark.sql("""
    SELECT 
        name, 
        department, 
        salary,
        avg_dept_salary
    FROM (
        SELECT 
            name, 
            department, 
            salary,
            AVG(salary) OVER(PARTITION BY department) as avg_dept_salary
        FROM employees
    ) 
    WHERE salary > avg_dept_salary
""").show()

window_rank=Window.partitionBy("department").orderBy(col("salary").desc())
df.withColumn("rank",rank().over(window_rank)).select("rank", "name", "department", "salary", "level").show()
w=Window.orderBy(col("salary").asc())
df.withColumn("prev_amount", lag("salary", 1).over(w)).withColumn("value_change",col("salary")-round(col("prev_amount"),2)).show()
wavg=Window.partitionBy("department").orderBy(col("salary").desc())
df.withColumn("depart_avg",avg("salary").over(wavg)).select("name","department","salary","depart_avg").orderBy(col("depart_Avg").desc()).show()
window_running=Window.orderBy("id").rowsBetween(Window.unboundedPreceding,Window.currentRow)
df.withColumn("running_total",round(sum("salary").over(window_running),2)).select("name","department","salary","running_total").show()
w2=Window.orderBy("id")
df.withColumn("prev_sal",lag("salary",1).over(w2)).withColumn("next_sal",lead("salary",1).over(w2)).show()

projects_data = [
    (101, "Project A", 1),  # Alice
    (102, "Project B", 2),  # Bob
    (103, "Project C", 1),  # Alice
    (104, "Project D", 5),  # Eve
    (105, "Project E", 8),  # Henry
    (106, "Project F", 10), # No employee with id=10!
]

projects_columns = ["project_id", "project_name", "id"]
projects_df = spark.createDataFrame(projects_data, projects_columns)

inner=df.join(
    projects_df,
    on="id",
    how="inner"
)
inner.select(
    "project_id",
    "project_name",
    "id", 
    "name", 
    "department", 
    "salary", 
    "level"
).show()
left=projects_df.join(
    df,
    on="id",
    how="left"
)
left.select(
    "project_id",
    "project_name",
).show()
right=projects_df.join(
    df,
    on="id",
    how="right"
)
right.select(
    "id", 
    "name", 
    "department", 
    "salary", 
    "level"
).show()
df.join(projects_df,on="id",how="right").groupBy("id").agg(count("project_id")).alias("procject_count").show()
df.join(projects_df,on="id",how="left_anti").show()

sales_data = [
    (1, "2024-01-05", "Alice", "Laptop", 2, 999.99, "completed"),
    (2, "2024-01-05", "Bob", "Mouse", 5, 29.99, "completed"),
    (3, "2024-01-06", "Alice", "Keyboard", 1, 79.99, "completed"),
    (4, "2024-01-06", "Charlie", "Monitor", 1, 299.99, "cancelled"),
    (5, "2024-01-07", "Bob", "Laptop", 1, 999.99, "completed"),
    (6, "2024-01-07", "Diana", "Mouse", 10, 29.99, "completed"),
    (7, "2024-01-08", "Alice", "Headphones", 2, 149.99, "completed"),
    (8, "2024-01-08", "Eve", "Laptop", 1, 999.99, "pending"),
    (9, "2024-01-09", "Bob", "Monitor", 2, 299.99, "completed"),
    (10, "2024-01-09", "Charlie", "Keyboard", 3, 79.99, "completed"),
]

sales_columns = ["order_id", "date", "customer", "product", "quantity", "price", "status"]
sales_df = spark.createDataFrame(sales_data, sales_columns)
sales_df.filter(col("status")=="completed").select(round(sum(col("quantity")*col("price")),2).alias("total_revenue")).show()
sales_df.groupBy("customer").agg(round(sum(col("quantity")*col("price")),2).alias("total_revenue")).select("customer","total_revenue").orderBy(col("total_revenue").desc()).limit(1).show()
sales_df.select("product").orderBy(col("quantity").desc()).limit(1).show()
w2=Window.partitionBy(col("date")).orderBy(col("date").desc())
sales_df.filter(col("status") == "completed").withColumn("daily_revenue", round(sum(col("quantity") * col("price")).over(w2), 2)).show()
w3=Window.partitionBy("customer").orderBy(col("price").desc())
sales_df.withColumn("rank",rank().over(w3)).show()
window_running=Window.orderBy("date").rowsBetween(Window.unboundedPreceding,Window.currentRow)
sales_df.withColumn("daily_running_total",round(sum(col("quantity") * col("price")).over(window_running),2)).show()
sales_df.filter((col("product") == "Laptop") | (col("product") == "Mouse")).select("customer").show()
sales_df.filter(col("status")=="cancelled").agg(count("order_id")).show()
sales_df.agg(count("order_id")).show()
w3=Window.partitionBy("customer")
sales_df.withColumn("cutomer_avg_amount",avg("price").over(w3)).show()
products = sales_df.select("product").distinct().withColumnRenamed("product", "p1")
products_alt = products.withColumnRenamed("p1", "p2")
all_pairs = products.join(products_alt, col("p1") < col("p2"), "inner")
bought_together = sales_df.alias("a").join(
    sales_df.alias("b"),
    (col("a.customer") == col("b.customer")) & (col("a.product") < col("b.product")),
    "inner"
).select(col("a.product").alias("p1"), col("b.product").alias("p2")).distinct()
all_pairs.join(bought_together, ["p1", "p2"], "left_anti").show()
