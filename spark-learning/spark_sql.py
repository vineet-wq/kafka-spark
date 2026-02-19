from pyspark.sql import SparkSession
from pyspark.sql.functions import col,round
spark=SparkSession.builder.appName("SparkSQL").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
df=spark.read.csv("orders.csv",header=True, inferSchema=True)
df.createOrReplaceTempView("orders")
spark.sql("""SELECT order_id,customer FROM orders WHERE status ='completed' ORDER BY price DESC """).show()
spark.sql("""   select customer,count(order_id) as order_count,round(sum(quantity*price)) as total_revenue
                from orders
                group by customer
                order by total_revenue desc""").show()
spark.sql("""   select order_id, customer, quantity, price, round(quantity*price,2) as total_revenue,
                case
                    when quantity > 3 then round(quantity*price * 0.90,2)
                    else round(quantity*price * 1,2)
                end as discount_amount
                from orders
           """).show()
spark.sql("""   select customer, count(order_id) as order_count,round(price * quantity,2) as total_price
                from orders
                where (quantity*price) < (select avg(quantity*price) from orders)
                group by customer,price,quantity
                order by total_price desc
           """).show()
spark.sql("""   select customer,count(customer) as product_countquantity,
                sum(round(quantity*price,2)) as total_price
                from orders
                group by customer
                having product_countquantity>1
                order by total_price desc """).show()
spark.stop()