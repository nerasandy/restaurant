from pyspark import pipelines as dp
from pyspark.sql.functions import *

env = spark.conf.get("env")
catalog = spark.conf.get("catalog")

@dp.materialized_view(
    name = f"{catalog}_{env}.gold.sales_summary",
    table_properties = {"quality" : "gold"},
    cluster_by =  ["order_date"]
    
)

def sales_summary():
    df_read = (
         spark.read.table(f"{catalog}_{env}.silver.orders_fact")
           .groupBy("order_date")
           .agg(
               countDistinct(col("order_id")).alias("total_orders"),
               sum(col("total_amount")).alias("total_revenue"),
               avg(col("total_amount")).alias("avg_revenue"),
               countDistinct(col("customer_id")).alias("unique_customers"),
               countDistinct(col("restaurant_id")).alias("unique_restaurants"),
               countDistinct(when(col("order_type") == "dine_in", col("order_id")).otherwise(None)).alias("dine_in_orders"),
               countDistinct(when(col("order_type") == "take_away", col("order_id"))).alias("take_away_orders"),
               countDistinct(when(col("order_type") == "delivery", col("order_id")).otherwise(None)).alias("delivery_orders"))
            
               
               
                                              
           

           .select(
               
               "order_date",
               "total_orders",
               "total_revenue",
               "avg_revenue",
               "unique_customers",
               "unique_restaurants",
               "dine_in_orders",
               "take_away_orders",
               "delivery_orders",
               

           )     
                
           
)
    
    return df_read