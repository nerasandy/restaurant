from pyspark import pipelines as dp
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window

env = spark.conf.get("env")
catalog = spark.conf.get("catalog")

@dp.materialized_view(
    name = f"{catalog}_{env}.gold.customer360",
    comment = "load customer restaurant statistics",
    cluster_by = ["customer_id"],
    table_properties = {"quality":"gold"}
)

def customer360():
    df_orders_fact = dp.read(f"{catalog}_{env}.silver.orders_fact")

    df_orders_stats = (df_orders_fact
                .groupBy("customer_id")
                .agg(
                    countDistinct(col("order_id")).alias("total_orders"),
                    sum(col("total_amount")).alias("lifetime_spend"),
                    round(avg(col("total_amount")),2).alias("avg_order_value"),
                    max("order_date").alias("last_order_date")
                    
                )
                .withColumn("loyalty_tier",
                            when(col("lifetime_spend") >= 5000, "platinum")
                            .when(col("lifetime_spend") >= 2000, "gold")
                            .when(col("lifetime_spend") >= 1000, "silver")
                            .otherwise("silver")
                )
    )

    df_reviews = dp.read(f"{catalog}_{env}.silver.fact_cust_reviews")

    df_review_stats = (df_reviews
                       .groupBy("customer_id")
                       .agg(
                           round(avg("rating"),2).alias("avg_rating"),
                           countDistinct("review_id").alias("total_reviews")
                       )
    )

    df_restaurants = dp.read(f"{catalog}_{env}.silver.dim_restaurants")

    df_fav_restaurant = (df_orders_fact
                         .join(df_restaurants, on = "restaurant_id")
                        .groupBy("customer_id", "name")
                        .agg(
                            countDistinct("order_id").alias("total_orders")
                        )
                        
                        .withColumn("rn", row_number().over(Window.partitionBy("customer_id").orderBy(desc("total_orders"))))
                        .filter(col("rn") == 1)
                        .select("customer_id", col("name").alias("favourite_restaurant"))
                        
                        
    )

    df_order_items = dp.read(f"{catalog}_{env}.silver.fact_order_items")

    df_items_stats = (df_orders_fact
                      .join(df_order_items, on = "order_id")
                      .groupBy("customer_id","item_name")
                      .agg(
                          sum("item_quantity").alias("item_qty")
                          
                      )
                      .withColumn("rn", row_number().over(Window.partitionBy("customer_id").orderBy(desc("item_qty"))))
                      .filter(col("rn") == 1)
                      #.orderBy("customer_id","total_items")
                      .select("customer_id",col("item_name").alias("favourite_item"))
    )

    df_customers = dp.read(f"{catalog}_{env}.silver.dim_customers")

    df_customer360 = (df_customers
                      .join(df_orders_stats, on = "customer_id", how = "left")
                      .join(df_review_stats, on = "customer_id", how = "left")
                      .join(df_fav_restaurant, on = "customer_id", how = "left")
                      .join(df_items_stats, on = "customer_id", how = "left")
                      .select(
                          "customer_id",
                          col("name").alias("customer_name"),
                          col("city").alias("customer_city"),
                          col("email").alias("customer_email"),
                          "join_date",
                          
                          "loyalty_tier",
                          coalesce(col("total_orders"), lit(0)).alias("total_orders"),
                          coalesce("lifetime_spend", lit(0)).cast("decimal(20,2)").alias("lifetime_spend"),
                          coalesce("avg_order_value", lit(0)).cast("decimal(20,2)").alias("avg_order_value"),
                          "last_order_date",
                          coalesce("avg_rating", lit(0)).cast("decimal(20,2)").alias("average_rating"),
                          coalesce("total_reviews", lit(0)).cast("decimal(20,2)").alias("total_reviews"),
                          "favourite_restaurant",
                          "favourite_item",
                          when(col("lifetime_spend")>=5000, True).otherwise(False).alias("vip")
                          
                      )
    )

    return df_customer360