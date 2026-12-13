from pyspark import pipelines as dp
from pyspark.sql.functions import *

env = spark.conf.get("env")
catalog = spark.conf.get("catalog")

@dp.materialized_view(
    name = f"{catalog}_{env}.gold.restaurant_reviews",
    comment = "this tables has reviews summary for each restaurant",
    cluster_by = ["restaurant_id"],
    table_properties = {"quality":"gold"}
)

def rest_reviews():
    df_reviews_read = (
    dp.read(f"{catalog}_{env}.silver.fact_cust_reviews")
    .groupBy("restaurant_id")
    .agg(
        countDistinct("review_id").alias("total_reviews"),
        round(avg("rating"),2).alias("avg_rating"),
        sum(when(col("rating") == 5, 1).otherwise(0)).alias("rating_5_count"),
        sum(when(col("rating") == 4, 1).otherwise(0)).alias("rating_4_count"),
        sum(when(col("rating") == 3, 1).otherwise(0)).alias("rating_3_count"),
        sum(when(col("rating") == 2, 1).otherwise(0)).alias("rating_2_count"),
        sum(when(col("rating") == 1, 1).otherwise(0)).alias("rating_1_count"),
        sum(when(col("sentiment") == "positive",1).otherwise(0)).alias("sentiment_positive"),
        sum(when(col("sentiment") == "negative",1).otherwise(0)).alias("sentiment_negative"),
        sum(when(col("sentiment") == "neutral",1).otherwise(0)).alias("sentiment_neutral")
        

    )
)
    
    df_restaurant = dp.read(f"{catalog}_{env}.silver.dim_restaurants")

    df_reviews_final = (
    df_restaurant.join(df_reviews_read, on = "restaurant_id", how = "left")
    .select(
        "restaurant_id",
        col("name").alias("restaurant_name"),
        "city",
        coalesce(col("total_reviews"),lit(0)).alias("total_reviews"),
        "avg_rating",
        "rating_5_count",
        "rating_4_count",
        "rating_3_count",
        "rating_2_count",
        "rating_1_count",
        "sentiment_positive",
        "sentiment_negative",
        "sentiment_neutral"
        
    )
)
    
    return df_reviews_final