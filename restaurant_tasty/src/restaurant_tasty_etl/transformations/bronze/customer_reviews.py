from pyspark import pipelines as dp
from pyspark.sql.functions import *
from pyspark.sql.types import *

env = spark.conf.get("env")
catalog = spark.conf.get("catalog")
source_path = f"/Volumes/{catalog}_{env}/landing/aws_landing_volume/"
orders_file_glob = "customer_reviews.csv"

@dp.table(
    
        name = f"{catalog}_{env}.bronze.customer_reviews",
        comment = "load customer reviews data into bronze layer",
        table_properties = {
            "quality" : "silver",
            "layer" : "silver",
            "source_format" : "csv",
            "delta.enableChangeDataFeed" : "true",
            "delta.autoOptimize.optimizeWrite" : "true",
            "delta.autoOptimize.autoCompact" : "true",
            "enable_auto_cluster": "true"
        }
    
)

def cust_reviews():
    df_cust_reviews = (spark.readStream
                           .format("cloudFiles")
                           .option("cloudFiles.format", "csv")
                           .option("pathGlobFilter", orders_file_glob)
                           .option("header", "true")       # Uses the first row as column names
                           .option("cloudFiles.inferColumnTypes", "true")  # Automatically detects data types
                           .option("delimiter", ",")
                           .load(source_path)
                        )
    df_cust_reviews_select = df_cust_reviews.select("review_id", "order_id", "customer_id", "restaurant_id", "review_text", "rating","review_timestamp")
    

    return df_cust_reviews_select