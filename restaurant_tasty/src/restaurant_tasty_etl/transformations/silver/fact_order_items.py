from pyspark import pipelines as dp
from pyspark.sql.functions import * 
from pyspark.sql.types import * 

env = spark.conf.get("env")
catalog = spark.conf.get("catalog")
source_path = f"/Volumes/{catalog}_{env}/landing/aws_landing_volume/"
orders_file_glob = "historical_orders.csv"

@dp.table(
    name = f"{catalog}_{env}.silver.fact_order_items",
    comment = "order items data",
    table_properties = {
        "quality" : "silver",
        "layer" : "silver",
        "source_format" : "csv",
        "delta.enableChangeDataFeed" : "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
        "enable_auto_cluster": "true"

    }
)

@dp.expect_all_or_drop(
    {
        "valid_order_id": "order_id is not null",
        "valid_item_id": "item_id is not null",
        "valid_restaurant_id": "restaurant_id is not null",
        "valid_order_timestamp": "order_timestamp is not null",
        "valid_quantity": "item_quantity>0",
        "valid_unit_price": "item_unit_price>0",
        "valid_subtotal": "subtotal>0"
    
    }


)

def fact_order_items():

    items_schema = ArrayType( StructType([
    StructField("item_id", StringType(), True),
    StructField("name", StringType(), True),
    StructField("category", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("unit_price", DoubleType(), True),
    StructField("subtotal", DoubleType(), True)
]))
    
    df_fact_orders = (spark.readStream
                           .format("cloudFiles")
                           .option("cloudFiles.format", "csv")
                           .option("pathGlobFilter", orders_file_glob)
                           .option("header", "true")       # Uses the first row as column names
                           .option("header", "true")       # Uses the first row as column names
                           .option("cloudFiles.inferColumnTypes", "true")  # Automatically detects data types
                           .option("quote",'"')
                           .option("escape",'"')
                           .option("multiline","true")
                           .option("delimiter", ",")
                           .load(source_path))
    
    with_fact_order_tems = (df_fact_orders.withColumn("items_parsed", from_json(col("items"), items_schema))
                                          .withColumn("order_timestamp",to_timestamp(col("timestamp")))
                                          .withColumn("order_date",to_date(col("timestamp")))
                                          .withColumn("item",explode(col("items_parsed")))
                                          .select(
                                              "order_id",
                                              col("item.item_id").alias("item_id"),
                                              "restaurant_id",
                                              "order_timestamp",
                                              "order_date",
                                              col("item.name").alias("item_name"),
                                              col("item.category").alias("item_category"),
                                              col("item.quantity").alias("item_quantity"),
                                              col("item.unit_price").alias("item_unit_price"),
                                              col("item.subtotal").alias("subtotal")
                                          )
    
    )

    return with_fact_order_tems