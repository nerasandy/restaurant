from pyspark import pipelines as dp
from pyspark.sql.functions import col, to_timestamp, to_date, hour, date_format, when
from pyspark.sql.types import StructType, StructField, StringType

env = spark.conf.get("env")
catalog = spark.conf.get("catalog")
source_path = f"/Volumes/{catalog}_{env}/landing/aws_landing_volume/"
orders_file_glob = "historical_orders.csv"

# This file defines a sample transformation.
# Edit the sample below or add new transformations
# using "+ Add" in the file browser.


@dp.table(
    name=f"{catalog}_{env}.silver.orders_fact",
    comment="historic order data",
    table_properties={
        "quality":"silver",
        "layer":"silver",
        "source_format":"csv",
        "delta.enableChangeDataFeed":"true",
        "delta.autoOptimize.optimizeWrite":"true",
        "delta.autoOptimize.autoCompact":"true",
        "enable_auto_cluster":"true"



    }
)

@dp.expect_all_or_drop(
    {
        "valid_order_id": "order_id IS NOT NULL",
        "valid_timestamp": "order_timestamp IS NOT NULL",
        "valid_customer_id": "customer_id IS NOT NULL",
        "valid_restaurant_id": "restaurant_id is not null",
        "valid_order_status": "order_status in ('completed','pending','ready','delivered','preparing','confirmed')",
        "Valid_payment_method_type": "payment_method in ('cash','card','wallet')",
        "valid_amount": "total_amount > 0"
    }
)

def orders_silver():
    df = (spark.readStream
          .format("cloudFiles")
          .option("cloudFiles.format", "csv")
          .option("pathGlobFilter", orders_file_glob)
          .option("header", "true")       # Uses the first row as column names
          .option("cloudFiles.inferColumnTypes", "true")  # Automatically detects data types
      .option("quote",'"')
      .option("escape",'"')
      .option("multiline","true")
      .option("delimiter", ",")
      .load(source_path))

#display(df)

 
    df_with_col = (
               df.withColumn("order_timestamp",to_timestamp(col("timestamp")))
                      .withColumn("order_date",to_date(col("timestamp")))
                      .withColumn("order_hour",hour(col("timestamp")))
                      .withColumn("day_of_week",date_format(col("timestamp"),"EEEE"))
                      .withColumn("is_weekend",when(col("day_of_week").isin(["Saturday","Sunday"]),True).otherwise(False))
                      .select(
                          "order_id",
                          "order_timestamp",
                          "order_date",
                          "order_hour",
                          "day_of_week",
                          "is_weekend",
                          "restaurant_id",
                          "customer_id",
                          "order_type",
                          col("total_amount").cast("decimal(10,2)").alias("total_amount"),
                          "payment_method",
                          "order_status"
                          
                      )
    )

    return df_with_col
                          
        
    


