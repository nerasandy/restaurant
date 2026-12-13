from pyspark import pipelines as dp
from pyspark.sql import functions as F

env = spark.conf.get("env")
catalog = spark.conf.get("catalog")
source_path = f"/Volumes/{catalog}_{env}/landing/aws_landing_volume/"
orders_file_glob = "customers.csv"

@dp.table(
    name = f"{catalog}_{env}.silver.dim_customers",
    comment = "load customers data",
    table_properties = {
        "quality" : "silver",
        "layer" : "silver",
        "source" : "csv",
        "delta.enableChangeDataFeed" : "true",
        "delta.autoOptimize.optimizeWrite" : "true",
        "delta.autoOptimize.autoCompact" : "true",
        "enable_auto_cluster": "true"

    }
)

def customers():
    df_read = (spark.readStream
                    .format("cloudFiles")
                    .option("cloudFiles.format", "csv")
                    .option("pathGlobFilter",orders_file_glob)
                    .option("header","true")
                    .option("cloudFiles.inferColumnTypes", "true")
                    
                    .option("delimiter",",")
                    .load(source_path)
                )
    df_with_col = (df_read.withColumn("file_name",F.col("_metadata.file_name"))
                          .withColumn("ingested_at", F.current_timestamp())
                   
    )

    return df_with_col