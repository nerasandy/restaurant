from pyspark import pipelines as dp
from pyspark.sql import functions as F

env = spark.conf.get("env")
catalog = spark.conf.get("catalog")
source_path = f"/Volumes/{catalog}_{env}/landing/aws_landing_volume/"
menu_items_file_glob = "menu_items.csv"

@dp.table(
    name = f"{catalog}_{env}.silver.dim_menu_items",
    comment = "load menu items data into silver",
    cluster_by_auto = True,
    table_properties = {
        "quality" : "silver",
        "layer" : "silver",
        "format" : "csv",
        "delta.enableChangeDataFeed" : "true",
        "delta.autoOptimize.optimizeWrite" : "true",
        "delta.autoOptimize.autoCompact" : "true"
        

    }
)

def menu_items():
    df_read = (spark.readStream
                   .format("cloudFiles")
                   .option("cloudFiles.format", "csv")
                   .option("cloudFiles.inferSchema", "true")
                   .option("pathGlobFilter", menu_items_file_glob)
                   .load(source_path)
                   )
    
    df_with_col = (df_read.withColumn("file_name", F.col("_metadata.file_name"))
                          .withColumn("ingested_at",F.current_timestamp())
    )

    return df_with_col