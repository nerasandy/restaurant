from pyspark import pipelines as dp
from pyspark.sql import functions as F

env = spark.conf.get("env")
catalog = spark.conf.get("catalog")

source_path = f"/Volumes/{catalog}_{env}/landing/aws_landing_volume/"
restaurants_file_glob = "restaurants.csv"

@dp.table(
    name=f"{catalog}_{env}.silver.dim_restaurants",
    comment = "load restaurant data to silver",
    cluster_by_auto = True,
    table_properties = {
        "layer" : "silver",
        "delta.enableChangeDataFeed" : "true",
        "delta.autoOptimize.optimizeWrite" : "true",
        "delta.autoOptimize.autoCompact" : "true",
    }
    
)

def restaurants_df():
    df_read = (spark.readStream
                   .format("cloudFiles")
                   .option("cloudFiles.format", "csv")
                   .option("cloudFiles.InferSchema", "true")
                   .option("pathGlobFilter", restaurants_file_glob)
                   .load(source_path))
    
    df_withcol = (df_read.withColumn("file_name", F.col("_metadata.file_name"))
                        .withColumn("ingested_at",F.current_timestamp())
    )
    return df_withcol
   



        
