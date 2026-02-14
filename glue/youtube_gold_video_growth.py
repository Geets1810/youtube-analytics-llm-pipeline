import sys
from pyspark.sql.functions import stddev
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from pyspark.sql.functions import (
    col,
    min as spark_min,
    max as spark_max,
    count,
    first
)
from pyspark.sql.window import Window

# Initialize Spark
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

print("Gold Growth Job Started")

silver_path = "s3://youtube-analytics-anjali/youtube/silver/fct_video_metrics_snapshot/"
semantic_path = "s3://youtube-analytics-anjali/youtube/silver/dim_video_semantic/"
gold_path = "s3://youtube-analytics-anjali/youtube/gold/fct_video_growth/"

# ----------------------------------------
# Read Silver facts
# ----------------------------------------
df = spark.read.parquet(silver_path)
print("Silver rows:", df.count())

# ----------------------------------------
# Window definitions
# ----------------------------------------
window_asc = Window.partitionBy("video_id").orderBy("snapshot_ts")
window_desc = Window.partitionBy("video_id").orderBy(col("snapshot_ts").desc())

# ----------------------------------------
# Growth metrics
# ----------------------------------------
growth_df = (
    df
    .withColumn("first_views", first("view_count").over(window_asc))
    .withColumn("latest_views", first("view_count").over(window_desc))
    .groupBy("video_id")
    .agg(
        spark_min("first_views").alias("first_views"),
        spark_max("latest_views").alias("latest_views"),
        count("*").alias("snapshot_count")
    )
)

vol_df = (
    df.groupBy("video_id")
    .agg(
        stddev("view_count").alias("view_stddev")
    )
)

growth_df = (
    growth_df
    .withColumn("view_delta", col("latest_views") - col("first_views"))
    .withColumn("growth_ratio", col("latest_views") / col("first_views"))
    .withColumn("stability_score", col("view_delta") / col("snapshot_count"))
    .withColumn("normalized_growth", col("view_delta") / col("first_views"))
)

growth_with_vol_df = growth_df.join(
    vol_df,
    on="video_id",
    how="inner"
)

# ----------------------------------------
# Read Semantic Enrichment
# ----------------------------------------
semantic_df = spark.read.parquet(semantic_path)

# ----------------------------------------
# Join Semantic Layer
# ----------------------------------------
gold_df = growth_with_vol_df.join(
    semantic_df,
    on="video_id",
    how="left"
)

print("Final Gold schema:")
gold_df.printSchema()

# ----------------------------------------
# Write Gold
# ----------------------------------------
(
    gold_df
    .write
    .mode("overwrite")
    .parquet(gold_path)
)

print("Gold growth table with semantic enrichment written successfully")
