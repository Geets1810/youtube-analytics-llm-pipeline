from pyspark.context import SparkContext
from awsglue.context import GlueContext
from pyspark.sql.functions import (
    col,
    max as spark_max,
    lag,
    to_date,
    datediff,
    avg,
    stddev
)
from pyspark.sql.window import Window

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

print("🚀 Gold job started — Silver → Gold")

# Paths
silver_path = "s3://youtube-analytics-anjali/youtube/silver/fct_video_metrics_snapshot/"
gold_path = "s3://youtube-analytics-anjali/youtube/gold/fct_video_performance_daily/"

# Read Silver fact
silver_df = spark.read.parquet(silver_path)

print("Silver rows:", silver_df.count())

# Collapse to DAILY level (max counters per day)
daily_df = (
    silver_df
    .groupBy("video_id", "ingestion_date")
    .agg(
        spark_max("view_count").alias("cumulative_views"),
        spark_max("like_count").alias("cumulative_likes"),
        spark_max("comment_count").alias("cumulative_comments")
    )
)

# Window for deltas
w = Window.partitionBy("video_id").orderBy("ingestion_date")

gold_df = (
    daily_df
    .withColumn("daily_views",
                col("cumulative_views") - lag("cumulative_views").over(w))
    .withColumn("daily_likes",
                col("cumulative_likes") - lag("cumulative_likes").over(w))
    .withColumn("daily_comments",
                col("cumulative_comments") - lag("cumulative_comments").over(w))
)

# Replace nulls on first day
gold_df = gold_df.fillna({
    "daily_views": 0,
    "daily_likes": 0,
    "daily_comments": 0
})

# Days since first seen
first_seen_w = Window.partitionBy("video_id")
gold_df = gold_df.withColumn(
    "days_since_first_seen",
    datediff(
        col("ingestion_date"),
        spark_max("ingestion_date").over(first_seen_w)
    )
)

# Rolling metrics (stability proxies)
rolling_w = w.rowsBetween(-6, 0)

gold_df = (
    gold_df
    .withColumn("rolling_7d_avg_views", avg("daily_views").over(rolling_w))
    .withColumn("rolling_7d_std_views", stddev("daily_views").over(rolling_w))
)

print("📊 Gold schema:")
gold_df.printSchema()

# Write Gold table
(
    gold_df
    .write
    .mode("overwrite")
    .partitionBy("ingestion_date")
    .parquet(gold_path)
)

print("✅ Gold performance table written successfully")
