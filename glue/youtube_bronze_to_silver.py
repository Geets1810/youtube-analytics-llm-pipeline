import sys
from datetime import datetime
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from pyspark.sql.functions import (
    col,
    to_timestamp,
    to_date,
    row_number
)
from pyspark.sql.window import Window

# ----------------------------------------
# Initialize Spark / Glue
# ----------------------------------------
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

print("Glue job started — Bronze → Silver")

# ----------------------------------------
# Paths
# ----------------------------------------
dt = datetime.utcnow().strftime("%Y-%m-%d")

bronze_path = f"s3://youtube-analytics-anjali/youtube/bronze/video_snapshot/dt={dt}/"
silver_path = "s3://youtube-analytics-anjali/youtube/silver/fct_video_metrics_snapshot/"
dim_video_path = "s3://youtube-analytics-anjali/youtube/silver/dim_video/"

# ----------------------------------------
# Read Bronze
# ----------------------------------------
df = (
    spark.read
    .option("recursiveFileLookup", "true")
    .json(bronze_path)
)

row_count = df.count()
print("Bronze rows:", row_count)

if row_count == 0:
    print("No Bronze data found for today. Exiting.")
    sys.exit(0)

df.printSchema()

# ----------------------------------------
# Build FACT table
# ----------------------------------------
facts_df = df.select(
    col("id").alias("video_id"),
    to_timestamp(col("snapshot_ts")).alias("snapshot_ts"),
    col("statistics.viewCount").cast("bigint").alias("view_count"),
    col("statistics.likeCount").cast("bigint").alias("like_count"),
    col("statistics.commentCount").cast("bigint").alias("comment_count")
)

facts_df = facts_df.withColumn(
    "ingestion_date",
    to_date(col("snapshot_ts"))
)

# ----------------------------------------
# Deduplicate against existing Silver
# ----------------------------------------
try:
    existing_df = spark.read.parquet(silver_path)

    existing_snapshots = (
        existing_df
        .select("video_id", "snapshot_ts")
        .distinct()
    )

    facts_df = (
        facts_df.alias("new")
        .join(
            existing_snapshots.alias("existing"),
            on=["video_id", "snapshot_ts"],
            how="left_anti"
        )
    )

    print("Rows after anti-join:", facts_df.count())

except Exception:
    print("No existing Silver found. First run.")

facts_df = facts_df.dropDuplicates(["video_id", "snapshot_ts"])

print("Final FACT rows:", facts_df.count())

# ----------------------------------------
# Write FACT table
# ----------------------------------------
(
    facts_df
    .write
    .mode("append")
    .partitionBy("ingestion_date")
    .parquet(silver_path)
)

print("fct_video_metrics_snapshot written successfully")

# ----------------------------------------
# Build DIM table
# ----------------------------------------
video_df = df.select(
    col("id").alias("video_id"),
    col("snippet.channelId").alias("channel_id"),
    col("snippet.title").alias("title"),
    col("snippet.description").alias("description"),
    to_timestamp(col("snippet.publishedAt")).alias("published_at"),
    to_date(col("snapshot_ts")).alias("ingestion_date")
)

# Keep latest metadata per video
window_spec = Window.partitionBy("video_id").orderBy(col("ingestion_date").desc())

deduped_video_df = (
    video_df
    .withColumn("row_num", row_number().over(window_spec))
    .filter(col("row_num") == 1)
    .drop("row_num")
)

(
    deduped_video_df
    .write
    .mode("overwrite")
    .parquet(dim_video_path)
)

print("dim_video written successfully")
