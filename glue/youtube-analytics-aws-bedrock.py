from pyspark.sql.functions import col
from pyspark.context import SparkContext
from awsglue.context import GlueContext

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

dim_video_path = "s3://youtube-analytics-anjali/youtube/silver/dim_video/"
semantic_input_path = "s3://youtube-analytics-anjali/youtube/silver/semantic_input/"

dim_df = spark.read.parquet(dim_video_path)

semantic_df = dim_df.select(
    col("video_id"),
    col("title"),
    col("description")
)

semantic_df = semantic_df.filter(col("description").isNotNull())

(
    semantic_df
    .coalesce(1)
    .write
    .mode("overwrite")
    .option("header", True)
    .csv(semantic_input_path)
)
