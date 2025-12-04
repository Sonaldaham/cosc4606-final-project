from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp

spark = (
    SparkSession.builder
    .appName("clean_games_job")
    .master("spark://spark-master:7077")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "admin")
    .config("spark.hadoop.fs.s3a.secret.key", "minioP@szw0rD")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.driver.bindAddress", "0.0.0.0")
    .config("spark.driver.host", "spark-master")
    .getOrCreate()
)

print("Reading raw dataset...")
df = spark.read.parquet("s3a://raw-data/0000.parquet")

df_clean = df.select(
    col("AppID").alias("appid"),
    col("Name").alias("name"),
    col("Price").alias("price"),
    col("Positive").alias("positive"),
    col("Negative").alias("negative"),
    col("Score rank").alias("score_rank"),
    col("Average playtime forever").alias("average_playtime_forever"),
    col("Developers").alias("developers"),
    col("Publishers").alias("publishers"),
).dropna()

df_clean = df_clean.withColumn("ingest_timestamp", current_timestamp())

print("Saving cleaned CSV for Airflow/Postgres...")
df_clean.toPandas().to_csv(
    "/opt/airflow/dags/cleaned_games.csv",
    index=False
)

print("Spark job complete.")
spark.stop()
