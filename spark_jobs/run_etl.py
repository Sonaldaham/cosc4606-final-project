from pyspark.sql import SparkSession
from pyspark.sql.functions import *
import socket

driver_host = socket.gethostname()

spark = (
    SparkSession.builder
    .appName("games-etl")
    .master("spark://spark-master:7077")
    .config("spark.driver.host", driver_host)
    .config("spark.driver.bindAddress", "0.0.0.0")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "admin")
    .config("spark.hadoop.fs.s3a.secret.key", "minioP@szw0rD")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
    .config("spark.jars.packages", "org.postgresql:postgresql:42.7.3")
    .getOrCreate()
)

print("=== Reading from MinIO ===")
df = spark.read.parquet("s3a://raw-data/0000.parquet")

df_clean = df.select(
    "AppID", "Name", "Release date", "Price",
    "Positive", "Negative", "Score rank",
    "Average playtime forever",
    "Developers", "Publishers"
).dropna()

df_clean = df_clean.withColumn("ingest_timestamp", current_timestamp())

print("=== Writing to PostgreSQL ===")
(
    df_clean.write
        .format("jdbc")
        .option("url", "jdbc:postgresql://postgres_bd:5432/skoggalaliyannage_db")
        .option("dbtable", "cleaned_games")
        .option("user", "skoggalaliyannage")
        .option("password", "jFZYbLD3NLw8sfiN")
        .option("driver", "org.postgresql.Driver")
        .mode("overwrite")
        .save()
)

print("=== ETL Complete ===")
spark.stop()
