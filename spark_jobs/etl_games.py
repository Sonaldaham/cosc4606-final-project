# spark_jobs/etl_games.py

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
import socket

# ---------- CONFIG ----------
MINIO_ENDPOINT = "http://minio:9000"
MINIO_ACCESS_KEY = "admin"
MINIO_SECRET_KEY = "minioP@szw0rD"
RAW_PARQUET_PATH = "s3a://raw-data/0000.parquet"

POSTGRES_URL = "jdbc:postgresql://192.168.56.101:5432/skoggalaliyannage_db"
POSTGRES_USER = "skoggalaliyannage"
POSTGRES_PASSWORD = "jFZYbLD3NLw8sfiN"
POSTGRES_DRIVER = "org.postgresql.Driver"

# ---------- SPARK SESSION ----------
driver_host = socket.gethostname()

spark = (
    SparkSession.builder
    .appName("games-etl")
    .master("spark://spark-master:7077")
    # Communication
    .config("spark.driver.host", driver_host)
    .config("spark.driver.bindAddress", "0.0.0.0")
    # MinIO / S3
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
    .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
    .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
    # JDBC driver
    .config("spark.jars.packages", "org.postgresql:postgresql:42.7.3")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# ---------- EXTRACT ----------
df_raw = spark.read.parquet(RAW_PARQUET_PATH)

# ---------- TRANSFORM: base cleaned_games ----------
df_clean = (
    df_raw.select(
        "AppID",
        "Name",
        "Release date",
        "Price",
        "Positive",
        "Negative",
        "Score rank",
        "Average playtime forever",
        "Developers",
        "Publishers",
        "Genres",
        "User score"
    )
    .dropna(subset=["AppID", "Name", "Price"])
    .withColumnRenamed("Release date", "release_date")
    .withColumnRenamed("Average playtime forever", "avg_playtime_forever")
    .withColumnRenamed("Score rank", "score_rank")
    .withColumnRenamed("User score", "user_score")
    .withColumn("ingest_timestamp", current_timestamp())
)

# ---------- LOAD: cleaned_games ----------
(
    df_clean.write
    .format("jdbc")
    .option("url", POSTGRES_URL)
    .option("dbtable", "cleaned_games")
    .option("user", POSTGRES_USER)
    .option("password", POSTGRES_PASSWORD)
    .option("driver", POSTGRES_DRIVER)
    .mode("overwrite")
    .save()
)

# ---------- ANALYTIC TABLE 1: games_by_genre ----------
# Genres is CSV-like string, e.g. "Action,Indie"
df_genre_exploded = (
    df_clean
    .withColumn("genre", explode(split(col("Genres"), ",")))
    .withColumn("genre", trim(col("genre")))
    .filter(col("genre") != "")
)

games_by_genre = (
    df_genre_exploded
    .groupBy("genre")
    .agg(
        countDistinct("AppID").alias("num_games"),
        avg("Price").alias("avg_price"),
        avg("avg_playtime_forever").alias("avg_playtime"),
        avg("score_rank").alias("avg_score_rank")
    )
    .orderBy(col("num_games").desc())
)

(
    games_by_genre.write
    .format("jdbc")
    .option("url", POSTGRES_URL)
    .option("dbtable", "games_by_genre")
    .option("user", POSTGRES_USER)
    .option("password", POSTGRES_PASSWORD)
    .option("driver", POSTGRES_DRIVER)
    .mode("overwrite")
    .save()
)

# ---------- ANALYTIC TABLE 2: developer_stats ----------
developer_stats = (
    df_clean
    .groupBy("Developers")
    .agg(
        countDistinct("AppID").alias("num_games"),
        avg("Positive").alias("avg_positive_reviews"),
        avg("Negative").alias("avg_negative_reviews"),
        avg("Price").alias("avg_price"),
        avg("user_score").alias("avg_user_score")
    )
    .withColumnRenamed("Developers", "developer")
    .orderBy(col("num_games").desc())
)

(
    developer_stats.write
    .format("jdbc")
    .option("url", POSTGRES_URL)
    .option("dbtable", "developer_stats")
    .option("user", POSTGRES_USER)
    .option("password", POSTGRES_PASSWORD)
    .option("driver", POSTGRES_DRIVER)
    .mode("overwrite")
    .save()
)

# ---------- ANALYTIC TABLE 3: price_review_buckets ----------
df_with_ratio = df_clean.withColumn(
    "positive_ratio",
    col("Positive") / (col("Positive") + col("Negative"))
)

df_price_buckets = (
    df_with_ratio
    .withColumn(
        "price_bucket",
        when(col("Price") == 0, "Free") \
       .when(col("Price") <= 5, "0–5") \
       .when(col("Price") <= 15, "5–15") \
       .when(col("Price") <= 30, "15–30") \
       .otherwise("30+")
    )
)

price_review_buckets = (
    df_price_buckets
    .groupBy("price_bucket")
    .agg(
        countDistinct("AppID").alias("num_games"),
        avg("positive_ratio").alias("avg_positive_ratio"),
        avg("avg_playtime_forever").alias("avg_playtime")
    )
    .orderBy("price_bucket")
)

(
    price_review_buckets.write
    .format("jdbc")
    .option("url", POSTGRES_URL)
    .option("dbtable", "price_review_buckets")
    .option("user", POSTGRES_USER)
    .option("password", POSTGRES_PASSWORD)
    .option("driver", POSTGRES_DRIVER)
    .mode("overwrite")
    .save()
)

spark.stop()
