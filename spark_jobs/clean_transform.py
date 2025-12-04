from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp

def main():

    # -----------------------------
    # 1. Create Spark Session
    # -----------------------------
    spark = (
        SparkSession.builder
        .appName("clean_transform")
        .getOrCreate()
    )

    print("\n Spark Job Started: clean_transform.py\n")

    # -----------------------------
    # 2. Read raw Parquet from MinIO
    # -----------------------------
    raw_path = "s3a://raw-data/0000.parquet"

    print(f"Reading raw data from: {raw_path}")

    df = spark.read.parquet(raw_path)

    # -----------------------------
    # 3. Perform Cleaning / Selection
    # -----------------------------
    df_clean = df.select(
        "AppID",
        "Name",
        "Release date",
        "Price",
        "Positive",
        "Negative",
        "Score rank",
        "Average playtime forever",
        "Developers",
        "Publishers"
    )

    df_clean = df_clean.dropna()

    df_clean = df_clean.withColumn("ingest_timestamp", current_timestamp())

    print("✨ Cleaning complete. Sample:")
    df_clean.show(5)

    # -----------------------------
    # 4. Export cleaned CSV for Airflow → Postgres
    # -----------------------------
    output_path = "/opt/spark-apps/output/cleaned_games.csv"

    print(f"Writing cleaned dataset to: {output_path}")

    (
        df_clean.coalesce(1)                   # 1 CSV file
        .write
        .mode("overwrite")
        .option("header", "true")
        .csv("/opt/spark-apps/output/temp_csv")  # temporary folder
    )

    # Rename actual CSV to cleaned_games.csv (Spark exports with random filename)
    import os
    import glob
    import shutil

    temp_folder = "/opt/spark-apps/output/temp_csv"
    final_file = "/opt/spark-apps/output/cleaned_games.csv"

    csv_files = glob.glob(f"{temp_folder}/part-*.csv")

    if len(csv_files) > 0:
        shutil.move(csv_files[0], final_file)
        shutil.rmtree(temp_folder)
        print("Cleaned CSV exported successfully.")
    else:
        print("ERROR: CSV file not found in temp folder.")

    spark.stop()
    print("\nSpark job completed successfully.\n")


if __name__ == "__main__":
    main()
