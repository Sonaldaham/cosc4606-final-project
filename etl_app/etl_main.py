import pandas as pd
from sqlalchemy import create_engine

POSTGRES_USER = "pipeline_user"
POSTGRES_PASS = "pipeline_pass"
POSTGRES_HOST = "postgres"
POSTGRES_DB   = "pipeline_db"

RAW_FILE = "data/raw/your_raw_file.csv"
STAGING_TABLE = "staging_raw"

def load_raw_to_postgres():
    print("Reading raw CSV...")
    df = pd.read_csv(RAW_FILE)

    print("Connecting to Postgres...")
    engine = create_engine(
        f"postgresql+psycopg2://{POSTGRES_USER}:{POSTGRES_PASS}@{POSTGRES_HOST}:5432/{POSTGRES_DB}"
    )

    print("Writing to staging table...")
    df.to_sql(STAGING_TABLE, engine, if_exists="replace", index=False)
    print("Done.")

if __name__ == "__main__":
    load_raw_to_postgres()