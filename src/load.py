import os
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, text


def load_to_db(
    parquet_path: Path | str,
    table_name: str = "daily_stock_prices",
) -> None:
    load_dotenv()
    df = pd.read_parquet(parquet_path)
    postgres_user = os.getenv("POSTGRES_USER")
    postgres_password = os.getenv("POSTGRES_PASSWORD")
    postgres_host = os.getenv("POSTGRES_HOST")
    postgres_port = os.getenv("POSTGRES_PORT")
    postgres_db = os.getenv("POSTGRES_DB")

    DATABASE_URL = f"postgresql+psycopg2://{postgres_user}:{postgres_password}@{postgres_host}:{postgres_port}/{postgres_db}"
    engine = create_engine(DATABASE_URL)
    try:
        with engine.connect() as conn:
            result = conn.execute(text("SELECT version();"))
            print("Database connected! Database version:")
            for row in result:
                print(row[0])
    except Exception as e:
        print(f"Error on connecting to database: {e}")
        raise

    df.to_sql("staging_stock_prices", con=engine, if_exists="replace", index=False)

    BASE_DIR = Path(__file__).resolve().parent.parent
    sql_path = BASE_DIR / "sql" / "Query.sql"
    create_load_query = sql_path.read_text(encoding="utf-8")
    with engine.begin() as conn:
        conn.execute(text(create_load_query))


if __name__ == "__main__":
    from src.transform import transform_daily_stock

    BASE_DIR = Path(__file__).resolve().parent.parent
    json_path = BASE_DIR / "data" / "raw" / "IBM_daily.json"

    parquet_path = transform_daily_stock(json_path)
    load_to_db(parquet_path)
