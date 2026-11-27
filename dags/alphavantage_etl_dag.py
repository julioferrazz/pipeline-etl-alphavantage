import os
from datetime import datetime, timedelta

from airflow.decorators import dag, task  # type: ignore
from dotenv import load_dotenv

from src.extract import get_alpha_vantage_data
from src.load import load_to_db
from src.transform import transform_daily_stock

default_args = {"owner": "Julio", "retries": 2, "retry_delay": timedelta(minutes=2)}


@dag(
    dag_id="alphavantage_pipeline_etl",
    default_args=default_args,
    start_date=datetime(2026, 11, 1),
    schedule="@daily",
    catchup=False,
)
def pipeline_stock_data():
    @task
    def extract() -> str:
        load_dotenv()
        api_key = os.getenv("ALPHA_VANTAGE_API_KEY")
        return get_alpha_vantage_data(api_key)

    @task
    def transform(json_path: str) -> str:
        return transform_daily_stock(json_path)

    @task
    def load(parquet_path: str):
        load_to_db(parquet_path)

    json_path = extract()
    parquet_path = transform(json_path)
    load(parquet_path)


pipeline_stock_data()
