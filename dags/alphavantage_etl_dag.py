import os
from datetime import datetime, timedelta

from airflow.decorators import dag, task  # type: ignore
from airflow.models.param import Param  # type: ignore
from dotenv import load_dotenv

from src.extract import get_alpha_vantage_data
from src.load import load_to_db
from src.transform import transform_daily_stock

default_args = {"owner": "Julio", "retries": 2, "retry_delay": timedelta(minutes=2)}


@dag(
    dag_id="alphavantage_pipeline_etl",
    default_args=default_args,
    params={
        "symbols": Param(
            ["IBM"], type="array", description="Lista de ativos para extrair"
        )
    },
    start_date=datetime(2026, 11, 1),
    schedule="@daily",
    catchup=False,
)
def pipeline_stock_data():
    @task
    def extract(symbol: str) -> str:
        load_dotenv()
        api_key = os.getenv("ALPHA_VANTAGE_API_KEY")
        return str(get_alpha_vantage_data(api_key, symbol=symbol))

    @task
    def transform(json_path: str) -> str:
        return transform_daily_stock(json_path)

    @task(max_active_tis_per_dag=1)
    def load(parquet_path: str):
        load_to_db(parquet_path)

    @task
    def get_symbols(**context) -> list[str]:
        return context["params"]["symbols"]

    symbols = get_symbols()
    json_paths = extract.expand(symbol=symbols)
    parquet_paths = transform.expand(json_path=json_paths)
    load.expand(parquet_path=parquet_paths)


pipeline_stock_data()
