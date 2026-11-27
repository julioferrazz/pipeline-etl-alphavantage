import argparse
import os

from dotenv import load_dotenv

from src.extract import get_alpha_vantage_data
from src.load import load_to_db
from src.transform import transform_daily_stock


def main(symbols: list[str]) -> None:
    load_dotenv()
    api_key = os.getenv("ALPHA_VANTAGE_API_KEY")
    for symbol in symbols:
        print("Initiating extraction... ")
        json_path = get_alpha_vantage_data(api_key, symbol=symbol)
        print("\nExtraction done!")
        print("Transforming data...")
        parquet_path = transform_daily_stock(json_path)
        print("\nTransformation done!")
        print("Saving data in PostgreSQL...")
        load_to_db(parquet_path)
        print("\nData saved sucessfully!")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--symbols", nargs="+", default=["IBM"])
    args = parser.parse_args()
    main(args.symbols)
