import json
from pathlib import Path

import pandas as pd


def transform_daily_stock(json_path: Path | str) -> str:
    try:
        with open(json_path, "r") as f:
            data = json.load(f)
    except FileNotFoundError:
        raise FileNotFoundError(f"File not found in path: {json_path}")

    symbol = data["Meta Data"]["2. Symbol"]
    df = (
        pd.DataFrame.from_dict(data["Time Series (Daily)"], orient="index")
        .reset_index()
        .rename(columns={"index": "date"})
    )
    df["symbol"] = symbol
    df["date"] = pd.to_datetime(df["date"])
    df.columns = df.columns.str.replace(r"\d+\.\s+", "", regex=True)
    df[["open", "high", "low", "close"]] = (
        df[["open", "high", "low", "close"]].astype(float).round(2)
    )
    df["volume"] = df["volume"].astype(int)
    df = df.sort_values(by="date")

    BASE_DIR = Path(__file__).resolve().parent.parent
    processed_dir = BASE_DIR / "data" / "processed"
    processed_dir.mkdir(parents=True, exist_ok=True)

    parquet_path = processed_dir / f"{symbol}_daily.parquet"
    df.to_parquet(parquet_path, index=False)

    return str(parquet_path)


if __name__ == "__main__":
    BASE_DIR = Path(__file__).resolve().parent.parent
    json_path = BASE_DIR / "data" / "raw" / "IBM_daily.json"
    transform_daily_stock(json_path)
