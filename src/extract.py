import json
import os
from pathlib import Path

import requests
from dotenv import load_dotenv


def get_alpha_vantage_data(
    api_key: str | None,
    symbol: str = "IBM",
    outputsize: str = "compact",
    function: str = "TIME_SERIES_DAILY",
) -> str:

    if not api_key:
        raise ValueError("API key not provided or missing in .env")

    url = f"https://www.alphavantage.co/query?function={function}&symbol={symbol}&outputsize={outputsize}&apikey={api_key}"
    response = requests.get(url, timeout=40)
    response.raise_for_status()
    resp_json = response.json()

    if (
        "Error Message" in resp_json
        or "Information" in resp_json
        or "Note" in resp_json
    ):
        msg = (
            resp_json.get("Error Message")
            or resp_json.get("Information")
            or resp_json.get("Note")
        )
        raise ValueError(f"Alpha Vantage API error: {msg}")

    BASE_DIR = Path(__file__).resolve().parent.parent
    raw_dir = BASE_DIR / "data" / "raw"
    raw_dir.mkdir(parents=True, exist_ok=True)
    json_path = raw_dir / f"{symbol}_daily.json"

    with open(json_path, "w") as f:
        json.dump(resp_json, f, indent=2)

    print(f"Data saved in: {json_path}")
    return str(json_path)


if __name__ == "__main__":
    load_dotenv()
    api_key = os.getenv("ALPHA_VANTAGE_API_KEY")
    get_alpha_vantage_data(api_key)
