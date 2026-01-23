import requests
from datetime import datetime, timezone
from typing import List, Dict

from scripts.config import config


class BinanceClient:
    def __init__(self, base_url: str):
        self.base_url = base_url.rstrip("/")

    def fetch_ticker_prices(self) -> List[Dict]:
        url = f"{self.base_url}/api/v3/ticker/price"
        response = requests.get(url, timeout=10)
        response.raise_for_status()

        ingestion_time = datetime.now(timezone.utc).isoformat()

        return {
            "ingestion_time": ingestion_time,
            "data": response.json()
        }


def get_binance_client() -> BinanceClient:
    return BinanceClient(config.CRYPTO_API_BASE_URL)
