from ingestion.api_clients.binance_client import get_binance_client

if __name__ == "__main__":
    client = get_binance_client()
    result = client.fetch_ticker_prices()

    print("Ingestion time:", result["ingestion_time"])
    print("Sample record:", result["data"][0])
