import os
from dotenv import load_dotenv

load_dotenv()

class Config:
    ENV = os.getenv("ENV", "local")

    KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS")

    DATA_LAKE_ROOT = os.getenv("DATA_LAKE_ROOT")

    CRYPTO_API_BASE_URL = os.getenv("CRYPTO_API_BASE_URL")
config = Config()
