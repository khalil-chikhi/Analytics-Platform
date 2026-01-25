from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import (
    col,
    to_timestamp,
    to_date,
    row_number
)

from scripts.config import config


def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder
        .appName("bronze-to-silver-crypto-prices")
        .getOrCreate()
    )


def run():
    spark = create_spark_session()

    bronze_path = f"{config.DATA_LAKE_ROOT}/bronze/crypto/binance/ticker/"
    silver_path = f"{config.DATA_LAKE_ROOT}/silver/crypto_prices"

    df = spark.read.json(bronze_path)

    typed_df = (
        df
        .withColumn("price", col("price").cast("double"))
        .withColumn("event_time", to_timestamp("event_time"))
        .withColumn("ingestion_time", to_timestamp("ingestion_time"))
        .withColumn("date", to_date("event_time"))
        .select(
            "event_id",
            "source",
            "symbol",
            "price",
            "event_time",
            "ingestion_time",
            "date"
        )
    )

    window = (
        Window
        .partitionBy("source", "symbol", "event_time")
        .orderBy(col("ingestion_time").desc())
    )

    deduped_df = (
        typed_df
        .withColumn("row_num", row_number().over(window))
        .filter(col("row_num") == 1)
        .drop("row_num")
    )

    (
        deduped_df
        .write
        .mode("overwrite")
        .partitionBy("date")
        .parquet(silver_path)
    )

    spark.stop()


if __name__ == "__main__":
    run()
