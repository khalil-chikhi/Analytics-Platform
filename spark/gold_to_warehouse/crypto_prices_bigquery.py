import sys
from datetime import datetime, date
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, min as spark_min, max as spark_max
from scripts.config import config


def run(run_date: str):
    spark = (
        SparkSession.builder
        .appName("GoldToBigQuery")
        .getOrCreate()
    )

    execution_ts = datetime.now().isoformat()

    gold_path = f"{config.DATA_LAKE_ROOT}/gold/crypto/prices_daily/ingestion_date={run_date}/"

    print(f"[INFO] Starting Gold → BigQuery load")
    print(f"[INFO] run_date={run_date}, execution_ts={execution_ts}")
    print(f"[INFO] Reading from {gold_path}")

    df = spark.read.parquet(gold_path)


    if df.rdd.isEmpty():
        print(f"[ERROR] No data found for run_date={run_date}")
        sys.exit(1)

    required_columns = {"symbol", "price", "date"}
    missing = required_columns - set(df.columns)
    if missing:
        print(f"[ERROR] Missing required columns: {missing}")
        sys.exit(1)

        row_count = df.count()
    price_stats = df.select(
        spark_min(col("price")).alias("min_price"),
        spark_max(col("price")).alias("max_price"),
    ).collect()[0]

    print(f"[META] row_count={row_count}")
    print(f"[META] min_price={price_stats['min_price']}")
    print(f"[META] max_price={price_stats['max_price']}")

    (
        df.write
        .format("com.google.cloud.spark.bigquery")
        .option("table", "analytics-platform-485613.analytics_gold.crypto_prices_daily")
        .option("writeMethod", "direct")
        .option("partitionField", "date")
        .mode("overwrite")
        .save()
    )

    print("[SUCCESS] Gold data loaded into BigQuery successfully")
    sys.exit(0)


if __name__ == "__main__":
    run_date = sys.argv[1] if len(sys.argv) > 1 else date.today().isoformat()
    run(run_date)
