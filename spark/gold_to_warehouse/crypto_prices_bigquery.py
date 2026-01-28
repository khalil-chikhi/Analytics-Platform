from pyspark.sql import SparkSession

def run():
    spark = (
        SparkSession.builder
        .appName("GoldToBigQuery")
        .getOrCreate()
    )

    gold_path = "./data_lake/gold/crypto/prices_daily/*/"

    df = spark.read.parquet(gold_path)

    (
        df.write
        .format("com.google.cloud.spark.bigquery")
        .option("table", "analytics-platform-485613.analytics_gold.crypto_prices_daily")
        .option("writeMethod", "direct")
        .mode("overwrite")
        .save()
    )

    print("Gold data loaded into BigQuery successfully")

if __name__ == "__main__":
    run()
