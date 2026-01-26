from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, avg, min, max, last, count
from pyspark.sql.window import Window

def run():
    spark = SparkSession.builder.appName("SilverToGoldCrypto").getOrCreate()

    silver_path = "./data_lake/silver/crypto_prices/*/*.parquet"
    gold_path = "./data_lake/gold/crypto/prices_daily/"

    df = spark.read.parquet(silver_path)

    df = df.withColumn("date", to_date(col("event_time")))

    window = Window.partitionBy("symbol", "date").orderBy(col("event_time").desc())

    df_with_close = df.withColumn("last_price", last("price").over(window))

    gold_df = df.groupBy("symbol", "date").agg(
        avg("price").alias("avg_price"),
        min("price").alias("min_price"),
        max("price").alias("max_price"),
        last("price").alias("last_price"),
        count("*").alias("event_count")
    ).withColumn("ingestion_date", to_date(col("date")))

    gold_df.write.partitionBy("date").mode("overwrite").parquet(gold_path)

    print("Gold table written successfully!")

if __name__ == "__main__":
    run()
