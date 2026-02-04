from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, avg, min, max, count
from pyspark.sql.window import Window
from pyspark.sql.functions import row_number
from datetime import datetime

from scripts.config import config

def assert_gold_schema(df):
    expected_fields = [
        ("symbol", "string"),
        ("avg_price", "double"),
        ("min_price", "double"),
        ("max_price", "double"),
        ("last_price", "double"),
        ("event_count", "bigint"),
        ("ingestion_date", "date"),
    ]

    actual_fields = [
        (field.name, field.dataType.simpleString())
        for field in df.schema.fields
    ]

    if actual_fields != expected_fields:
        print("EXPECTED FIELDS:")
        print(expected_fields)
        print("ACTUAL FIELDS:")
        print(actual_fields)
        raise ValueError("Gold schema mismatch (name/type/order)")

    print("Gold schema validated (name, type, order)")

def run():
    spark = (
    SparkSession.builder.appName("SilverToGoldCrypto")
    .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
    .getOrCreate()
    )

    silver_path = f"{config.DATA_LAKE_ROOT}/silver/crypto_prices/*/*.parquet"
    gold_path = f"{config.DATA_LAKE_ROOT}/gold/crypto/prices_daily/"
    df = spark.read.parquet(silver_path)
    df = df.withColumn("ingestion_date", to_date(col("event_time")))
    w = Window.partitionBy("symbol", "ingestion_date").orderBy(col("event_time").desc())

    latest_df = (
        df.withColumn("rn", row_number().over(w))
        .filter(col("rn") == 1)
        .select("symbol", "ingestion_date", col("price").alias("last_price"))
        )

    agg_df = df.groupBy("symbol", "ingestion_date").agg(
        avg("price").alias("avg_price"),
        min("price").alias("min_price"),
        max("price").alias("max_price"),
        count("*").alias("event_count")
        )

    gold_df = (
        agg_df
        .join(latest_df, ["symbol", "ingestion_date"], "inner")
        .select(
            "symbol",
            "avg_price",
            "min_price",
            "max_price",
            "last_price",
            "event_count",
            "ingestion_date"
        )
    )
    assert_gold_schema(gold_df)
    gold_df.write.mode("overwrite").partitionBy("ingestion_date").parquet(gold_path)
    
    print("Gold table written successfully!")
#     print(spark.read.parquet(gold_path) \
#     .filter(col("ingestion_date") == "2026-01-23") \
#     .count()
# )
    # Capture audit metadata
    ingestion_date = gold_df.select("ingestion_date").first()["ingestion_date"]
    row_count = gold_df.count()
    min_price = gold_df.agg({"min_price": "min"}).collect()[0][0]
    max_price = gold_df.agg({"max_price": "max"}).collect()[0][0]
    exec_time = datetime.now()

    #Docker logs
    print(f"[AUDIT] ingestion_date={ingestion_date}, row_count={row_count}, min_price={min_price}, max_price={max_price}, executed_at={exec_time}")

    # saving the logs
    audit_df = spark.createDataFrame([
        (ingestion_date, row_count, min_price, max_price, exec_time)
    ], ["ingestion_date", "row_count", "min_price", "max_price", "executed_at"])

    audit_path = f"{config.DATA_LAKE_ROOT}/logs/audit"
    audit_df.coalesce(1).write.mode("append").option("header", True).csv(audit_path)

if __name__ == "__main__":
    run()
