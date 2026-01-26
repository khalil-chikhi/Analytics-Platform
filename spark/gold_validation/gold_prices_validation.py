from pyspark.sql import SparkSession
from pyspark.sql.functions import col

GOLD_PATH = "./data_lake/gold/crypto/prices_daily/*/" 

def validate_gold(df):
    errors = []

    # Uniqueness
    dup_count = df.groupBy("symbol", "ingestion_date").count().filter(col("count") > 1).count()
    if dup_count > 0:
        errors.append(f"Uniqueness check failed: {dup_count} duplicate rows")

    # Price sanity
    neg_prices = df.filter(
        (col("avg_price") < 0) |
        (col("min_price") < 0) |
        (col("max_price") < 0) |
        (col("last_price") < 0)
    ).count()
    if neg_prices > 0:
        errors.append(f"Price sanity check failed: {neg_prices} negative prices")

    # Aggregation consistency
    inconsistent_agg = df.filter(
        (col("min_price") > col("avg_price")) | (col("avg_price") > col("max_price"))
    ).count()
    if inconsistent_agg > 0:
        errors.append(f"Aggregation consistency check failed: {inconsistent_agg} rows")

    # Event count validity
    invalid_event_count = df.filter(col("event_count") <= 0).count()
    if invalid_event_count > 0:
        errors.append(f"Event count check failed: {invalid_event_count} rows with non-positive event_count")

    # Null critical fields
    nulls = df.filter(
        col("symbol").isNull() |
        col("ingestion_date").isNull() |
        col("last_price").isNull() |
        col("event_count").isNull()
    ).count()
    if nulls > 0:
        errors.append(f"Null check failed: {nulls} rows with null critical fields")

    if errors:
        for e in errors:
            print("ERROR:", e)
        raise ValueError("Gold validation failed.")

    print("Gold validation passed.")

def run():
    spark = SparkSession.builder.appName("GoldValidationCrypto").getOrCreate()
    df = spark.read.parquet(GOLD_PATH)
    print("Schema:")
    df.printSchema()
    print("Sample rows:")
    df.show(5, truncate=False)
    validate_gold(df)

if __name__ == "__main__":
    run()
