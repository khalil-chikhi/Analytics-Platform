import sys
from datetime import datetime, date
from google.cloud import bigquery
from pyspark.sql import SparkSession
from pyspark.sql.functions import min as spark_min, max as spark_max, count as spark_count, lit

from scripts.config import config


PIPELINE_NAME = "crypto_prices_daily"
MAIN_TABLE = "analytics-platform-485613.analytics_gold.crypto_prices_daily"
AUDIT_TABLE = "analytics-platform-485613.analytics_gold.pipeline_audit"

EXPECTED_COLUMNS = [
    "symbol",
    "avg_price",
    "min_price",
    "max_price",
    "last_price",
    "event_count",
    "ingestion_date",
]

def log_audit(client, pipeline, run_date, execution_ts, row_count, min_price, max_price, status, error_message=None):
    audit_row = [{
        "pipeline": pipeline,
        "run_date": run_date,
        "execution_ts": execution_ts,
        "row_count": row_count,
        "min_price": min_price,
        "max_price": max_price,
        "status": status,
        "error_message": error_message,
    }]
    client.load_table_from_json(audit_row, AUDIT_TABLE).result()
    print(f"[AUDIT] Logged pipeline run: status={status}")

def run(run_date: str):
    execution_ts = datetime.now().isoformat()
    gold_path = f"{config.DATA_LAKE_ROOT}/gold/crypto/prices_daily/ingestion_date={run_date}/"

    print(f"[INFO] Starting Gold → BigQuery load for run_date={run_date}")
    print(f"[INFO] Reading from {gold_path}")

    spark = SparkSession.builder.appName("GoldToBigQuery").getOrCreate()
    df = spark.read.parquet(gold_path)

    if "ingestion_date" not in df.columns:
        df = df.withColumn("ingestion_date", lit(run_date).cast("date"))

    missing_cols = set(EXPECTED_COLUMNS) - set(df.columns)
    if missing_cols:
        raise ValueError(f"Missing required columns: {missing_cols}")

    
    stats = df.agg(
        spark_count("*").alias("row_count"),
        spark_min("min_price").alias("min_price"),
        spark_max("max_price").alias("max_price")
    ).collect()[0]

    row_count = stats["row_count"]
    min_price = stats["min_price"]
    max_price = stats["max_price"]

    print(f"[META] row_count={row_count}, min_price={min_price}, max_price={max_price}")

    client = bigquery.Client(project=config.BQ_PROJECT)

    try:
        df.write \
            .format("bigquery") \
            .option("table", MAIN_TABLE) \
            .option("writeMethod", "direct") \
            .mode("overwrite") \
            .save()

        print("[SUCCESS] Gold data loaded into BigQuery successfully")
        
        log_audit(
            client=client,
            pipeline=PIPELINE_NAME,
            run_date=run_date,
            execution_ts=execution_ts,
            row_count=row_count,
            min_price=min_price,
            max_price=max_price,
            status="SUCCESS",
        )

    except Exception as e:
        log_audit(
            client=client,
            pipeline=PIPELINE_NAME,
            run_date=run_date,
            execution_ts=execution_ts,
            row_count=row_count,
            min_price=min_price,
            max_price=max_price,
            status="FAILED",
            error_message=str(e),
        )
        raise

if __name__ == "__main__":
    run_date = sys.argv[1] if len(sys.argv) > 1 else date.today().isoformat()
    run(run_date)
