import subprocess
import sys
from datetime import date

PIPELINE_NAME = "crypto_prices_daily"

STEPS = [
    "spark/bronze_to_silver/crypto_prices.py",
    "spark/silver_to_gold/crypto_prices_daily.py",
    "spark/gold_validation/gold_prices_validation.py",
    "spark/gold_to_warehouse/crypto_prices_bigquery.py",
]

def run_step(script, run_date):
    print(f"\n[PIPELINE] Running {script} for {run_date}")
    result = subprocess.run(
        ["spark-submit", script, run_date],
        capture_output=True,
        text=True
    )
    if result.returncode != 0:
        print(f"[ERROR] {script} failed:\n{result.stderr}")
        raise RuntimeError(f"Step failed: {script}")
    else:
        print(f"[SUCCESS] {script} completed successfully")

def run():
    run_date = sys.argv[1] if len(sys.argv) > 1 else date.today().isoformat()
    print(f"[PIPELINE] Starting {PIPELINE_NAME} for {run_date}")

    for step in STEPS:
        run_step(step, run_date)

    print(f"[PIPELINE] {PIPELINE_NAME} completed successfully")

if __name__ == "__main__":
    run()
