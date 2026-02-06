# Crypto Prices Analytics Pipeline (Bronze → Silver → Gold)

End-to-end data engineering pipeline for ingesting, transforming, validating, and publishing daily cryptocurrency price analytics using **Apache Spark**, **Docker**, and **BigQuery**.

The project follows modern **lakehouse design principles** (Bronze / Silver / Gold), emphasizes **data quality**, **idempotency**, and **automation** and is designed to be **production-ready**.

---

## 🏗️ Architecture Overview
```text
Binance API (batch pull)
↓
Bronze Layer (raw events)
↓
Silver Layer (cleaned, typed)
↓
Gold Layer (daily aggregates)
↓
BigQuery (analytics / BI)
```


- **Batch-oriented design** (daily runs)
- Deterministic, reproducible outputs
- Fully containerized execution
- Automated via cron inside Docker

---

## 📦 Tech Stack

- **Apache Spark 3.5** (PySpark)
- **Docker & Docker Compose**
- **Google BigQuery**
- **Python**
- **Parquet**
- **Cron (automation)**
- **Git**

---

## 🧱 Data Layers

### 🥉 Bronze — Raw Events
- Source: Binance price API
- Append-only raw price events
- Minimal transformation
- Stored as Parquet

**Key columns**
event_id
symbol
price
event_time
ingestion_time
source


---

### 🥈 Silver — Cleaned & Normalized
- Type casting
- Deduplication
- Schema enforcement
- Ready for analytics

**Guarantees**
- One event = one row
- No null critical fields
- Correct numeric types

---

### 🥇 Gold — Daily Aggregates
Aggregated per `symbol` and `ingestion_date`.

**Schema**
symbol STRING
avg_price FLOAT
min_price FLOAT
max_price FLOAT
last_price FLOAT
event_count INT
ingestion_date DATE


---

## ✅ Data Quality & Validation

Gold layer is protected by **explicit validation checks**:

- Uniqueness (`symbol + ingestion_date`)
- Price sanity (no negatives)
- Aggregation consistency (`min ≤ avg ≤ max`)
- Event count validity
- Schema lock enforcement

Pipeline **fails fast** if any check breaks.

---

## 📤 Warehouse Load (BigQuery)

- Gold data is written to BigQuery
- Uses Spark BigQuery connector
- Supports overwrite for idempotent daily runs
- Includes **pipeline audit logging**

### Audit Metadata Captured
- Pipeline name
- Run date
- Execution timestamp
- Row count
- Min / max prices
- Run status (SUCCESS / FAILED)

---

## 🤖 Automation

The entire pipeline is automated via a **single orchestrator script**:

```text
Bronze → Silver → Gold → Validation → Warehouse
```
- Executed using spark-submit

- Scheduled via cron inside Docker

- One command runs the full pipeline end-to-end

---

## 🐳 Dockerized Execution

Everything runs inside Docker:

- Spark runtime

- Python dependencies

- GCS & BigQuery connectors

- Cron scheduler

Start the pipeline:
```bash
docker compose up -d
```

---

## 📊 Dashboards (Optional)

Gold tables are optimized for BI tools such as:

- Metabase

- Looker Studio

- Superset

Dashboards can be built directly on:
```text
analytics_gold.crypto_prices_daily
```

---

## ❗PS

Kafka was initially used in this project, but was later excluded to keep it batch-oriented since:
- Analytics are daily
  
- No low-latency or streaming requirement

- Kafka would add operational complexity without business value

---

## 📁 Project Structure

---

## 🚀 Key Engineering Principles Demonstrated

- Lakehouse architecture

- Idempotent batch processing

- Schema contracts

- Data quality enforcement

- Containerized analytics

- Production-ready orchestration

---

## 📌 Future Extensions

Add Kafka for real-time ingestion

Introduce Spark Structured Streaming

Add CI checks for schema contracts

Extend audit logging & alerting

Partitioned BigQuery tables
