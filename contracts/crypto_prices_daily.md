# Gold Table: crypto_prices_daily

## Table Grain

- 1 row per `symbol` per `ingestion_date`

## Columns

| Column         | Type    | Description                     | Allowed Nulls |
| -------------- | ------- | ------------------------------- | ------------- |
| symbol         | STRING  | Crypto symbol                   | No            |
| avg_price      | FLOAT64 | Daily average price             | Yes           |
| min_price      | FLOAT64 | Daily minimum price             | Yes           |
| max_price      | FLOAT64 | Daily maximum price             | Yes           |
| last_price     | FLOAT64 | Last observed price for the day | Yes           |
| event_count    | INT64   | Number of events aggregated     | No            |
| ingestion_date | DATE    | Date of aggregation             | No            |

## Update Frequency

- Daily (once per ingestion_date)

## SLA

- Gold table should be ready within 2 hours of market close

## Validation Rules

- Uniqueness: 1 row per symbol per ingestion_date
- Price sanity: no negative prices
- Aggregation consistency: min ≤ avg ≤ max
- Event count > 0
- Null critical fields: symbol, ingestion_date, last_price, event_count
