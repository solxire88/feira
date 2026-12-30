# ADR-007: Replay the orders through Kafka, Spark and Delta Lake

Status: accepted

## Context
The pipeline is a daily batch over a static dataset. We want to show how the same data behaves as a stream: events arriving late, twice or broken, and results that can be checked against the batch marts. The dataset is small; it does not need Kafka or Spark for its size.

## Decision
- A Python simulator replays the historical orders into one Kafka topic, keyed by `order_id`.
- Spark Structured Streaming runs two queries: one stores every message, one totals daily sales with a 3-day watermark and removes duplicates by `event_id`.
- Both write Delta tables to local folders.
- dbt on DuckDB compares the stream with the batch marts.
- Everything runs on one machine in Docker, apart from the GCP pipeline.

## Consequences
- The stream can be checked order by order and day by day against the batch results.
- Events older than the watermark may be missing from `daily_sales`. They stay in `order_events`.
- An end marker is needed to close the last days of a replay, sent only once Spark has read the topic.
- A second replay starts from an empty topic and empty tables (`make stream-reset`).
- One Kafka node without replication: this is not a production setup.
