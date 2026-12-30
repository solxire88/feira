# Order replay

Replays the historical Olist orders into Kafka as a stream. Spark Structured Streaming writes Delta tables, a Streamlit page shows them, and dbt checks them against the batch marts. Everything runs on your machine.

## Run it

You need Docker with Compose, about 4.5 GB of free memory, the Olist CSVs in `data/raw_csv/` and the DuckDB build ([Getting started](../README.md#getting-started)). From the repository root:

```bash
make stream-install     # Python packages, in the same virtual environment
make stream-up          # Kafka and Spark
make stream-live        # live page, in a second terminal
make stream-replay      # all orders at one day per second, about 13 minutes
make stream-check       # stream against batch marts
make stream-down        # stop, keep the data
```

A short run, the week of Black Friday 2017 in about three minutes:

```bash
make stream-replay ARGS="--from 2017-11-20 --to 2017-11-27 --speed 3600"
```

Each replay needs an empty topic: run `make stream-reset` and `make stream-up` first.

## Replay options

Pass them in `ARGS`.

| Option | Default | Meaning |
|---|---|---|
| `--speed` | 86400 | event seconds per real second; 0 does not pause |
| `--from`, `--to` | all | event time range; `--to` is not included |
| `--late` | 0.10 | share delayed up to 24 hours |
| `--duplicates` | 0.01 | share sent twice |
| `--bad` | 0.0005 | share of broken messages |
| `--very-late` | 0 | share delayed 5 to 10 days, more than the watermark allows |
| `--seed` | 42 | same seed, same disturbances |

## Files

| Path | What it does |
|---|---|
| `events.py` | builds the events and disturbs them |
| `replay.py` | sends them to Kafka and then the end marker |
| `progress.py` | what Spark reports after each batch |
| `spark/` | the streaming job, schema, transforms and image |
| `live.py` | the live page |
| `docker-compose.yml` | Kafka on port 9092, Spark's web page on port 4040 |

## What to expect

- `order_events` keeps every message. `daily_sales` removes duplicates and waits 3 days of event time before it closes a day; anything later may be left out of it.
- With `--very-late`, the daily check can fail while the order check passes.
- The source has no cancellation time; the replay sets one an hour after the order's last known step.
- A day and state with only approved or shipped events gets no row in `daily_sales`.
- The full Olist files have been replayed with Kafka and Spark running directly on the machine, not in these containers: 397,537 messages in about 13 minutes, and both checks passed. Figures are in [testing and quality](../docs/guides/testing-and-quality.md).

Recovery steps are in the [pipeline recovery runbook](../docs/runbooks/pipeline-recovery.md#order-stream). The design is in [ADR-007](../docs/decisions/ADR-007-order-replay-stream.md).
