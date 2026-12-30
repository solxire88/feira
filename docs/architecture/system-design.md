# System design

Data platform for the Olist Brazilian e-commerce dataset. The daily batch pipeline has PostgreSQL as the source, BigQuery as the warehouse, dbt as the transform layer and Airflow as the scheduler. Two parts run on your machine beside it: a [replay of the orders as a stream](#order-stream) and a [question assistant](#assistant).

## Data flow

```
PostgreSQL (schema olist)
   │  pipelines/postgres_to_gcs.py   (pandas → Parquet, snappy)
   ▼
GCS  gs://<raw-bucket>/raw/olist/<table>/ingestion_date=YYYY-MM-DD/<table>.parquet
   │  pipelines/load_gcs_to_bq.py    (BigQuery load job, WRITE_TRUNCATE)
   ▼
BigQuery raw_olist ──dbt──▶ stg_olist (views) ──▶ mart_olist (tables)
```

Eight source tables are ingested: `orders`, `customers`, `order_items`, `order_payments`, `order_reviews`, `products`, `sellers`, `product_category_translation`. (`geolocation` exists in the source schema but is not ingested.)

## Stages

### 1. Ingestion — `pipelines/postgres_to_gcs.py`
- Reads each table with psycopg2 + pandas.
- Compares row count against a hard-coded expected value with 2% tolerance.
- Writes snappy Parquet to GCS using a Hive-style `ingestion_date=` partition path.
- Flags: `--table`, `--date`, `--dry-run`.

### 2. Load — `pipelines/load_gcs_to_bq.py`
- One BigQuery load job per table, schema autodetected from Parquet.
- `WRITE_TRUNCATE`: each run replaces the raw table with the chosen partition.
- Fails the run when the loaded row count is below 98% of expected.
- Flags: `--table`, `--date`, `--dry-run`.

### 3. Transform — dbt (`transformation/dbt`)
| Layer | Dataset | Materialization | Models |
|---|---|---|---|
| staging | `stg_olist` | view | 7 |
| intermediate | (none) | ephemeral | 3 |
| core | `mart_olist` | table | 4 dims (incl. `dim_date`), 4 facts |
| serving | `mart_olist` | table | 8 marts |

Staging renames columns, casts types, converts epoch-nanosecond Parquet timestamps to `TIMESTAMP`, and joins the category translation into products. Intermediate models are inlined into downstream SQL. See the [data dictionary](data-dictionary.md).

## Orchestration

Airflow 2.10.3 with `LocalExecutor`, running in Docker Compose. DAGs are thin: each task is a `BashOperator` calling a script or dbt command.

```
olist_master  (0 2 * * *)
  └─ trigger + wait ─▶ olist_ingestion ─▶ olist_load_bq ─▶ olist_dbt
```

| DAG | Schedule | Tasks |
|---|---|---|
| `olist_master` | daily 02:00 | three `TriggerDagRunOperator`s with `wait_for_completion` |
| `olist_ingestion` | none | check Postgres, check GCS, run ingestion, validate files exist |
| `olist_load_bq` | none | run load, validate tables have rows |
| `olist_dbt` | none | deps, run+test staging, run+test marts, docs generate |

Defaults: 2 retries, 5 min delay, 2 h execution timeout. Child DAGs can be triggered by hand for partial re-runs.

## Order stream

Runs on your machine, not in Google Cloud. It replays the historical orders; it is not a live source.

```
Olist CSVs
   │  streaming/replay.py          (events in time order, faster than real time)
   ▼
Kafka topic olist.order-events.v1  (3 partitions, key = order_id)
   │  streaming/spark/job.py       (two queries, one batch every 5 seconds)
   ▼
Delta tables order_events, daily_sales   (data/stream/)
   ├──▶ streaming/live.py                (Streamlit page)
   └──▶ pipelines/load_stream_to_duckdb.py ──▶ DuckDB raw_stream ──dbt──▶ checks against mart_olist
```

- **Events:** `purchased`, `approved`, `shipped`, `delivered`, `canceled`. The source has no cancellation time, so the replay sets one an hour after the order's last known step. Late, duplicate and broken messages are mixed in.
- **`order_events`:** every message, including broken ones (`is_valid = false`) and duplicates.
- **`daily_sales`:** totals per day and state. Duplicates are removed by `event_id`. A day is written once, when an event more than 3 days past its end has arrived. Events older than that watermark may be left out.
- **Restarts:** each query keeps a checkpoint in `data/stream/checkpoints/` and continues from it.
- **End of a replay:** an end marker moves the watermark so the last days close. It is sent only after Spark has read the whole topic.

Design reasons are in [ADR-007](../decisions/ADR-007-order-replay-stream.md); how to run it is in [streaming/README.md](../../streaming/README.md).

## Assistant

`assistant/` turns a question into one SQL query over `mart_olist`, in `data/olist.duckdb` (default) or in BigQuery (`--backend bigquery`), then answers from the result. It has a command line (`make ask`) and a Streamlit page (`make ask-ui`). Only a single `SELECT` over `mart_olist` is accepted, and it runs in a separate process on a read-only connection with limits on time, memory and rows. The model is a local Ollama model by default; `ASSISTANT_MODEL` picks another. It does not read BigQuery or the stream tables.

## Environments

| Service | Host port | Purpose |
|---|---|---|
| `olist-postgres` | 5433 | source data |
| `airflow-postgres` | 5434 | Airflow metadata |
| `airflow-webserver` | 8080 | UI |
| `airflow-scheduler` | – | scheduling |

The stream has its own Compose file, `streaming/docker-compose.yml`. Both ports listen on this machine only.

| Service | Host port | Memory limit | Purpose |
|---|---|---|---|
| `kafka` | 9092 | 768 MB | event topic |
| `spark` | 4040 | 2.5 GB | streaming job and its web page |

Scripts mount at `/opt/airflow/scripts`, dbt at `/opt/airflow/dbt`.

## Security model

- GCP access uses three service accounts: pipeline (writes GCS + `raw_olist`), dbt (reads raw, writes stg/int/mart), metabase (reads `mart_olist`).
- Terraform authenticates by impersonating the pipeline service account, so no key is needed for infra changes.
- Key files and `.env` are gitignored.

## Known limits
- Full-table reload every run; no incremental ingestion.
- Raw load keeps only the latest partition in BigQuery; history lives in GCS.
- `geolocation` is not ingested; review comments are not in the marts.
- See [roadmap](../roadmap.md).
