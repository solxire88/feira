# Testing and quality

## Automated in CI (`.github/workflows/ci.yml`)

| Job | What it checks |
|---|---|
| `python` | `ruff` lint and `pytest tests` |
| `dags` | Installs Airflow 2.10.3 and runs `orchestration/airflow/tests`: every DAG imports, schedules and task order are right |
| `dbt` | `dbt deps` and `dbt parse`, with the stream models off and on, so refs, sources, macros and YAML all resolve |
| `streaming` | Installs Java 17 and `requirements/streaming.txt`, then runs `tests/test_stream_*.py` |
| `terraform` | `terraform fmt -check` and `terraform validate` |

Run locally: `make lint`, `make test`, `make dbt-parse`.

## Python tests (`tests/`)
- `test_stream_*.py`: the order replay (events, pacing and end marker, Spark transforms, loader, live page). Skipped when their packages are not installed, so the `streaming` job runs them.
- `test_assistant_*.py`: the text-to-SQL assistant (SQL guard, tools, agent, command line, browser page, evaluation) with a scripted model, so no LLM is needed. Skipped when its packages are not installed.
- `test_metabase_dashboard.py`: cards fit the grid, each query reads one existing mart, filters are declared and used.
- `test_load_csv_to_duckdb.py`: the local DuckDB load (column types, leading zeros, missing files).
- `test_table_lists.py`: the table list and expected row counts match between the two scripts, the SQL schema and the dbt sources.
- `test_postgres_to_gcs.py`: row-count tolerance (±2%), Parquet round trip, dry run does not touch GCS. Skipped when Google libraries are not installed.

## Runtime checks

| Check | Where | Behaviour |
|---|---|---|
| Source row count | `postgres_to_gcs.py` | ±2% of expected, else fail |
| Load row count | `load_gcs_to_bq.py` | ≥ 98% of expected, else exit 1 |
| GCS file presence | `olist_ingestion` task `validate_gcs_files` | all 8 files exist for the date |
| BQ non-empty | `olist_load_bq` task `validate_bq_tables` | fails on zero rows |
| Connectivity | `pipelines/check_connections.py --check postgres\|gcs` | retries 3×, used by DAG pre-checks |

## dbt tests
- Staging: `unique` / `not_null` on keys, `accepted_values` on order status and review score.
- Core: `unique` / `not_null` on keys, `relationships` from `fact_order_items`, `fact_payments` and `fact_reviews` to their parents.
- Serving: `accepted_values` on segments, seller status, payment type and order flags; `unique` / `not_null` on keys; `relationships` from items and payments to `mart_orders`.
- Singular tests in `transformation/dbt/tests`:
  - `assert_revenue_consistency`: order value equals price plus freight, and order totals equal the sum of their items.
  - `assert_orders_count_matches_raw`: order fact count equals raw order count.
  - `assert_payments_not_negative`.
  - `assert_dashboard_marts_reconcile`: the dashboard marts agree with the core facts and with each other.

Run: `make dbt-test`.

## Stream checks
`make stream-check` loads the stream tables into DuckDB and compares them with the batch marts. Run it after `make local-build` and a finished replay.

| Test | Compares |
|---|---|
| `assert_stream_orders_match_batch` | each order's state, event timestamps, value and cancellation with `fact_orders` |
| `assert_stream_daily_matches_batch` | per day and state: orders placed, delivered and canceled, and order value |

Both fail on an empty stream. CI does not start Kafka or the containers.

The full replay has been run on the full Olist files at the default speed, with Kafka 4.3.2 and Spark 4.2.1 installed directly on one laptop, not in the Compose containers. It sent 397,537 messages for 393,481 events (39,153 late, 3,863 duplicates, 193 broken) in about 13 minutes. Spark dropped no row, and the streaming dbt build passed (2 models, 7 tests) with 99,441 orders.

## Google Cloud code, tried without billing
Run by hand on one laptop, not part of CI.

| Part | How it was run |
|---|---|
| `olist_ingestion` (4 tasks) | `airflow tasks test`, from a local Postgres with the full files into a [local Cloud Storage emulator](https://github.com/fsouza/fake-gcs-server) |
| `load_postgres_to_bq.py` | BigQuery sandbox, 8 tables into a test dataset |
| `load_gcs_to_bq.py` | BigQuery sandbox. BigQuery cannot read the emulator, so a test wrapper fetched each file and uploaded it with the same job settings |
| `validate_bq_tables`, `olist_dbt` (6 tasks) | `airflow tasks test` against the sandbox, in test datasets. dbt used the `sandbox` target (your own sign-in) |
| `olist_master` | only the date it passes to the other DAGs was rendered |
| Terraform | `fmt` and `validate` only |
| Assistant on BigQuery | real sandbox queries, limits and refusals, with scripted replies in place of a model |

Never run: a real Cloud Storage bucket, a load from `gs://`, `terraform plan` or `apply`, Airflow in Docker Compose against Google Cloud, and the service account keys for Airflow and dbt.

## Not covered
- No run against a live GCP project in CI (needs credentials).
- No data-quality framework beyond dbt tests.
- `dim_customer` is unique on `customer_id`, not on `customer_key` (`customer_unique_id`). `mart_customer_intelligence` is unique on `customer_key`.
- Expected row counts are hard-coded to the static Olist dataset.
