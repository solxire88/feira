# Roadmap

## Built
- PostgreSQL → GCS → BigQuery batch pipeline
- Airflow master and child DAGs, daily schedule
- dbt: 7 staging, 3 intermediate, 8 core, 8 serving models, schema and singular tests, macros
- Terraform for buckets, datasets, IAM, plus `ops/` scripts for GCP setup and environment checks
- Docker Compose local environment
- Python and DAG tests, GitHub Actions CI
- Seven Metabase dashboards on the BigQuery marts, built from code, including a review mart (score by category, delivery against score)
- Text-to-SQL assistant over the local DuckDB build or the BigQuery marts, on the command line and as a Streamlit page
- Order replay as a stream on your machine: Kafka, Spark Structured Streaming, Delta Lake, a live page and dbt checks against the batch marts
- Docs, ADRs, runbooks, MIT license

## Next
| Item | Why |
|---|---|
| Run end to end on a live GCP project and capture screenshots | Proof for the README; not done yet |
| Run the order replay on the full Olist files in the Compose containers | The full files have only been replayed with Kafka and Spark running directly on the machine |
| Use or remove `int_olist` and the processed bucket | Provisioned, unused |
| Fix `dim_customer` grain (one row per `customer_unique_id`) | Currently one row per `customer_id` |

## Later
- Incremental loads for a growing source
- Late rate by distance (needs geolocation), review text topics, late-rate alerts, targets as goal lines
- Terraform state in a GCS backend
- Alerting on DAG failure
