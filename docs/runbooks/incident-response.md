# Incident response

Triage by symptom.

| Symptom | Likely cause | Action |
|---|---|---|
| `check_postgres_connection` fails | Source container down, wrong host/port/credentials | `docker compose ps`; check `POSTGRES_*` in `.env`; inside Docker the host is the service name, outside use port 5433 |
| `check_gcs_connection` fails | Missing or wrong key, bucket name mismatch | Verify `GOOGLE_APPLICATION_CREDENTIALS` path in container and `GCS_BUCKET_RAW` |
| Ingestion: row count mismatch | Source partly loaded | Reload CSVs into Postgres, compare with `EXPECTED_ROWS` |
| `validate_gcs_files` lists missing files | Ingestion wrote a different date | Re-run ingestion with the same `--date` |
| Load: `403` or access denied | Service account lacks role | Re-apply Terraform IAM; check account used |
| Load: row count below 98% | Partial or wrong partition | Verify the partition in GCS, rerun load |
| `validate_bq_tables` fails | Empty raw table | Re-run load for that table |
| dbt: dataset not found | Terraform not applied | Apply infra, confirm datasets exist |
| dbt: timestamp values look like 1970 | Staging conversion bypassed | Check epoch conversion in the staging model |
| Duplicate keys in staging tests | Raw table loaded twice or source duplicates | Confirm `WRITE_TRUNCATE` ran; inspect source |
| `make stream-up`: not enough free memory | Other services use it | Stop Airflow, Metabase or Ollama |
| Replay: topic already holds a replay | A second run without a reset | `make stream-reset`, `make stream-up` |
| `stream-check`: cannot open the DuckDB file | The assistant page has it open | Close `make ask-ui` |
| `stream-check` fails on daily totals only | Last days still open, or events too late for the watermark | Wait a few seconds or run `make stream-finish`, then check again |
| Spark stops after containers were removed | Checkpoints no longer match the topic | `make stream-reset`, then replay |

## Escalation checklist
1. Capture the failing task log and run date.
2. Note the last successful run.
3. Check whether the failure is in source, GCS, raw load or dbt.
4. Follow [pipeline recovery](pipeline-recovery.md).
