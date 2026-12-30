# Pipeline recovery

All stages are idempotent for a given date. Re-running is safe.

## Which stage failed?
Open the `olist_master` run in the Airflow UI. The failed trigger task names the child DAG; open its run for task logs.

## Re-run one stage
Trigger the child DAG from the UI (`olist_ingestion`, `olist_load_bq` or `olist_dbt`), or clear the failed task.

## Re-run by hand
```bash
python pipelines/postgres_to_gcs.py --date YYYY-MM-DD [--table orders]
python pipelines/load_gcs_to_bq.py  --date YYYY-MM-DD [--table orders]
cd transformation/dbt && dbt run --select <model>+ && dbt test --select <model>+
```

## Rebuild raw from history
GCS keeps every partition. To restore a past day, run the load script with that `--date`. The raw table is truncated and replaced.

## Rebuild marts only
```bash
dbt run --select marts
```
Marts are full tables; staging views need no rebuild.

## After recovery
1. Row counts in `raw_olist` match expected.
2. `dbt test` passes.
3. `mart_sales_summary` has the expected months.

## Order stream

| Situation | Do |
|---|---|
| Spark stopped during a replay | `make stream-up`. It continues from its checkpoints |
| The replay gave up waiting for Spark | Get Spark running, then `make stream-finish` to close the last days |
| The replay was stopped with Ctrl-C | `make stream-reset`, `make stream-up`, then replay again |
| Start another replay | `make stream-reset`, `make stream-up` |

`make stream-down` stops the containers and keeps them, with the topic. `make stream-reset` removes them and moves `data/stream` to `data/stream.old-*`; delete old folders yourself.
