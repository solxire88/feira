"""Copy the stream's Delta tables into the local DuckDB file, so dbt can check them.

Usage: python pipelines/load_stream_to_duckdb.py [--stream-dir DIR] [--db FILE]

DuckDB reads the Parquet files that the Delta log lists as current. Times are stored
in UTC without a zone, like the batch tables. Every run replaces the tables.
"""

import argparse
import json
import sys
from pathlib import Path

import duckdb
from deltalake import DeltaTable
from deltalake.exceptions import TableNotFoundError

ROOT = Path(__file__).resolve().parents[1]

TABLES = {
    "order_events": {
        "raw": "varchar", "schema_version": "integer", "event_id": "varchar",
        "event_type": "varchar", "event_time": "timestamp", "sent_at": "timestamp",
        "order_id": "varchar", "customer_state": "varchar", "item_count": "integer",
        "order_value": "decimal(12,2)", "estimated_delivery_at": "timestamp",
        "kafka_topic": "varchar", "kafka_partition": "integer", "kafka_offset": "bigint",
        "kafka_timestamp": "timestamp", "is_valid": "boolean",
    },
    "daily_sales": {
        "sales_date": "date", "customer_state": "varchar", "orders_placed": "bigint",
        "order_value": "decimal(14,2)", "orders_delivered": "bigint",
        "orders_canceled": "bigint",
    },
}


def current_files(table_dir) -> list:
    try:
        return DeltaTable(str(table_dir)).file_uris()
    except TableNotFoundError:
        raise FileNotFoundError(
            f"No table in {table_dir}. Run `make stream-up` and `make stream-replay` first."
        ) from None


def load(stream_dir, db_path) -> dict:
    """Load both tables and the replayed range. Return the row counts."""
    stream_dir, db_path = Path(stream_dir), Path(db_path)
    files = {table: current_files(stream_dir / table) for table in TABLES}
    run_file = stream_dir / "replay.json"
    run = json.loads(run_file.read_text()) if run_file.is_file() else {}

    db_path.parent.mkdir(parents=True, exist_ok=True)
    counts = {}
    with duckdb.connect(str(db_path)) as con:
        # casting a time with a zone to one without must give UTC on every machine
        con.execute("set timezone = 'UTC'")
        con.execute("create schema if not exists raw_stream")
        for table, columns in TABLES.items():
            if files[table]:
                select = ", ".join(f"cast({c} as {t}) as {c}" for c, t in columns.items())
                con.execute(
                    f"create or replace table raw_stream.{table} as "
                    f"select {select} from read_parquet(?)", [files[table]])
            else:
                definition = ", ".join(f"{c} {t}" for c, t in columns.items())
                con.execute(f"create or replace table raw_stream.{table} ({definition})")
            counts[table] = con.execute(f"select count(*) from raw_stream.{table}").fetchone()[0]
        con.execute(
            "create or replace table raw_stream.replay as select "
            "cast(? as timestamp) as range_start, cast(? as timestamp) as range_end",
            [run.get("from"), run.get("to")])
    return counts


def main():
    parser = argparse.ArgumentParser(description="Load the stream tables into DuckDB")
    parser.add_argument("--stream-dir", default=ROOT / "data" / "stream")
    parser.add_argument("--db", default=ROOT / "data" / "olist.duckdb")
    args = parser.parse_args()

    try:
        counts = load(args.stream_dir, args.db)
    except FileNotFoundError as error:
        sys.exit(str(error))
    except duckdb.IOException as error:
        sys.exit(f"Cannot open {args.db}. Close the assistant page (make ask-ui) and try "
                 f"again.\n{error}")

    for table, count in counts.items():
        print(f"raw_stream.{table:14s} {count:>9,} rows")


if __name__ == "__main__":
    main()
