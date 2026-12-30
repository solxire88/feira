import json
from datetime import datetime, timezone
from decimal import Decimal

import duckdb
import pytest

pytest.importorskip("deltalake")
pa = pytest.importorskip("pyarrow")

from deltalake import write_deltalake  # noqa: E402

import load_stream_to_duckdb as loader  # noqa: E402

UTC_TIME = pa.timestamp("us", tz="UTC")


def _events(order_id):
    at = datetime(2017, 11, 24, 1, 0, tzinfo=timezone.utc)
    return pa.table({
        "raw": ["{}"], "schema_version": pa.array([1], pa.int32()),
        "event_id": [f"{order_id}:purchased"], "event_type": ["purchased"],
        "event_time": pa.array([at], UTC_TIME), "sent_at": pa.array([at], UTC_TIME),
        "order_id": [order_id], "customer_state": ["SP"],
        "item_count": pa.array([1], pa.int32()),
        "order_value": pa.array([Decimal("10.50")], pa.decimal128(12, 2)),
        "estimated_delivery_at": pa.array([None], UTC_TIME),
        "kafka_topic": ["t"], "kafka_partition": pa.array([0], pa.int32()),
        "kafka_offset": pa.array([0], pa.int64()), "kafka_timestamp": pa.array([at], UTC_TIME),
        "is_valid": [True],
    })


@pytest.fixture
def stream_dir(tmp_path):
    folder = tmp_path / "stream"
    write_deltalake(str(folder / "order_events"), _events("o1"))
    # no day is final yet, so the table has a schema and no rows
    write_deltalake(str(folder / "daily_sales"), pa.table({
        "sales_date": pa.array([], pa.date32()), "customer_state": pa.array([], pa.string())}))
    return folder


def _query(db, sql):
    with duckdb.connect(str(db)) as con:
        return con.execute(sql).fetchall()


def test_times_are_kept_in_utc_on_any_machine(stream_dir, tmp_path, monkeypatch):
    monkeypatch.setenv("TZ", "America/Sao_Paulo")
    db = tmp_path / "w.duckdb"
    assert loader.load(stream_dir, db) == {"order_events": 1, "daily_sales": 0}
    assert _query(db, "select event_time, cast(event_time as date), order_value, "
                      "typeof(event_time) from raw_stream.order_events") == [
        (datetime(2017, 11, 24, 1, 0), datetime(2017, 11, 24).date(), Decimal("10.50"),
         "TIMESTAMP")]


def test_a_second_run_replaces_the_tables(stream_dir, tmp_path):
    db = tmp_path / "w.duckdb"
    loader.load(stream_dir, db)
    write_deltalake(str(stream_dir / "order_events"), _events("o2"), mode="append")
    assert loader.load(stream_dir, db)["order_events"] == 2


def test_the_replayed_range_is_loaded(stream_dir, tmp_path):
    db = tmp_path / "w.duckdb"
    loader.load(stream_dir, db)
    assert _query(db, "select * from raw_stream.replay") == [(None, None)]
    (stream_dir / "replay.json").write_text(json.dumps({"from": "2017-11-20T00:00:00", "to": None}))
    loader.load(stream_dir, db)
    assert _query(db, "select * from raw_stream.replay") == [(datetime(2017, 11, 20), None)]


def test_no_stream_tables_says_what_to_run(tmp_path):
    with pytest.raises(FileNotFoundError, match="make stream-replay"):
        loader.load(tmp_path, tmp_path / "w.duckdb")
