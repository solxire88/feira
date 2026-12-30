"""Needs Java 17 or newer and requirements/streaming.txt."""
import json
import os
import sys
from datetime import datetime
from decimal import Decimal

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402

from streaming.events import to_json  # noqa: E402
from streaming.spark import transforms  # noqa: E402

KAFKA_COLUMNS = ("value binary, topic string, partition int, offset long, "
                 "timestamp timestamp")


@pytest.fixture(scope="session")
def spark():
    # workers must be the same Python as the tests
    os.environ["PYSPARK_PYTHON"] = sys.executable
    session = (SparkSession.builder.master("local[2]")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "4")
               .config("spark.ui.enabled", "false")
               .getOrCreate())
    yield session
    session.stop()


def event(order_id, kind, at, state="SP", value=None):
    body = {"event_id": f"{order_id}:{kind}", "event_type": kind, "event_time": at,
            "order_id": order_id, "customer_state": state}
    if value is not None:
        body.update(item_count=1, order_value=value)
    return to_json(body, datetime(2026, 1, 1))


def _kafka_rows(spark, values):
    rows = [(bytearray(v, "utf-8"), "t", 0, i, datetime(2026, 1, 1))
            for i, v in enumerate(values)]
    return spark.createDataFrame(rows, KAFKA_COLUMNS)


def test_a_good_message_is_parsed_in_utc(spark):
    value = event("o1", "purchased", datetime(2017, 11, 24, 23, 30), value="158.90")
    parsed = transforms.parse_events(_kafka_rows(spark, [value]))
    row = parsed.selectExpr("*", "cast(event_time as string) as text").collect()[0]
    assert row.is_valid
    assert row.text == "2017-11-24 23:30:00"
    assert row.order_value == Decimal("158.90")
    assert row.event_id == "o1:purchased"
    assert row.kafka_offset == 0
    assert row.raw == value


@pytest.mark.parametrize("value", [
    '{"order_id": "o1", ',
    "not json",
    json.dumps({"schema_version": 2}),
    json.dumps({"schema_version": 1, "event_id": "a", "event_type": "refunded",
                "order_id": "a", "event_time": "2017-01-01T00:00:00Z"}),
    json.dumps({"schema_version": 1, "event_id": "a", "event_type": "approved",
                "order_id": "a", "event_time": "yesterday"}),
])
def test_a_bad_message_is_kept_and_marked(spark, value):
    rows = transforms.parse_events(_kafka_rows(spark, [value])).collect()
    assert len(rows) == 1
    assert rows[0].is_valid is False
    assert rows[0].raw == value


def _run(spark, folder, batches):
    """Run the daily sales query over the batches, one micro-batch per batch.

    Every call starts the query again from its checkpoint, like a restart.
    """
    source = folder / "in"
    source.mkdir(exist_ok=True)
    first = len(list(source.iterdir()))
    for number, values in enumerate(batches, start=first):
        (source / f"{number:03d}.txt").write_text("\n".join(values) + "\n")
        os.utime(source / f"{number:03d}.txt", (number + 1, number + 1))  # read in this order
    kafka = (spark.readStream.schema("value string").option("maxFilesPerTrigger", 1)
             .text(str(source))
             .selectExpr("cast(value as binary) as value", "'t' as topic", "0 as partition",
                         "0L as offset", "current_timestamp() as timestamp"))
    query = (transforms.daily_sales(transforms.parse_events(kafka))
             .writeStream.format("parquet")
             .option("checkpointLocation", str(folder / "checkpoint"))
             .trigger(availableNow=True)
             .start(str(folder / "out")))
    assert query.awaitTermination(120)
    rows = spark.read.parquet(str(folder / "out")).collect()
    return sorted((str(r.sales_date), r.customer_state, r.orders_placed, str(r.order_value),
                   r.orders_delivered, r.orders_canceled) for r in rows)


END = event("replay_finished", "replay_finished", "2017-11-30T00:00:00Z", state=None)
FIRST_DAYS = [
    event("o1", "purchased", "2017-11-20T10:00:00Z", value="100.00"),
    event("o2", "purchased", "2017-11-20T11:00:00Z", state="RJ", value="20.50"),
    "not json",
]
NEXT_DAYS = [
    event("o1", "purchased", "2017-11-20T10:00:00Z", value="100.00"),  # sent twice
    event("o3", "purchased", "2017-11-21T12:00:00Z", value="7.00"),
    # 24 hours behind the newest event
    event("o4", "purchased", "2017-11-20T12:00:00Z", value="1.00"),
    event("o1", "delivered", "2017-11-22T09:00:00Z"),
    event("o2", "canceled", "2017-11-22T09:00:00Z", state="RJ"),
]
EXPECTED = [
    ("2017-11-20", "RJ", 1, "20.50", 0, 0),
    ("2017-11-20", "SP", 2, "101.00", 0, 0),
    ("2017-11-21", "SP", 1, "7.00", 0, 0),
    ("2017-11-22", "RJ", 0, "0.00", 0, 1),
    ("2017-11-22", "SP", 0, "0.00", 1, 0),
]


def test_duplicates_and_late_events_end_in_the_right_days(spark, tmp_path):
    assert _run(spark, tmp_path, [FIRST_DAYS, NEXT_DAYS, [END]]) == EXPECTED


def test_a_day_without_sales_steps_writes_no_row(spark, tmp_path):
    batches = [[event("o9", "approved", "2017-11-20T10:00:00Z"),
                event("o9", "shipped", "2017-11-21T10:00:00Z")], [END]]
    assert _run(spark, tmp_path, batches) == []


def test_a_day_is_written_only_when_it_is_final(spark, tmp_path):
    assert _run(spark, tmp_path, [FIRST_DAYS, NEXT_DAYS]) == []


def test_a_restart_gives_the_same_result_as_one_run(spark, tmp_path):
    _run(spark, tmp_path, [FIRST_DAYS])
    _run(spark, tmp_path, [NEXT_DAYS])
    assert _run(spark, tmp_path, [[END]]) == EXPECTED
