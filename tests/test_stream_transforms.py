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
