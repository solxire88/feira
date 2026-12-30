import json
from datetime import date, datetime
from pathlib import Path

import duckdb
import pytest

pytest.importorskip("streamlit")

from streamlit.testing.v1 import AppTest  # noqa: E402

from streaming import live  # noqa: E402

APP = str(Path(__file__).resolve().parents[1] / "streaming" / "live.py")


def _tables(events, days=()):
    con = duckdb.connect()
    con.execute("create table order_events (event_id varchar, event_type varchar, "
                "event_time timestamp, order_id varchar, order_value decimal(12,2), "
                "is_valid boolean, kafka_timestamp timestamp)")
    for event_id, at, value, sent in events:
        order_id, kind = event_id.split(":")
        con.execute("insert into order_events values (?,?,?,?,?,?,?)",
                    [event_id, kind, at, order_id, value, kind != "broken", sent])
    con.execute("create table daily_sales (sales_date date, orders_placed bigint, "
                "order_value decimal(14,2))")
    for row in days:
        con.execute("insert into daily_sales values (?,?,?)", list(row))
    return con


EVENTS = [
    ("o1:purchased", "2017-11-20 10:00:00", "10.00", "2026-01-01 00:00:00"),
    ("o1:purchased", "2017-11-20 10:00:00", "10.00", "2026-01-01 00:00:01"),
    ("o2:purchased", "2017-11-24 10:00:00", "20.00", "2026-01-01 00:00:05"),
    ("o1:delivered", "2017-11-23 10:00:00", None, "2026-01-01 00:00:09"),
    ("o2:canceled", "2017-11-24 12:00:00", None, "2026-01-01 00:00:09"),
    ("o3:broken", None, None, "2026-01-01 00:00:09"),
    ("x:replay_finished", "2017-12-30 00:00:00", None, "2026-01-01 00:00:09"),
]


def test_open_days_come_from_the_events_without_duplicates():
    data = live.summarise(_tables(EVENTS), [], {})
    assert data["replay_date"] == date(2017, 11, 24)
    days = data["days"].set_index("day")
    assert len(days) == 30
    assert days.loc["2017-11-20", ["orders_open", "value_open"]].tolist() == [1, 10.0]
    assert days.loc["2017-11-24", ["orders_open", "value_open"]].tolist() == [1, 20.0]
    assert days["orders_final"].sum() == 0


def test_a_final_day_shows_sparks_number():
    data = live.summarise(_tables(EVENTS, [("2017-11-20", 1, "10.00")]), [], {})
    days = data["days"].set_index("day")
    assert days.loc["2017-11-20", ["orders_final", "orders_open"]].tolist() == [1, 0]


def test_each_order_counts_at_its_furthest_step():
    data = live.summarise(_tables(EVENTS), [], {})
    assert dict(zip(data["steps"]["step"], data["steps"]["orders"])) == {
        "delivered": 1, "canceled": 1}


def test_the_counters():
    progress = [{"query": "daily_sales", "dropped_by_watermark": 2},
                {"query": "order_events", "dropped_by_watermark": 0},
                {"query": "daily_sales", "dropped_by_watermark": 1}]
    now = datetime(2026, 1, 1, 0, 0, 12)
    data = live.summarise(_tables(EVENTS), progress, {"late": 4}, now)
    assert data["messages"] == 7
    assert data["duplicates"] == 1
    assert data["broken"] == 1
    assert data["dropped"] == 3
    assert data["late"] == 4
    # the five messages of the last 10 seconds
    assert data["per_second"] == pytest.approx(0.5)
    later = live.summarise(_tables(EVENTS), progress, {}, datetime(2026, 1, 2))
    assert later["per_second"] == 0


def test_the_page_says_what_to_run_when_there_are_no_events(tmp_path, monkeypatch):
    pytest.importorskip("deltalake")
    monkeypatch.setenv("STREAM_DIR", str(tmp_path))
    page = AppTest.from_file(APP, default_timeout=60).run()
    assert not page.exception
    assert "make stream-replay" in page.info[0].value


def test_the_page_draws_the_numbers(tmp_path, monkeypatch):
    pytest.importorskip("deltalake")
    pa = pytest.importorskip("pyarrow")
    from deltalake import write_deltalake

    con = _tables(EVENTS)
    write_deltalake(str(tmp_path / "order_events"),
                    pa.table(con.execute("select * from order_events").to_arrow_table()))
    (tmp_path / "replay.json").write_text(json.dumps({"late": 4}))
    monkeypatch.setenv("STREAM_DIR", str(tmp_path))
    page = AppTest.from_file(APP, default_timeout=60).run()
    assert not page.exception and not page.warning
    metrics = {m.label: m.value for m in page.metric}
    assert metrics["Replay date"] == "2017-11-24"
    assert metrics["Orders, last 30 days"] == "2"
    assert metrics["Order value, last 30 days"] == "R$ 30.00"
    assert metrics["Sent late"] == "4"
