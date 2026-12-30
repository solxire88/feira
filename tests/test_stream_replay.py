import json
from datetime import datetime, timedelta

import pytest

from streaming import replay
from streaming.events import Message
from streaming.progress import read_progress, spark_has_read, summarise


class FakeClock:
    def __init__(self):
        self.now, self.sleeps = 100.0, []

    def time(self):
        return self.now

    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.now += seconds


class FakeProducer:
    def __init__(self):
        self.sent = []

    def produce(self, topic, key, value, on_delivery=None):
        self.sent.append((key, value))

    def poll(self, timeout):
        return 0


def _message(hours, **flags):
    at = datetime(2017, 1, 1) + timedelta(hours=hours)
    event = {"event_id": f"o{hours}:purchased", "event_type": "purchased",
             "event_time": at, "order_id": f"o{hours}"}
    return Message(at, f"o{hours}", event, **flags)


def test_one_day_per_second_by_default_speed():
    clock = FakeClock()
    list(replay.paced([_message(0), _message(24), _message(36)], 86400, clock.sleep, clock.time))
    assert clock.sleeps == [1.0, 0.5]


def test_speed_zero_never_sleeps():
    clock = FakeClock()
    list(replay.paced([_message(0), _message(2400)], 0, clock.sleep, clock.time))
    assert clock.sleeps == []


def test_a_slow_send_is_made_up_and_not_added_on():
    clock = FakeClock()
    for _ in replay.paced([_message(0), _message(24), _message(48)], 86400,
                          clock.sleep, clock.time):
        clock.now += 0.25
    assert clock.sleeps == [0.75, 0.75]


def test_send_counts_what_it_sent():
    producer = FakeProducer()
    broken = Message(datetime(2017, 1, 1), "o9", None, broken="{")
    messages = [_message(0), _message(1, late=True), _message(2, duplicate=True), broken]
    counts = replay.send(producer, messages, speed=0)
    assert counts == {"sent": 4, "late": 1, "very_late": 0, "duplicates": 1, "bad": 1}
    assert [key for key, _ in producer.sent] == ["o0", "o1", "o2", "o9"]
    assert json.loads(producer.sent[0][1])["event_id"] == "o0:purchased"
    assert producer.sent[3][1] == "{"


def _progress_line(query, offsets):
    return json.dumps({"query": query, "end_offsets": offsets}) + "\n"


def test_spark_has_read_only_when_every_partition_is_done(tmp_path):
    path = tmp_path / "progress.jsonl"
    path.write_text(_progress_line("daily_sales", {"0": 5, "1": 2}))
    assert not spark_has_read(read_progress(tmp_path), {0: 5, 1: 3})
    path.write_text(path.read_text() + _progress_line("daily_sales", {"0": 5, "1": 3})
                    + _progress_line("order_events", {"0": 0}) + '{"query": "dai')
    assert spark_has_read(read_progress(tmp_path), {0: 5, 1: 3})


def test_no_progress_file_means_not_read(tmp_path):
    assert read_progress(tmp_path) == []
    assert not spark_has_read([], {0: 1})


def test_the_end_marker_waits_for_spark(tmp_path):
    clock = FakeClock()
    producer = FakeProducer()
    done = replay.finish(producer, {0: 4}, tmp_path, datetime(2017, 1, 1), timeout=10,
                         sleep=clock.sleep, clock=clock.time)
    assert not done and producer.sent == []

    (tmp_path / "progress.jsonl").write_text(_progress_line("daily_sales", {"0": 4}))
    assert replay.finish(producer, {0: 4}, tmp_path, datetime(2017, 1, 1), timeout=10,
                         sleep=clock.sleep, clock=clock.time)
    body = json.loads(producer.sent[0][1])
    assert body["event_type"] == "replay_finished"
    assert body["event_time"] == "2017-01-06T00:00:00Z"


def test_no_kafka_gives_one_clear_line(tmp_path):
    pytest.importorskip("confluent_kafka")
    with pytest.raises(SystemExit, match="make stream-up"):
        replay.connect("localhost:1", timeout=1)


def test_a_progress_line_keeps_what_the_replay_and_the_page_need():
    report = {
        "name": "daily_sales", "batchId": 3, "timestamp": "2026-01-01T00:00:00Z",
        "numInputRows": 10, "processedRowsPerSecond": 5.0,
        "eventTime": {"watermark": "2017-11-20T00:00:00.000Z"},
        "stateOperators": [{"numRowsTotal": 4, "numRowsDroppedByWatermark": 1},
                           {"numRowsTotal": 2, "numRowsDroppedByWatermark": 0}],
        "sources": [{"endOffset": {"olist.order-events.v1": {"0": 7}}}],
    }
    assert summarise(report) == {
        "query": "daily_sales", "batch": 3, "at": "2026-01-01T00:00:00Z", "input_rows": 10,
        "rows_per_second": 5.0, "watermark": "2017-11-20T00:00:00.000Z", "state_rows": 6,
        "dropped_by_watermark": 1, "end_offsets": {"0": 7},
    }
    assert summarise({"name": "daily_sales", "sources": [{"endOffset": None}]})["end_offsets"] == {}
