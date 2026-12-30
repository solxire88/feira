import json
from datetime import datetime, timedelta

import pytest

from streaming.events import build_events, disturb, to_json
from tests.stream_data import write_csvs


@pytest.fixture(scope="module")
def csv_dir(tmp_path_factory):
    return write_csvs(tmp_path_factory.mktemp("csv"))


def _by_id(events):
    return {e["event_id"]: e for e in events}


def test_one_event_per_known_timestamp(csv_dir):
    ids = sorted(_by_id(build_events(csv_dir)))
    assert ids == sorted([
        "o1:purchased", "o1:approved", "o1:shipped", "o1:delivered",
        "o2:purchased", "o2:approved", "o2:canceled",
        "o3:purchased", "o3:approved", "o3:shipped",
        "o4:purchased", "o4:approved",
    ])


def test_cancel_time_is_one_hour_after_the_last_known_step(csv_dir):
    canceled = _by_id(build_events(csv_dir))["o2:canceled"]
    assert canceled["event_time"] == datetime(2017, 11, 24, 14)


def test_only_the_purchase_carries_the_order_value(csv_dir):
    events = _by_id(build_events(csv_dir))
    assert events["o1:purchased"]["order_value"] == "158.90"
    assert events["o1:purchased"]["item_count"] == 2
    assert events["o3:purchased"]["order_value"] == "0.00"
    assert events["o3:purchased"]["item_count"] == 0
    assert "order_value" not in events["o1:approved"]
    assert events["o1:approved"]["customer_state"] == "SP"


def test_the_range_cuts_by_event_time(csv_dir):
    events = build_events(csv_dir, datetime(2017, 11, 25), datetime(2017, 11, 27))
    assert sorted(_by_id(events)) == ["o1:shipped", "o3:purchased", "o3:shipped"]


def test_the_same_seed_gives_the_same_stream(csv_dir):
    events = build_events(csv_dir)
    options = dict(late=0.5, duplicates=0.5, bad=0.3, very_late=0.2, seed=7)
    assert disturb(events, **options) == disturb(events, **options)
    assert disturb(events, **options) != disturb(events, **{**options, "seed": 8})


def test_messages_come_in_emit_order_within_the_delay_limits(csv_dir):
    events = build_events(csv_dir)
    messages = disturb(events, late=1.0, duplicates=1.0, bad=0, very_late=0, seed=1)
    assert [m.emit_at for m in messages] == sorted(m.emit_at for m in messages)
    assert len(messages) == 2 * len(events)
    for message in messages:
        delay = message.emit_at - message.event["event_time"]
        limit = timedelta(hours=48 if message.duplicate else 24)
        assert timedelta(0) <= delay <= limit


def test_very_late_events_miss_the_watermark(csv_dir):
    messages = disturb(build_events(csv_dir), late=0, duplicates=0, bad=0, very_late=1.0, seed=1)
    for message in messages:
        assert message.very_late
        delay = message.emit_at - message.event["event_time"]
        assert timedelta(days=5) <= delay <= timedelta(days=10)


def test_broken_messages_are_added_not_replaced(csv_dir):
    events = build_events(csv_dir)
    messages = disturb(events, late=0, duplicates=0, bad=1.0, very_late=0, seed=1)
    broken = [m for m in messages if m.event is None]
    assert len(broken) == len(events)
    assert len(messages) == 2 * len(events)
    with pytest.raises(json.JSONDecodeError):
        json.loads(broken[0].broken)


def test_json_uses_utc_and_keeps_money_as_text(csv_dir):
    event = _by_id(build_events(csv_dir))["o1:purchased"]
    body = json.loads(to_json(event, datetime(2026, 1, 2, 3, 4, 5)))
    assert body["schema_version"] == 1
    assert body["event_time"] == "2017-11-24T10:00:00Z"
    assert body["sent_at"] == "2026-01-02T03:04:05Z"
    assert body["order_value"] == "158.90"
    assert body["estimated_delivery_at"] == "2017-12-10T00:00:00Z"
