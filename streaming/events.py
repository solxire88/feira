"""Turn the historical orders into order events, and disturb them like a real stream.

Olist times have no time zone. They are treated as UTC everywhere.
"""
import json
import random
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path

TOPIC = "olist.order-events.v1"
SCHEMA_VERSION = 1
END_OF_REPLAY = "replay_finished"
TIMES = {
    "purchased": "order_purchase_timestamp",
    "approved": "order_approved_at",
    "shipped": "order_delivered_carrier_date",
    "delivered": "order_delivered_customer_date",
}
# the source has no cancel time, so one is made up
CANCEL_AFTER = timedelta(hours=1)
MAX_LATE = timedelta(hours=24)
VERY_LATE = (timedelta(days=5), timedelta(days=10))


@dataclass(frozen=True)
class Message:
    emit_at: datetime
    key: str
    event: dict | None
    broken: str = ""
    late: bool = False
    very_late: bool = False
    duplicate: bool = False


def _orders(csv_dir):
    import duckdb  # not in the Spark image, which only needs the constants above

    csv_dir = Path(csv_dir)

    def table(name):
        path = str(csv_dir / name).replace("'", "''")
        return f"read_csv('{path}', header=true, all_varchar=true)"

    times = ", ".join(
        f"cast(o.{column} as timestamp) as {name}"
        for name, column in [*TIMES.items(), ("estimated", "order_estimated_delivery_date")]
    )
    sql = f"""
        with items as (
            select order_id, count(*) as item_count,
                   sum(cast(price as decimal(12,2)) + cast(freight_value as decimal(12,2)))
                       as order_value
            from {table('olist_order_items_dataset.csv')}
            group by order_id
        )
        select o.order_id, c.customer_state, o.order_status, {times},
               coalesce(i.item_count, 0) as item_count,
               cast(coalesce(i.order_value, 0) as decimal(12,2)) as order_value
        from {table('olist_orders_dataset.csv')} o
        left join {table('olist_customers_dataset.csv')} c using (customer_id)
        left join items i using (order_id)
        order by o.order_id
    """
    with duckdb.connect() as con:
        cursor = con.execute(sql)
        names = [column[0] for column in cursor.description]
        return [dict(zip(names, row)) for row in cursor.fetchall()]


def build_events(csv_dir, start=None, end=None) -> list:
    """All events with start <= event time < end, sorted by event time."""
    events = []
    for order in _orders(csv_dir):
        steps = {kind: order[kind] for kind in TIMES if order[kind] is not None}
        if order["order_status"] == "canceled" and steps:
            steps["canceled"] = max(steps.values()) + CANCEL_AFTER
        for kind, at in steps.items():
            if (start and at < start) or (end and at >= end):
                continue
            event = {
                "event_id": f"{order['order_id']}:{kind}",
                "event_type": kind,
                "event_time": at,
                "order_id": order["order_id"],
                "customer_state": order["customer_state"],
            }
            if kind == "purchased":
                event["item_count"] = order["item_count"]
                event["order_value"] = str(order["order_value"])
                event["estimated_delivery_at"] = order["estimated"]
            events.append(event)
    events.sort(key=lambda e: (e["event_time"], e["event_id"]))
    return events


def _between(rng, low, high):
    return low + (high - low) * rng.random()


def disturb(events, late, duplicates, bad, very_late, seed) -> list:
    """The messages to send, in the order they are sent."""
    rng = random.Random(seed)
    messages = []
    for event in events:
        key, at = event["order_id"], event["event_time"]
        is_very_late = rng.random() < very_late
        is_late = not is_very_late and rng.random() < late
        if is_very_late:
            at += _between(rng, *VERY_LATE)
        elif is_late:
            at += _between(rng, timedelta(0), MAX_LATE)
        messages.append(Message(at, key, event, late=is_late, very_late=is_very_late))
        if rng.random() < duplicates:
            again = at + _between(rng, timedelta(0), MAX_LATE)
            messages.append(Message(again, key, event, duplicate=True))
        if rng.random() < bad:
            messages.append(Message(at, key, None, broken=f'{{"order_id": "{key}", '))
    messages.sort(key=lambda m: m.emit_at)
    return messages


def stamp(at: datetime) -> str:
    return at.strftime("%Y-%m-%dT%H:%M:%SZ")


def to_json(event: dict, sent_at: datetime) -> str:
    body = {"schema_version": SCHEMA_VERSION, "sent_at": stamp(sent_at)}
    for name, value in event.items():
        body[name] = stamp(value) if isinstance(value, datetime) else value
    return json.dumps(body)


def end_of_replay(last_event_time: datetime) -> dict:
    """Moves the watermark past the last day, so the last windows close."""
    at = last_event_time + timedelta(days=5)
    return {"event_id": f"{END_OF_REPLAY}:{stamp(at)}", "event_type": END_OF_REPLAY,
            "event_time": at, "order_id": END_OF_REPLAY}
