"""Replay the historical orders into Kafka as a live stream.

Usage: python -m streaming.replay [--from DATE] [--to DATE] [--speed N]

Speed is event seconds per real second: 86400 plays one day each second, 0 does not pause.
"""
import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import duckdb

from streaming.events import TOPIC, build_events, disturb, end_of_replay, to_json
from streaming.progress import read_progress, spark_has_read

ROOT = Path(__file__).resolve().parents[1]
RUN_FILE = "replay.json"


def _now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def paced(messages, speed, sleep=time.sleep, clock=time.monotonic):
    """Yield each message when its turn comes."""
    started = clock()
    first = messages[0].emit_at if messages else None
    for message in messages:
        if speed:
            wait = started + (message.emit_at - first).total_seconds() / speed - clock()
            if wait > 0:
                sleep(wait)
        yield message


def _produce(producer, key, value, on_delivery=None):
    while True:
        try:
            producer.produce(TOPIC, key=key, value=value, on_delivery=on_delivery)
            return
        except BufferError:  # the local queue is full
            producer.poll(0.5)


def send(producer, messages, speed, counts=None, on_delivery=None) -> dict:
    counts = counts if counts is not None else {}
    counts.update(dict.fromkeys(("sent", "late", "very_late", "duplicates", "bad"), 0))
    for message in paced(messages, speed):
        value = message.broken if message.event is None else to_json(message.event, _now())
        _produce(producer, message.key, value, on_delivery)
        producer.poll(0)
        counts["sent"] += 1
        counts["late"] += message.late
        counts["very_late"] += message.very_late
        counts["duplicates"] += message.duplicate
        counts["bad"] += message.event is None
    return counts


def finish(producer, offsets, stream_dir, last_event_time, timeout,
           sleep=time.sleep, clock=time.monotonic) -> bool:
    """Send the end marker, but only after Spark has read everything before it.

    Spark reads the partitions side by side. A marker that is read early would move the
    watermark past events that are still waiting, and they would be dropped.
    """
    deadline = clock() + timeout
    while not spark_has_read(read_progress(stream_dir), offsets):
        if clock() >= deadline:
            return False
        sleep(1)
    marker = end_of_replay(last_event_time)
    _produce(producer, marker["order_id"], to_json(marker, _now()))
    return True


def connect(bootstrap, timeout=10):
    """Return a producer and the partitions of the topic."""
    from confluent_kafka import KafkaException, Producer

    producer = Producer({"bootstrap.servers": bootstrap, "acks": "all",
                         "enable.idempotence": True, "log_level": 0})
    try:
        topic = producer.list_topics(TOPIC, timeout=timeout).topics[TOPIC]
    except KafkaException:
        sys.exit(f"Kafka is not reachable at {bootstrap}. Run `make stream-up` first.")
    if topic.error is not None:
        sys.exit(f"The topic {TOPIC} does not exist. Run `make stream-up` first.")
    return producer, sorted(topic.partitions)


def end_offsets(bootstrap, partitions) -> dict:
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": "replay", "log_level": 0})
    try:
        return {p: consumer.get_watermark_offsets(TopicPartition(TOPIC, p), timeout=10)[1]
                for p in partitions}
    finally:
        consumer.close()


def _save_run(stream_dir, run):
    stream_dir.mkdir(parents=True, exist_ok=True)
    (stream_dir / RUN_FILE).write_text(json.dumps(run))


def _date(text):
    return datetime.fromisoformat(text)


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="Replay the Olist orders into Kafka")
    parser.add_argument("--speed", type=float, default=86400)
    parser.add_argument("--from", dest="start", type=_date, help="first event time, e.g. 2017-11-20")
    parser.add_argument("--to", dest="end", type=_date, help="event time to stop before")
    parser.add_argument("--late", type=float, default=0.10, help="share delayed up to 24 hours")
    parser.add_argument("--duplicates", type=float, default=0.01, help="share sent twice")
    parser.add_argument("--bad", type=float, default=0.0005, help="share of broken messages")
    parser.add_argument("--very-late", type=float, default=0.0,
                        help="share delayed 5 to 10 days, more than the watermark allows")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--csv-dir", type=Path, default=ROOT / "data" / "raw_csv")
    parser.add_argument("--stream-dir", type=Path, default=ROOT / "data" / "stream")
    parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"))
    parser.add_argument("--wait", type=float, default=900,
                        help="seconds to wait for Spark before the end marker")
    parser.add_argument("--finish", action="store_true",
                        help="only send the end marker of the last replay")
    return parser.parse_args(argv)


def _close_last_days(producer, partitions, args, run):
    offsets = end_offsets(args.bootstrap, partitions)
    print("Waiting for Spark to read the whole topic...")
    if not finish(producer, offsets, args.stream_dir, _date(run["last_event_time"]), args.wait):
        sys.exit("Spark has not read the whole topic, so the last days are still open. "
                 "Check the Spark container, then run `make stream-finish`.")
    producer.flush(30)
    run["finished"] = True
    _save_run(args.stream_dir, run)
    print("End marker sent. The last days close with the next batches.")


def main(argv=None):
    args = parse_args(argv)
    if args.finish:
        path = args.stream_dir / RUN_FILE
        if not path.is_file():
            sys.exit("No replay to finish. Run `make stream-replay` first.")
        producer, partitions = connect(args.bootstrap)
        _close_last_days(producer, partitions, args, json.loads(path.read_text()))
        return

    producer, partitions = connect(args.bootstrap)
    if any(end_offsets(args.bootstrap, partitions).values()):
        sys.exit("The topic already holds a replay. Run `make stream-reset` and "
                 "`make stream-up` first.")
    try:
        events = build_events(args.csv_dir, args.start, args.end)
    except duckdb.Error as error:
        sys.exit(f"Cannot read the CSV files in {args.csv_dir}: {error}")
    if not events:
        sys.exit("There are no events in this range.")
    messages = disturb(events, args.late, args.duplicates, args.bad, args.very_late, args.seed)

    run = {
        "from": args.start.isoformat() if args.start else None,
        "to": args.end.isoformat() if args.end else None,
        "events": len(events),
        "last_event_time": events[-1]["event_time"].isoformat(),
        "finished": False,
    }
    _save_run(args.stream_dir, run)
    print(f"Sending {len(messages):,} messages for {len(events):,} events...")

    failed = []

    def delivered(error, _message):
        if error is not None:
            failed.append(error)

    counts = {}
    try:
        send(producer, messages, args.speed, counts, delivered)
    except KeyboardInterrupt:
        producer.flush(10)
        run.update(counts)
        _save_run(args.stream_dir, run)
        print(f"\nStopped after {counts['sent']:,} messages. The end marker was not sent.")
        sys.exit(130)

    unsent = producer.flush(60)
    run.update(counts)
    _save_run(args.stream_dir, run)
    if failed or unsent:
        sys.exit(f"{len(failed) + unsent} messages were not delivered.")
    print("Sent {sent:,}: {late:,} late, {very_late:,} very late, {duplicates:,} duplicates, "
          "{bad:,} broken.".format(**counts))
    _close_last_days(producer, partitions, args, run)


if __name__ == "__main__":
    main()
