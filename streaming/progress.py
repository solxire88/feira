"""The progress file: one JSON line for every batch Spark finishes."""
import json
from pathlib import Path

FILE = "progress.jsonl"


def read_progress(stream_dir) -> list:
    path = Path(stream_dir) / FILE
    if not path.is_file():
        return []
    lines = []
    for line in path.read_text().splitlines():
        try:
            lines.append(json.loads(line))
        except json.JSONDecodeError:
            continue  # a line that is still being written
    return lines


def spark_has_read(progress, offsets: dict) -> bool:
    """Has the daily sales query read the topic up to these offsets?"""
    done = [p for p in progress if p.get("query") == "daily_sales" and p.get("end_offsets")]
    if not done:
        return False
    read = done[-1]["end_offsets"]
    return all(int(read.get(str(partition), 0)) >= end for partition, end in offsets.items())
