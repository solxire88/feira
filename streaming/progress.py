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


def summarise(report: dict) -> dict:
    """The parts of a Spark progress report that are kept."""
    operators = report.get("stateOperators") or []
    end = (report.get("sources") or [{}])[0].get("endOffset")
    end = json.loads(end) if isinstance(end, str) else end or {}
    return {
        "query": report.get("name"),
        "batch": report.get("batchId"),
        "at": report.get("timestamp"),
        "input_rows": report.get("numInputRows", 0),
        "rows_per_second": report.get("processedRowsPerSecond", 0),
        "watermark": (report.get("eventTime") or {}).get("watermark"),
        "state_rows": sum(o.get("numRowsTotal", 0) for o in operators),
        "dropped_by_watermark": sum(o.get("numRowsDroppedByWatermark", 0) for o in operators),
        "end_offsets": next(iter(end.values()), {}),
    }


def append(stream_dir, line: dict) -> None:
    with open(Path(stream_dir) / FILE, "a") as file:
        file.write(json.dumps(line) + "\n")
