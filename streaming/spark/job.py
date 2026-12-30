"""The streaming application. Runs in the Spark container, see streaming/docker-compose.yml."""
import json
import os

from pyspark.sql import SparkSession
from pyspark.sql.streaming import StreamingQueryListener

from streaming import progress
from streaming.events import TOPIC
from streaming.spark import transforms

TRIGGER = "5 seconds"


class ProgressFile(StreamingQueryListener):
    """Writes one line per batch, for the replay command and the live page."""

    def __init__(self, stream_dir):
        self.stream_dir = stream_dir

    def onQueryStarted(self, event):
        pass

    def onQueryProgress(self, event):
        report = json.loads(event.progress.json)
        progress.append(self.stream_dir, progress.summarise(report))

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        pass


def build_session() -> SparkSession:
    return (
        SparkSession.builder.appName("feira-stream")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
        # the default of 200 would make many tiny tasks
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )


def read_events(spark, bootstrap):
    kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 20000)
        .option("failOnDataLoss", "true")
        .load()
    )
    return transforms.parse_events(kafka)


def start(events, name, stream_dir):
    """Append a stream to the Delta table of the same name."""
    return (
        events.writeStream.format("delta")
        .queryName(name)
        .outputMode("append")
        .option("checkpointLocation", f"{stream_dir}/checkpoints/{name}")
        .trigger(processingTime=TRIGGER)
        .start(f"{stream_dir}/{name}")
    )


def main():
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "kafka:19092")
    stream_dir = os.environ.get("STREAM_DIR", "/data/stream")
    spark = build_session()
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(ProgressFile(stream_dir))
    # every message, one file per batch
    start(read_events(spark, bootstrap).coalesce(1), "order_events", stream_dir)
    # reads Kafka itself: a Delta stream would read old files in file order, not event order
    start(transforms.daily_sales(read_events(spark, bootstrap)), "daily_sales", stream_dir)
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
