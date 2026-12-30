"""DataFrame in, DataFrame out, so the same code runs on a stream and in the tests."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from streaming.spark.schema import EVENT_SCHEMA, EVENT_TYPES


def parse_events(kafka: DataFrame) -> DataFrame:
    """One row per Kafka message. Broken messages are kept with is_valid = false."""
    parsed = kafka.select(
        F.col("value").cast("string").alias("raw"),
        F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
    )
    events = parsed.select(
        "raw",
        "e.schema_version",
        "e.event_id",
        "e.event_type",
        F.col("e.event_time").try_cast("timestamp").alias("event_time"),
        F.col("e.sent_at").try_cast("timestamp").alias("sent_at"),
        "e.order_id",
        "e.customer_state",
        "e.item_count",
        F.col("e.order_value").try_cast("decimal(12,2)").alias("order_value"),
        F.col("e.estimated_delivery_at").try_cast("timestamp").alias("estimated_delivery_at"),
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
    )
    valid = (
        (F.col("schema_version") == 1)
        & F.col("event_id").isNotNull()
        & F.col("order_id").isNotNull()
        & F.col("event_type").isin(*EVENT_TYPES)
        & F.col("event_time").isNotNull()
    )
    return events.withColumn("is_valid", F.coalesce(valid, F.lit(False)))
