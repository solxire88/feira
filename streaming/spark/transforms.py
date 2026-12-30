"""DataFrame in, DataFrame out, so the same code runs on a stream and in the tests."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from streaming.spark.schema import EVENT_SCHEMA, EVENT_TYPES

# normal events are at most 24 hours late, and a duplicate 24 hours after that
WATERMARK = "3 days"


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


def daily_sales(events: DataFrame) -> DataFrame:
    """Final sales per event day and state.

    A day is written once, when an event more than 3 days past its end has arrived.
    Duplicates are removed by event_id. Events older than the watermark may be dropped.
    """
    def count(kind):
        return F.sum(F.when(F.col("event_type") == kind, 1).otherwise(0))

    days = (
        events.where("is_valid")
        .withWatermark("event_time", WATERMARK)
        .dropDuplicatesWithinWatermark(["event_id"])
        .groupBy(F.window("event_time", "1 day").alias("day"), "customer_state")
        .agg(
            count("purchased").alias("orders_placed"),
            F.sum("order_value").alias("order_value"),
            count("delivered").alias("orders_delivered"),
            count("canceled").alias("orders_canceled"),
        )
    )
    # days with only approved or shipped events have nothing to report
    return days.where("orders_placed + orders_delivered + orders_canceled > 0").select(
        F.to_date("day.start").alias("sales_date"),
        "customer_state",
        "orders_placed",
        # a day with deliveries only has no value to add up
        F.coalesce("order_value", F.lit(0)).cast("decimal(14,2)").alias("order_value"),
        "orders_delivered",
        "orders_canceled",
    )
