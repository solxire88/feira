"""The fields of one order event, as they arrive in JSON."""
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

# times and money arrive as text and are cast afterwards
EVENT_SCHEMA = StructType([
    StructField("schema_version", IntegerType()),
    StructField("event_id", StringType()),
    StructField("event_type", StringType()),
    StructField("event_time", StringType()),
    StructField("sent_at", StringType()),
    StructField("order_id", StringType()),
    StructField("customer_state", StringType()),
    StructField("item_count", IntegerType()),
    StructField("order_value", StringType()),
    StructField("estimated_delivery_at", StringType()),
])

EVENT_TYPES = ("purchased", "approved", "shipped", "delivered", "canceled", "replay_finished")
