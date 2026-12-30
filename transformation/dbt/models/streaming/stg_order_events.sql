-- Valid events without the end marker. A duplicate keeps the copy that arrived first.
select
    event_id,
    event_type,
    event_time,
    order_id,
    customer_state,
    item_count,
    order_value,
    estimated_delivery_at
from {{ source('raw_stream', 'order_events') }}
where is_valid and event_type != 'replay_finished'
qualify row_number() over (
    partition by event_id
    order by kafka_timestamp, kafka_partition, kafka_offset
) = 1
