-- One row per order, from its events in any order of arrival
select
    order_id,
    max(customer_state)                                             as customer_state,
    max(case when event_type = 'purchased' then event_time end)     as purchased_at,
    max(case when event_type = 'approved' then event_time end)      as approved_at,
    max(case when event_type = 'shipped' then event_time end)       as shipped_at,
    max(case when event_type = 'delivered' then event_time end)     as delivered_at,
    max(case when event_type = 'canceled' then event_time end)      as canceled_at,
    max(order_value)                                                as order_value
from {{ ref('stg_order_events') }}
group by order_id
