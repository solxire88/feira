{{ config(enabled=var('streaming', false)) }}
-- Spark's daily sales must equal the batch numbers. Passes when no rows come back.
with replay as (
    select range_start, range_end from {{ source('raw_stream', 'replay') }}
),
orders as (
    select
        f.*,
        c.customer_state,
        case when f.order_status = 'canceled' then {{ replayed_cancel_time() }} end as canceled_time
    from {{ ref('fact_orders') }} f
    left join {{ ref('stg_customers') }} c on c.customer_id = f.customer_id
),
steps as (
    select
        cast({{ replayed('f.order_purchased_at', 'f.order_purchased_at') }} as date) as sales_date,
        f.customer_state, 1 as placed, f.total_order_value as value, 0 as delivered, 0 as canceled
    from orders f cross join replay r

    union all

    select
        cast({{ replayed('f.order_delivered_customer_at', 'f.order_delivered_customer_at') }} as date),
        f.customer_state, 0, 0, 1, 0
    from orders f cross join replay r

    union all

    select
        cast({{ replayed('f.canceled_time', 'f.canceled_time') }} as date),
        f.customer_state, 0, 0, 0, 1
    from orders f cross join replay r
),
batch as (
    select
        sales_date, customer_state, sum(placed) as orders_placed, sum(value) as order_value,
        sum(delivered) as orders_delivered, sum(canceled) as orders_canceled
    from steps
    where sales_date is not null
    group by sales_date, customer_state
),
streamed as (
    select
        sales_date, customer_state, sum(orders_placed) as orders_placed,
        sum(order_value) as order_value, sum(orders_delivered) as orders_delivered,
        sum(orders_canceled) as orders_canceled
    from {{ source('raw_stream', 'daily_sales') }}
    group by sales_date, customer_state
)

select
    coalesce(b.sales_date, s.sales_date) as sales_date,
    coalesce(b.customer_state, s.customer_state) as customer_state,
    b.orders_placed as batch_orders,
    s.orders_placed as stream_orders,
    b.order_value as batch_value,
    s.order_value as stream_value
from batch b
full outer join streamed s
    on b.sales_date = s.sales_date and b.customer_state = s.customer_state
where coalesce(b.orders_placed, -1) != coalesce(s.orders_placed, -1)
   or coalesce(b.orders_delivered, -1) != coalesce(s.orders_delivered, -1)
   or coalesce(b.orders_canceled, -1) != coalesce(s.orders_canceled, -1)
   or abs(coalesce(b.order_value, 0) - coalesce(s.order_value, 0)) > 0.005

union all

select null, null, null, null, null, null
where not exists (select 1 from streamed)
