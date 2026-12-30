{{ config(enabled=var('streaming', false)) }}
-- The orders rebuilt from the stream must equal the batch ones. Passes when no rows come back.
-- greatest() skips nulls on DuckDB, which is where this runs.
with replay as (
    select range_start, range_end from {{ source('raw_stream', 'replay') }}
),
cancels as (
    select
        f.*,
        case when f.order_status = 'canceled' then {{ replayed_cancel_time() }} end as canceled_time
    from {{ ref('fact_orders') }} f
),
batch as (
    select
        f.order_id,
        c.customer_state,
        {{ replayed('f.order_purchased_at', 'f.order_purchased_at') }} as purchased_at,
        {{ replayed('f.order_approved_at', 'f.order_approved_at') }} as approved_at,
        {{ replayed('f.order_delivered_carrier_at', 'f.order_delivered_carrier_at') }} as shipped_at,
        {{ replayed('f.order_delivered_customer_at', 'f.order_delivered_customer_at') }} as delivered_at,
        {{ replayed('f.canceled_time', 'f.canceled_time') }} as canceled_at,
        {{ replayed('f.order_purchased_at', 'f.total_order_value') }} as order_value
    from cancels f
    cross join replay r
    left join {{ ref('stg_customers') }} c on c.customer_id = f.customer_id
),
expected as (
    select * from batch
    where coalesce(purchased_at, approved_at, shipped_at, delivered_at, canceled_at) is not null
),
streamed as (
    select * from {{ ref('stream_orders') }}
)

select
    coalesce(b.order_id, s.order_id) as order_id,
    case
        when b.order_id is null then 'only in the stream'
        when s.order_id is null then 'missing from the stream'
        else 'different'
    end as problem
from expected b
full outer join streamed s on b.order_id = s.order_id
where b.order_id is null
   or s.order_id is null
   or s.customer_state is distinct from b.customer_state
   or s.purchased_at is distinct from b.purchased_at
   or s.approved_at is distinct from b.approved_at
   or s.shipped_at is distinct from b.shipped_at
   or s.delivered_at is distinct from b.delivered_at
   or s.canceled_at is distinct from b.canceled_at
   or (s.order_value is null) != (b.order_value is null)
   or abs(s.order_value - b.order_value) > 0.005

union all

select null, 'the stream is empty'
where not exists (select 1 from streamed)
