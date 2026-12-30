{# The value, if its time is inside the replayed range r. A missing bound is open. #}
{% macro replayed(time, value) %}
    case when {{ time }} >= coalesce(r.range_start, {{ time }})
          and (r.range_end is null or {{ time }} < r.range_end)
        then {{ value }} end
{% endmacro %}

{# The source has no cancel time. The simulator uses the last known step plus one hour. #}
{% macro replayed_cancel_time() %}
    {{ dbt.dateadd('hour', 1, "greatest(f.order_purchased_at, f.order_approved_at, f.order_delivered_carrier_at, f.order_delivered_customer_at)") }}
{% endmacro %}
