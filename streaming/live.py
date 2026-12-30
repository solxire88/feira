"""Watch the replay: make stream-live

Reads the Delta tables that Spark writes. Days that Spark has not closed yet are
counted here from the events, and marked as not final.
"""
import json
import os
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import duckdb
import pandas as pd
import streamlit as st

from streaming.progress import read_progress

ROOT = Path(__file__).resolve().parents[1]
BRAND = ROOT / "assistant" / "brand"
DAYS = 30
STEPS = ("purchased", "approved", "shipped", "delivered", "canceled")
# blue for final, amber for open: the Feira chart colors
COLORS = ["#2A62B8", "#BF8B00"]
FAST, SLOW = 2, 5


def open_tables(stream_dir):
    """A DuckDB view of each table, or None while Spark has written no events."""
    from deltalake import DeltaTable
    from deltalake.exceptions import TableNotFoundError

    con = duckdb.connect()
    con.execute("set timezone = 'UTC'")
    for table in ("order_events", "daily_sales"):
        try:
            files = DeltaTable(str(Path(stream_dir) / table)).file_uris()
        except TableNotFoundError:
            files = []
        if files:
            con.read_parquet(files).create_view(table)
        elif table == "order_events":
            return None
        else:
            con.execute("create view daily_sales as select null::date as sales_date, "
                        "0::bigint as orders_placed, 0::decimal(14,2) as order_value limit 0")
    return con


def summarise(con, progress, run, now=None) -> dict:
    """Everything the page shows. Times in the tables are UTC without a zone."""
    now = now or datetime.now(timezone.utc).replace(tzinfo=None)
    con.execute("""
        create or replace temp table events as
        select event_id, event_type, event_time, order_id, order_value
        from order_events
        where is_valid and event_type != 'replay_finished'
        qualify row_number() over (partition by event_id order by kafka_timestamp) = 1
    """)
    messages, broken, repeated, recent = con.execute("""
        select count(*),
               count(*) filter (where not is_valid),
               count(*) filter (where is_valid) - count(distinct event_id) filter (where is_valid),
               count(*) filter (where kafka_timestamp > ?)
        from order_events
    """, [now - timedelta(seconds=10)]).fetchone()
    replay_date = con.execute("select cast(max(event_time) as date) from events").fetchone()[0]

    days = pd.DataFrame(columns=["day", "orders_final", "orders_open",
                                 "value_final", "value_open"])
    if replay_date is not None:
        first = replay_date - timedelta(days=DAYS - 1)
        days = con.execute("""
            with calendar as (
                select cast(unnest(generate_series(cast(? as date), cast(? as date),
                                                   interval 1 day)) as date) as day
            ),
            final as (
                select sales_date as day, sum(orders_placed) as orders, sum(order_value) as value
                from daily_sales group by 1
            ),
            open as (
                select cast(event_time as date) as day, count(*) as orders,
                       sum(order_value) as value
                from events where event_type = 'purchased' group by 1
            )
            select strftime(c.day, '%Y-%m-%d') as day,
                   cast(coalesce(f.orders, 0) as bigint) as orders_final,
                   cast(case when f.day is null then coalesce(o.orders, 0) else 0 end as bigint)
                       as orders_open,
                   cast(coalesce(f.value, 0) as double) as value_final,
                   cast(case when f.day is null then coalesce(o.value, 0) else 0 end as double)
                       as value_open
            from calendar c
            left join final f on f.day = c.day
            left join open o on o.day = c.day
            order by 1
        """, [first, replay_date]).df()

    ranks = " ".join(f"when '{step}' then {rank}" for rank, step in enumerate(STEPS))
    steps = con.execute(f"""
        with furthest as (
            select order_id, max(case event_type {ranks} end) as rank from events group by 1
        )
        select rank, count(*) as orders from furthest group by 1 order by 1
    """).df()
    steps.insert(0, "step", [STEPS[int(rank)] for rank in steps.pop("rank")])

    return {
        "replay_date": replay_date,
        "per_second": recent / 10,
        "days": days,
        "steps": steps,
        "messages": messages,
        "broken": broken,
        "duplicates": repeated,
        "late": run.get("late"),
        "dropped": sum(p.get("dropped_by_watermark", 0) for p in progress
                       if p.get("query") == "daily_sales"),
    }


def _run_file(stream_dir) -> dict:
    try:
        return json.loads((Path(stream_dir) / "replay.json").read_text())
    except (OSError, json.JSONDecodeError):
        return {}


def _draw(data) -> None:
    days = data["days"]
    orders = days["orders_final"].sum() + days["orders_open"].sum()
    value = days["value_final"].sum() + days["value_open"].sum()
    left, middle = st.columns(2)
    left.metric("Replay date", str(data["replay_date"]))
    middle.metric("Events per second", f"{data['per_second']:,.0f}")
    left.metric(f"Orders, last {DAYS} days", f"{orders:,.0f}")
    middle.metric(f"Order value, last {DAYS} days", f"R$ {value:,.2f}")

    st.subheader("Order value by day", anchor=False)
    st.caption("Blue days are final. Amber days can still change.")
    chart = days.rename(columns={"value_final": "Final", "value_open": "Not final"})
    st.bar_chart(chart, x="day", y=["Final", "Not final"], color=COLORS, x_label="",
                 y_label="R$")

    st.subheader("Orders by current step", anchor=False)
    st.bar_chart(data["steps"], x="step", y="orders", horizontal=True, x_label="", y_label="")

    st.subheader("Stream health", anchor=False)
    late = "after the replay" if data["late"] is None else f"{data['late']:,}"
    for column, (label, number) in zip(st.columns(4), [
        ("Sent late", late), ("Duplicates", f"{data['duplicates']:,}"),
        ("Broken", f"{data['broken']:,}"), ("Too late to count", f"{data['dropped']:,}"),
    ]):
        column.metric(label, number)
    st.caption(f"{data['messages']:,} messages stored.")


def _page(stream_dir) -> None:
    started = time.monotonic()
    try:
        con = open_tables(stream_dir)
        if con is None:
            st.info("No events yet. Run `make stream-replay`.")
            return
        with con:
            data = summarise(con, read_progress(stream_dir), _run_file(stream_dir))
    except Exception as error:  # a table can move while it is being read
        st.warning("Could not read the tables. Trying again.")
        st.text(f"{type(error).__name__}: {error}")
        return
    _draw(data)
    every = SLOW if time.monotonic() - started > 1 else FAST
    if every != st.session_state.get("every", FAST):
        st.session_state.every = every
        st.rerun()


def main() -> None:
    st.set_page_config(page_title="Live orders | Feira", page_icon=BRAND / "favicon.svg")
    mark = "mark-dark.svg" if st.context.theme.type == "dark" else "mark.svg"
    st.image(BRAND / "awning.svg", width="stretch")
    with st.container(horizontal=True, vertical_alignment="center"):
        st.image(BRAND / mark, width=48)
        st.title("Live orders", anchor=False, width="content")
    st.caption("A replay of the public Olist orders from 2016 to 2018. Cancel times are invented.")

    stream_dir = os.environ.get("STREAM_DIR") or ROOT / "data" / "stream"
    st.fragment(_page, run_every=st.session_state.get("every", FAST))(stream_dir)


if __name__ == "__main__":
    main()
