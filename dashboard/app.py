"""Streamlit dashboard over the published gold tables."""

from __future__ import annotations

import altair as alt
import duckdb
import pandas as pd
import queries
import streamlit as st

CACHE_SECONDS = 60
USER_TYPE_COLORS = alt.Scale(
    domain=["Registered", "Bots", "Anonymous"], range=["#2a78d6", "#1baf7a", "#eda100"]
)

st.set_page_config(page_title="Wikipedia activity", layout="wide")


@st.cache_data(ttl=CACHE_SECONDS)
def load(name: str, *args: object) -> object:
    return getattr(queries, name)(*args)


def table(df: pd.DataFrame, empty: str) -> None:
    if df.empty:
        st.info(empty)
    else:
        st.dataframe(df, hide_index=True, width="stretch")


st.title("Wikipedia activity")

try:
    dates = load("available_dates")
except duckdb.Error:
    dates = []
if not dates:
    st.info(
        "No published data yet. Gold tables appear after the first `daily_pipeline` run "
        "in Airflow, or right away with `make preview`."
    )
    st.stop()

with st.sidebar:
    day = st.selectbox("Date (UTC)", dates)
    all_wikis = load("wikis_by_volume", day)
    wikis = st.multiselect("Wiki", all_wikis, default=all_wikis[:5])
if not wikis:
    st.info("Pick at least one wiki.")
    st.stop()

kpi = load("kpis", day, wikis)
for column, (label, value) in zip(
    st.columns(4),
    [
        ("Edits", f"{int(kpi.edits):,}"),
        ("New pages", f"{int(kpi.new_pages):,}"),
        ("Bot share", f"{kpi.bot_pct:.1f} %"),
        ("Active wikis", int(kpi.active_wikis)),
    ],
    strict=True,
):
    column.metric(label, value)

st.subheader("Hourly activity")
st.altair_chart(
    alt.Chart(load("hourly_activity", day, wikis))
    .mark_line(strokeWidth=2)
    .encode(
        x=alt.X("event_hour:Q", title="Hour (UTC)", axis=alt.Axis(tickMinStep=1, grid=False)),
        y=alt.Y("changes:Q", title="Changes"),
        color=alt.Color("wiki:N", title="Wiki", sort=wikis),
        tooltip=["wiki", "event_hour", "changes"],
    ),
    width="stretch",
)

left, right = st.columns(2)
with left:
    st.subheader("Bots vs humans")
    st.altair_chart(
        alt.Chart(load("user_type_shares", day, wikis))
        .mark_bar()
        .encode(
            x=alt.X("pct:Q", title="Share of changes (%)", scale=alt.Scale(domain=[0, 100])),
            y=alt.Y("wiki:N", title=None, sort=wikis),
            color=alt.Color("user_type:N", title=None, scale=USER_TYPE_COLORS),
            tooltip=["wiki", "user_type", "pct"],
        ),
        width="stretch",
    )
with right:
    st.subheader("New pages")
    st.altair_chart(
        alt.Chart(load("new_pages", day, wikis))
        .mark_bar(color="#2a78d6")
        .encode(
            x=alt.X("new_pages:Q", title="New articles"),
            y=alt.Y("wiki:N", title=None, sort="-x"),
            tooltip=["wiki", "new_pages"],
        ),
        width="stretch",
    )

left, right = st.columns(2)
with left:
    st.subheader("Most edited articles")
    table(load("top_articles", day, wikis), "No article edits.")
with right:
    st.subheader("Edit wars")
    table(load("edit_wars", day, wikis), "No article reached the revert threshold.")

st.subheader("Largest edits")
table(load("largest_edits", day, wikis), "None of the day's 100 largest edits is on these wikis.")
