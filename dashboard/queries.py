"""All SQL of the dashboard. Reads gold tables only, through short read-only connections."""

from __future__ import annotations

import os
from datetime import date

import duckdb
import pandas as pd


def _db_path() -> str:
    return os.environ.get("WAREHOUSE_SERVING_PATH", "/opt/warehouse/warehouse_serving.duckdb")


def run(sql: str, *params: object) -> pd.DataFrame:
    """One connection per query: the next one automatically sees a newly published file."""
    with duckdb.connect(_db_path(), read_only=True) as connection:
        return connection.execute(sql, params).df()


def available_dates() -> list[date]:
    """Newest first."""
    df = run("select distinct event_date from agg_bot_vs_human_daily order by event_date desc")
    return [value.date() for value in pd.to_datetime(df["event_date"])]


def wikis_by_volume(day: date) -> list[str]:
    sql = """
        select wiki from agg_bot_vs_human_daily
        where event_date = ? order by total_changes desc, wiki
    """
    return run(sql, day)["wiki"].tolist()


def kpis(day: date, wikis: list[str]) -> pd.Series:
    sql = """
        select
            coalesce(sum(edits), 0)::bigint as edits,
            coalesce(sum(new_pages), 0)::bigint as new_pages,
            coalesce(100.0 * sum(bot_changes) / nullif(sum(changes), 0), 0) as bot_pct,
            count(distinct wiki) as active_wikis
        from agg_activity_hourly
        where event_date = ? and wiki in (select unnest(?))
    """
    return run(sql, day, wikis).iloc[0]


def hourly_activity(day: date, wikis: list[str]) -> pd.DataFrame:
    sql = """
        select wiki, event_hour, changes from agg_activity_hourly
        where event_date = ? and wiki in (select unnest(?)) order by wiki, event_hour
    """
    return run(sql, day, wikis)


def user_type_shares(day: date, wikis: list[str]) -> pd.DataFrame:
    sql = """
        unpivot (
            select wiki, bot_pct as Bots, human_pct as Registered, anon_pct as Anonymous
            from agg_bot_vs_human_daily
            where event_date = ? and wiki in (select unnest(?))
        ) on Bots, Registered, Anonymous into name user_type value pct
    """
    return run(sql, day, wikis)


def new_pages(day: date, wikis: list[str]) -> pd.DataFrame:
    sql = """
        select wiki, new_pages from agg_new_pages_daily
        where event_date = ? and wiki in (select unnest(?)) order by new_pages desc
    """
    return run(sql, day, wikis)


def top_articles(day: date, wikis: list[str], limit: int = 20) -> pd.DataFrame:
    sql = """
        select wiki, title, edits, distinct_editors from agg_top_articles_daily
        where event_date = ? and wiki in (select unnest(?))
        order by edits desc, distinct_editors desc, title limit ?
    """
    return run(sql, day, wikis, limit)


def edit_wars(day: date, wikis: list[str], limit: int = 20) -> pd.DataFrame:
    sql = """
        select wiki, title, reverts, edits, distinct_editors from agg_edit_wars_daily
        where event_date = ? and wiki in (select unnest(?))
        order by reverts desc, edits desc, title limit ?
    """
    return run(sql, day, wikis, limit)


def largest_edits(day: date, wikis: list[str], limit: int = 20) -> pd.DataFrame:
    sql = """
        select wiki, title, user_name, bytes_delta from agg_largest_edits_daily
        where event_date = ? and wiki in (select unnest(?))
        order by abs_bytes_delta desc, event_id limit ?
    """
    return run(sql, day, wikis, limit)
