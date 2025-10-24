#!/usr/bin/env python3
"""
Atomic Ops – ETL & KPI Publisher
--------------------------------
A production‑style Python job that:
1) Validates CSV/Parquet operational extracts (schema + data quality rules).
2) Loads into Postgres `raw.ops_events` with idempotent upsert.
3) Builds curated tables in `core.*` and publishes KPIs to `analytics.kpi_ops_daily`.
4) Emits a simple CSV summary artifact for sharing.

Run:
  export PG_HOST=localhost PG_PORT=5432 PG_DB=atomic_ops PG_USER=atomic_user PG_PASSWORD=***
  export ATOMIC_INPUT=/path/to/folder
  python etl_ops_pipeline.py --since 30d
"""

import os
import sys
import argparse
import datetime as dt
from pathlib import Path
from typing import List

# NOTE: These imports are typical for this script.
# If running in a new environment, install: pip install pandas sqlalchemy psycopg2-binary pyarrow
import pandas as pd
from sqlalchemy import create_engine, text

# ---------- Config ----------

REQUIRED_COLUMNS = [
    "event_id",           # unique id (string/uuid)
    "event_ts",           # timestamp (ISO 8601)
    "workstream",         # e.g., "procurement", "finance", "hr", "it", "supply_chain"
    "cost_usd",           # numeric
    "vendor",             # string
    "status",             # string (e.g. completed, failed)
]

NUMERIC_COLUMNS = ["cost_usd"]

RAW_SCHEMA = "raw"
CORE_SCHEMA = "core"
ANALYTICS_SCHEMA = "analytics"

# ---------- Helpers ----------

def pg_url() -> str:
    host = os.environ.get("PG_HOST", "localhost")
    port = os.environ.get("PG_PORT", "5432")
    db   = os.environ.get("PG_DB", "atomic_ops")
    user = os.environ.get("PG_USER", "atomic_user")
    pw   = os.environ.get("PG_PASSWORD", "password")
    return f"postgresql+psycopg2://{user}:{pw}@{host}:{port}/{db}"

def read_frames(input_dir: Path, since_days: int) -> List[pd.DataFrame]:
    cutoff = pd.Timestamp.utcnow() - pd.Timedelta(days=since_days) if since_days else None
    frames = []
    for p in input_dir.glob("*"):
        if p.suffix.lower() in [".csv", ".parquet", ".pq"]:
            if p.suffix.lower() == ".csv":
                df = pd.read_csv(p)
            else:
                df = pd.read_parquet(p)
            # optional cutoff filter if file contains event_ts
            if "event_ts" in df.columns and cutoff is not None:
                df = df[pd.to_datetime(df["event_ts"], errors="coerce") >= cutoff]
            if not df.empty:
                df["__source_file"] = p.name
                frames.append(df)
    return frames

def validate_frame(df: pd.DataFrame) -> pd.DataFrame:
    missing = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(f"Missing required columns: {missing}")

    # enforce dtypes
    df = df.copy()
    df["event_ts"] = pd.to_datetime(df["event_ts"], errors="coerce", utc=True)
    for col in NUMERIC_COLUMNS:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    # basic data quality
    df = df.dropna(subset=["event_id", "event_ts", "workstream"])
    # clamp negative cost to 0 (or log it; here we clamp)
    df["cost_usd"] = df["cost_usd"].fillna(0.0).clip(lower=0.0)

    # standardize text
    for c in ["workstream", "vendor", "status"]:
        if c in df.columns:
            df[c] = df[c].astype(str).str.strip().str.lower()

    return df[REQUIRED_COLUMNS + [c for c in df.columns if c not in REQUIRED_COLUMNS]]

def ensure_tables(engine):
    with engine.begin() as conn:
        conn.execute(text(f"""
        create schema if not exists {RAW_SCHEMA};
        create schema if not exists {CORE_SCHEMA};
        create schema if not exists {ANALYTICS_SCHEMA};
        """))

        # raw table (idempotent storage)
        conn.execute(text(f"""
        create table if not exists {RAW_SCHEMA}.ops_events (
            event_id text primary key,
            event_ts timestamptz not null,
            workstream text not null,
            cost_usd numeric not null,
            vendor text,
            status text,
            ingested_at timestamptz not null default now()
        );
        """))

        # core table (cleaned + typed)
        conn.execute(text(f"""
        create table if not exists {CORE_SCHEMA}.ops_events_clean as
        select * from {RAW_SCHEMA}.ops_events where false;
        """))

        # analytics KPI table
        conn.execute(text(f"""
        create table if not exists {ANALYTICS_SCHEMA}.kpi_ops_daily (
            day date primary key,
            total_events bigint,
            total_cost_usd numeric,
            avg_cost_usd numeric,
            high_cost_events bigint,
            anomaly_events bigint
        );
        """))

def upsert_raw(engine, df: pd.DataFrame):
    # load to a temp table then upsert into raw.ops_events
    tmp = "__ops_events_tmp"
    with engine.begin() as conn:
        conn.execute(text(f"drop table if exists {tmp};"))
        df.to_sql(tmp, con=conn.connection, if_exists="replace", index=False)
        conn.execute(text(f"""
        insert into {RAW_SCHEMA}.ops_events (event_id, event_ts, workstream, cost_usd, vendor, status)
        select event_id, event_ts, workstream, cost_usd, vendor, status
        from {tmp}
        on conflict (event_id) do update set
            event_ts = excluded.event_ts,
            workstream = excluded.workstream,
            cost_usd = excluded.cost_usd,
            vendor = excluded.vendor,
            status = excluded.status,
            ingested_at = now();
        drop table if exists {tmp};
        """))

def rebuild_core(engine):
    with engine.begin() as conn:
        conn.execute(text(f"drop table if exists {CORE_SCHEMA}.ops_events_clean;"))
        conn.execute(text(f"""
        create table {CORE_SCHEMA}.ops_events_clean as
        with base as (
            select *,
                   row_number() over (partition by event_id order by ingested_at desc) as rn
            from {RAW_SCHEMA}.ops_events
        )
        select event_id, event_ts, workstream, cost_usd, vendor, status
        from base where rn = 1;
        create index on {CORE_SCHEMA}.ops_events_clean(event_ts);
        create index on {CORE_SCHEMA}.ops_events_clean(workstream);
        """))

def publish_kpis(engine, since_days:int):
    with engine.begin() as conn:
        # simple anomaly rule: z-score over rolling window per day cost
        conn.execute(text(f"""
        with daily as (
            select date_trunc('day', event_ts)::date as day,
                   count(*) as total_events,
                   sum(cost_usd) as total_cost_usd,
                   avg(cost_usd) as avg_cost_usd,
                   sum(case when cost_usd > 1000 then 1 else 0 end) as high_cost_events
            from {CORE_SCHEMA}.ops_events_clean
            group by 1
        ),
        stats as (
            select day, total_events, total_cost_usd, avg_cost_usd, high_cost_events,
                   avg(total_cost_usd) over (order by day rows between 6 preceding and current row) as ma7,
                   stddev_pop(total_cost_usd) over (order by day rows between 6 preceding and current row) as sd7
            from daily
        ),
        flagged as (
            select day, total_events, total_cost_usd, avg_cost_usd, high_cost_events,
                   case when sd7 > 0 and (total_cost_usd - ma7)/sd7 >= 2.0 then 1 else 0 end as anomaly
            from stats
        )
        insert into {ANALYTICS_SCHEMA}.kpi_ops_daily(day, total_events, total_cost_usd, avg_cost_usd, high_cost_events, anomaly_events)
        select f.day, f.total_events, f.total_cost_usd, f.avg_cost_usd, f.high_cost_events, f.anomaly
        from flagged f
        on conflict (day) do update set
            total_events = excluded.total_events,
            total_cost_usd = excluded.total_cost_usd,
            avg_cost_usd = excluded.avg_cost_usd,
            high_cost_events = excluded.high_cost_events,
            anomaly_events = excluded.anomaly_events;
        """))

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--since", type=str, default=None, help="e.g., 30d or 12h; optional")
    args = parser.parse_args()

    since_days = None
    if args.since:
        if args.since.endswith("d"):
            since_days = int(args.since[:-1])
        elif args.since.endswith("h"):
            since_days = max(1, int(int(args.since[:-1]) / 24))
        else:
            since_days = int(args.since)

    input_dir = Path(os.environ.get("ATOMIC_INPUT", "."))

    engine = create_engine(pg_url(), future=True)

    ensure_tables(engine)

    frames = read_frames(input_dir, since_days or 0)
    if not frames:
        print("No input files found – nothing to load.")
        return

    # validate + concat
    clean_frames = []
    for df in frames:
        clean_frames.append(validate_frame(df))
    df_all = pd.concat(clean_frames, ignore_index=True)

    upsert_raw(engine, df_all)
    rebuild_core(engine)
    publish_kpis(engine, since_days or 0)

    # emit lightweight artifact
    out = Path("kpi_ops_daily_export.csv")
    with engine.begin() as conn:
        kpi = pd.read_sql(text(f"select * from {ANALYTICS_SCHEMA}.kpi_ops_daily order by day desc limit 30"), conn.connection)
    kpi.to_csv(out, index=False)
    print(f"Wrote KPI export: {out.resolve()}")

if __name__ == "__main__":
    main()
