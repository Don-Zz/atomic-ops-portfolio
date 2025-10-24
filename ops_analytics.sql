-- ops_analytics.sql (Postgres) – benchmarking, anomalies, KPIs
-- Schemas used: raw, core, analytics
-- Assumes `core.ops_events_clean(event_id, event_ts, workstream, cost_usd, vendor, status)` exists.

-- 1) Benchmark spend per workstream (rolling 90d)
drop table if exists analytics.bench_workstream_90d;
create table analytics.bench_workstream_90d as
with daily as (
  select date_trunc('day', event_ts)::date as day,
         workstream,
         sum(cost_usd) as spend_usd
  from core.ops_events_clean
  group by 1,2
),
agg as (
  select workstream,
         avg(spend_usd) filter (where day >= current_date - interval '90 days') as avg_90d,
         percentile_cont(0.9) within group (order by spend_usd) as p90_alltime
  from daily
  group by workstream
)
select * from agg;

create index on analytics.bench_workstream_90d(workstream);

-- 2) Per‑day anomaly flag vs 7‑day moving average
drop table if exists analytics.ops_anomaly_daily;
create table analytics.ops_anomaly_daily as
with daily as (
  select date_trunc('day', event_ts)::date as day,
         sum(cost_usd) as total_cost_usd
  from core.ops_events_clean
  group by 1
),
stats as (
  select day, total_cost_usd,
         avg(total_cost_usd) over (order by day rows between 6 preceding and current row) as ma7,
         stddev_pop(total_cost_usd) over (order by day rows between 6 preceding and current row) as sd7
  from daily
)
select day,
       total_cost_usd,
       (case when sd7 > 0 and (total_cost_usd - ma7)/sd7 >= 2.0 then 1 else 0 end) as is_anomaly
from stats;

create index on analytics.ops_anomaly_daily(day);

-- 3) KPI view for BI (joins benchmarks + anomalies)
drop view if exists analytics.v_kpi_ops_daily;
create view analytics.v_kpi_ops_daily as
select k.day,
       k.total_events,
       k.total_cost_usd,
       k.avg_cost_usd,
       k.high_cost_events,
       k.anomaly_events as anomaly_flag
from analytics.kpi_ops_daily k
order by k.day desc;
