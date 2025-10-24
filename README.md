# Atomic Ops Portfolio – ETL + Postgres Analytics

This mini‑portfolio shows **exactly** the kind of scrappy, systems‑minded work I’d do on Day 1:
- A **Python automation script** that validates operational data, loads it into **Postgres**, and publishes weekly KPI tables.
- A **SQL analytics pack (Postgres)** that benchmarks spend, detects anomalies, and creates a tidy KPI view ready for Tableau/BI.
- Production‑friendly practices: config via env vars, idempotent loads, schema checks, data quality rules, incremental dedupe.

## Contents
- `etl_ops_pipeline.py` – Python ETL job (CSV/Parquet → Postgres) + KPI publish
- `sql/ops_analytics.sql` – Window functions, benchmarks, anomaly flags, and KPI rollups
- Suggested schedule: **weekly** (cron, Airflow, or GitHub Actions), or on‑demand

## Quick Start
1) Create Postgres objects and seed data if needed (see SQL file headers).
2) Export ENV vars and run ETL:

```bash
export PG_HOST=localhost
export PG_PORT=5432
export PG_DB=atomic_ops
export PG_USER=atomic_user
export PG_PASSWORD=***
export ATOMIC_INPUT=/path/to/input_folder  # folder with CSV/Parquet operational extracts
python etl_ops_pipeline.py --since 30d
```

3) Point Tableau/BI to `analytics.kpi_ops_daily` for dashboarding.

## What this demonstrates
- **Building internal systems** quickly (0→1), safely (validations), and clearly (docstrings, logs).
- **Hands‑on data work**: schema validation, dedupe, incremental loads, and robust SQL.
- **Operator mindset**: useful KPIs that help teams make decisions (cost/run‑rate, variance, anomalies).
