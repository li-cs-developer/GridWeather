# 📡 GridWeather

> 💡 **A local ELT pipeline that answers one question every morning: *How did yesterday's weather actually affect my energy use and commute?***

GridWeather is a **four-stage data platform** built for a single household: an **Open-Meteo weather pull** and an **Excel utility/commute log** land in **IBM Db2**, a **stored procedure** deduplicates and audits the raw layer, **dbt** transforms and tests it, and **Apache Airflow** orchestrates the whole thing daily — producing a formatted Excel report you can open with your coffee.

The project demonstrates the modern ELT pattern end-to-end on a real (not toy) database: a **Db2 Community Edition** container with three schemas (`RAW` / `STAGING` / `ANALYTICS`), a **Db2 SQL PL stored procedure** for in-database control, a **dbt Core** project running through the `ibm-dbt-db2` adapter, a **custom Airflow image** with an isolated dbt virtualenv, and a **Python exporter** that writes a pivot-ready `.xlsx` workbook — all wrapped in a `docker compose up` that runs on a single laptop.

![GridWeather Airflow DAG — graph view](docs/images/01-airflow-dag-graph.png)

<p align="center"><em>Airflow DAG — parallel ingestion feeding the SP, dbt, and export</em></p>

![GridWeather Airflow DAG — Gantt view](docs/images/02-airflow-gantt-parallel.png)

<p align="center"><em>Gantt view — the two ingestion tasks run in parallel before the SP</em></p>

![GridWeather export_to_excel task logs](docs/images/03-airflow-export-logs.png)

<p align="center"><em>Export logs — fetching 31 rows from ANALYTICS.FCT_DAILY_IMPACT and writing the workbook cleanly</em></p>

![GridWeather generated Excel report](docs/images/04-excel-report-sample.png)

<p align="center"><em>Final output — formatted Excel report combining daily weather, Heating Degree Days, energy use, and commute logs</em></p>

---

## ✨ Features

### 🌤️ Weather Ingestion
- **Open-Meteo Archive API** — free, no API key, ~5-day lag, history back to 1940
- **30-day rolling window** — pulled fresh each morning, idempotent via `row_exists()`
- **Configurable location** — `WEATHER_LAT` / `WEATHER_LON` env vars (defaults to Winnipeg, MB)
- **Heating Degree Days** — HDD base 18°C computed in staging, drives every downstream metric
- **Snowfall flag** — `has_snowfall` boolean for Snow-vs-Clear comparison

### 📊 Excel Log Ingestion
- **Two-sheet workbook** — `Energy_Usage` (kWh, gas) and `Commute_Log` (minutes, mode)
- **Merged on date** — outer join tolerates gaps on either side
- **Case-insensitive column matching** — `kWh_Used` / `kwh_used` / `KWH_USED` all work
- **Idempotent** — re-running inserts 0 new rows if dates already present

### 🧬 Db2 Stored Procedure
- **`RAW.SP_PROCESS_RAW_WEATHER()`** — SQL PL procedure written in Db2's native language
- **Deduplication** — `DELETE ... WHERE EXISTS` keeps the newest `ingested_at` per date
- **Audit logging** — writes `SUCCESS` / `FAILURE` rows into `RAW.PIPELINE_AUDIT` per call
- **Error handler** — `CONTINUE HANDLER FOR SQLEXCEPTION` logs and re-raises as SQLSTATE `75000`
- **Idempotent** — safe to call repeatedly; second call deletes 0 rows

### 🔄 dbt Transformation
- **Three models** — `stg_weather`, `stg_logs` (STAGING), `fct_daily_impact` (ANALYTICS)
- **Custom schema macro** — literal `STAGING` / `ANALYTICS` via `generate_schema_name`
- **Heating Degree Days** — `GREATEST(0, 18 - (temp_max + temp_min) / 2)`
- **Extreme commute flag** — `commute_minutes > avg * 1.20` via window function
- **kWh per HDD** — efficiency ratio joining weather severity with consumption
- **Nine data quality tests** — `unique`, `not_null`, `accepted_values` on the join key

### 🎯 Airflow Orchestration
- **Daily schedule** — `0 7 * * *` (07:00 UTC)
- **Parallel ingestion** — weather and Excel tasks run concurrently (`LocalExecutor`)
- **Retry policy per task** — 2 retries for ingestion, 1 for SP, 0 for tests
- **Subprocess-based tasks** — keeps DAG file lightweight; Airflow parses every 30s
- **`max_active_runs=1`** — no overlapping runs
- **Fail-fast on test failure** — `dbt test` stops the pipeline before export

### 📈 Excel Report
- **Four sheets** — `Daily_Impact`, `Monthly_Summary`, `Weather_Impact`, `Data_Dictionary`
- **Formatted output** — header styling, frozen top row, auto-width columns
- **Pivot-ready** — one row per date, typed columns, lowercase names
- **Snow-vs-Clear breakdown** — pre-aggregated comparison for quick insights
- **Self-documenting** — Data Dictionary explains every column

---

## 🛠️ Tech Stack

| Layer | Technology |
|-------|-----------|
| **Database** | IBM Db2 Community Edition (Docker, `icr.io/db2_community/db2`) |
| **Stored procedure** | Db2 SQL PL — `CREATE OR REPLACE PROCEDURE`, `CONTINUE HANDLER`, `SIGNAL` |
| **Weather source** | Open-Meteo Archive API (free, no key) |
| **Ingestion** | Python 3.12, `ibm_db`, `requests`, `pandas`, `openpyxl` |
| **Transformation** | dbt Core 1.11, `ibm-dbt-db2` adapter |
| **Orchestration** | Apache Airflow 2.10.5, `LocalExecutor`, Postgres metadata DB |
| **Export** | `pandas` + `openpyxl`, four-sheet workbook |
| **Containers** | Docker, Docker Compose |
| **Config** | `.env` + `python-dotenv`-style env vars passed to Airflow |

---

## 🏗️ Architecture

GridWeather follows the **ELT pattern**: raw data lands first, transformation happens in-database. Db2 is the single source of truth from the moment ingestion writes; every downstream artifact (`STAGING.STG_*`, `ANALYTICS.FCT_DAILY_IMPACT`, the `.xlsx` report) is derived and re-derivable.

### System Architecture

```
┌──────────────────────────────────────────────────────────────┐
│                      Open-Meteo API                          │
│         archive-api.open-meteo.com/v1/archive                │
└──────────────────────┬───────────────────────────────────────┘
                       │  HTTPS/JSON (no auth)
                       ▼
        ┌─────────────────────────────┐
        │  ingest_weather.py          │  Python 3.12, ibm_db
        │  ─────────────────          │
        │  - 30-day rolling window    │
        │  - row_exists() idempotency │
        │  - insert_row() + commit    │
        └─────────────┬───────────────┘
                      │
   ┌──────────────────┴──────────────────┐
   │                                     │
   ▼                                     ▼
┌──────────────────────┐     ┌──────────────────────────┐
│ personal_logs.xlsx   │     │   IBM Db2 (GWDB)         │
│ ──────────────────   │     │   ───────────────        │
│ Energy_Usage tab     │     │                          │
│ Commute_Log tab      │     │   RAW.WEATHER_DAILY      │
│                      │────▶│   RAW.ENERGY_COMMUTE     │
│ ingest_excel.py      │     │   RAW.PIPELINE_AUDIT     │
└──────────────────────┘     └────────────┬─────────────┘
                                          │
                                          ▼
                            ┌──────────────────────────┐
                            │ SP_PROCESS_RAW_WEATHER() │
                            │ ──────────────────────── │
                            │ - DELETE ... WHERE EXISTS│
                            │ - GET DIAGNOSTICS        │
                            │ - INSERT PIPELINE_AUDIT  │
                            │ - SIGNAL on failure      │
                            └────────────┬─────────────┘
                                         │
                                         ▼
                            ┌──────────────────────────┐
                            │ dbt Core (ibm-dbt-db2)   │
                            │ ──────────────────────── │
                            │ STAGING.STG_WEATHER      │
                            │ STAGING.STG_LOGS         │
                            │ ANALYTICS.FCT_DAILY_...  │
                            └────────────┬─────────────┘
                                         │
                                         ▼
                            ┌──────────────────────────┐
                            │ export_report.py         │
                            │ ──────────────────────── │
                            │ 4 sheets, formatted xlsx │
                            └──────────────────────────┘
```

### Airflow DAG — Task Graph

```
                    ┌─────────────────────┐
                    │  extract_open_meteo │  PythonOperator
                    │  (ingest_weather.py)│
                    └──────────┬──────────┘
                               │
                               ├──────────────────┐
                               │                  │
                    ┌──────────▼──────────┐       │
                    │  extract_excel_logs │       │  parallel
                    │  (ingest_excel.py)  │       │
                    └──────────┬──────────┘       │
                               │                  │
                               ▼                  │
                    ┌─────────────────────┐       │
                    │  run_db2_audit_sp   │       │
                    │  CALL SP_PROCESS_...│       │
                    └──────────┬──────────┘       │
                               │                  │
                               ▼                  │
                    ┌─────────────────────┐       │
                    │  dbt_build_models   │       │
                    │  dbt run            │       │
                    └──────────┬──────────┘       │
                               │                  │
                               ▼                  │
                    ┌─────────────────────┐       │
                    │  dbt_test_quality   │       │
                    │  dbt test           │       │
                    └──────────┬──────────┘       │
                               │                  │
                               ▼                  │
                    ┌─────────────────────┐       │
                    │  export_to_excel    │       │
                    │  export_report.py   │       │
                    └─────────────────────┘       │
                                                  │
                              (retries handled by Airflow)
```

### Data Flow — Idempotent Ingestion

```
[ Airflow triggers extract_open_meteo ]
        │
        ▼
[ PythonOperator → subprocess.run(ingest_weather.py) ]
        │
        ▼
[ get_connection() ]  ── ibm_db.connect(env vars)
        │
        ▼
[ requests.get(archive-api.open-meteo.com) ]
        │
        ├── HTTP 200 → parse daily dict
        └── HTTP 4xx/5xx → raise → task fails → retry
        │
        ▼
[ for each date: ]
        │
        ├── row_exists(RAW.WEATHER_DAILY, date)
        │        ├── True  → skipped += 1
        │        └── False → insert_row(...) + commit
        │
        ▼
[ log.info("Inserted N, skipped M") ]
```

### Data Flow — dbt Transformation

```
[ dbt run ]
        │
        ├── stg_weather.sql
        │       │  inline subquery (no CTEs — see adapter notes)
        │       ▼
        │   SELECT ... FROM (SELECT ..., ROW_NUMBER() OVER (
        │     PARTITION BY record_date ORDER BY ingested_at DESC
        │   ) rn FROM RAW.WEATHER_DAILY) x WHERE rn = 1
        │       │
        │       └── adds heating_degree_days, has_snowfall
        │
        ├── stg_logs.sql
        │       │  same dedup pattern
        │       └── adds is_extreme_commute, avg_commute_minutes
        │
        └── fct_daily_impact.sql
                │  FULL OUTER JOIN stg_weather / stg_logs
                └── adds kwh_per_heating_degree_day, weather_category
```

---

## 📁 Project Structure

```
GridWeather/
├── docker-compose.yml                  ← Db2 + Postgres + Airflow (webserver/scheduler/init)
├── Dockerfile.airflow                  ← Airflow 2.10.5 + dbt venv (isolated)
├── .env.example                        ← template (copy to .env)
├── .gitignore                          ← secrets, dbt artifacts, data/*.xlsx
├── README.md                           ← this file
├── README-phase1.md                    ← infrastructure setup
├── README-phase2.md                    ← ingestion scripts
├── README-phase3.md                    ← stored procedure
├── README-phase4.md                    ← dbt transformation
├── README-phase5.md                    ← orchestration + export
│
├── dags/
│   └── weather_energy_dag.py           ← the DAG (6 tasks, 5-task chain + parallel pair)
│
├── data/
│   ├── personal_logs.xlsx              ← your manual input (2 tabs)
│   ├── gridweather_report.xlsx         ← generated output (4 sheets)
│   └── test_report.xlsx                ← test artifact (Phase 5 verification)
│
├── dbt_project/
│   ├── dbt_project.yml                 ← project config, materializations
│   ├── profiles.yml                    ← Db2 connection (env vars, type: db2)
│   ├── macros/
│   │   ├── drop_table_if_exists.sql    ← workaround for adapter DROP limitation
│   │   └── generate_schema_name.sql    ← literal STAGING / ANALYTICS names
│   └── models/
│       ├── staging/
│       │   ├── stg_weather.sql         ← deduped + HDD + snowfall flag
│       │   └── stg_logs.sql            ← deduped + extreme commute flag
│       └── marts/
│           ├── fct_daily_impact.sql    ← full outer join + kwh_per_hdd
│           └── schema.yml              ← 9 tests (unique, not_null, accepted_values)
│
├── scripts/
│   ├── db2_utils.py                    ← shared connection + row_exists + insert_row
│   ├── ingest_weather.py               ← Open-Meteo → RAW.WEATHER_DAILY
│   ├── ingest_excel.py                 ← personal_logs.xlsx → RAW.ENERGY_COMMUTE
│   ├── make_sample_excel.py            ← generate 30-day sample workbook
│   ├── drop_dbt_tables.py              ← workaround: drop tables before dbt run
│   └── export_report.py                ← ANALYTICS → 4-sheet formatted xlsx
│
├── sql/
│   ├── 01_init_schemas.sql             ← CREATE SCHEMA RAW/STAGING/ANALYTICS + tables
│   └── 02_sp_audit_load.sql            ← CREATE PROCEDURE SP_PROCESS_RAW_WEATHER
│
└── docs/
    └── images/
        ├── 01-airflow-dag-graph.png    ← DAG graph view
        ├── 02-airflow-gantt-parallel.png ← parallel ingestion Gantt
        ├── 03-airflow-export-logs.png  ← export task logs
        └── 04-excel-report-sample.png  ← 4-sheet report screenshot
```

---

## 🚀 Quick Start

### Prerequisites

| Tool | Version | Notes |
|------|---------|-------|
| **Docker Desktop** | Latest | ≥8 GB RAM allocated (Db2 needs 2–3 GB) |
| **Ubuntu 22.04+** | LTS | Tested on Ubuntu 26.04 |
| **Ports free** | 50000, 8080 | Db2 and Airflow webserver |

### Installation

```bash
git clone https://github.com/<you>/GridWeather.git
cd GridWeather

cp .env.example .env
# Edit .env: set DB2INST1_PASSWORD and AIRFLOW_ADMIN_PASSWORD
# Defaults for WEATHER_LAT/WEATHER_LON are Winnipeg; change if you like
nano .env

mkdir -p dags scripts sql data logs
touch data/.gitkeep
```

### 🐳 Bring up the stack

```bash
docker compose build --no-cache
docker compose up -d
```

Db2 first-start takes **5–10 minutes** (instance creation is slow). Watch the health:

```bash
docker compose ps
# gridweather-db2 should be "healthy" before proceeding
```

If Db2 is still unhealthy after 10 minutes, check:
```bash
docker compose logs db2 | tail -50
```

### 🗄️ Initialize schemas and tables

```bash
docker cp sql/01_init_schemas.sql gridweather-db2:/tmp/01_init_schemas.sql
docker exec -it gridweather-db2 su - db2inst1 -c \
  "db2 connect to GWDB && db2 -tvf /tmp/01_init_schemas.sql"
```

You should see `CREATE SCHEMA` ×3, `CREATE TABLE` ×3, `COMMIT`.

### 🧬 Load the stored procedure

```bash
docker cp sql/02_sp_audit_load.sql gridweather-db2:/tmp/02_sp_audit_load.sql
docker exec -it gridweather-db2 su - db2inst1 -c \
  "db2 connect to GWDB && db2 -tvf /tmp/02_sp_audit_load.sql"
```

### 📊 Seed the sample Excel workbook

```bash
docker compose exec airflow-scheduler python /opt/airflow/scripts/make_sample_excel.py
```

This creates `data/personal_logs.xlsx` on the host with 30 days of placeholder data. Open it in Excel/LibreOffice and replace numbers with your real utility bills and commute times.

### 🚀 Run the DAG manually

```bash
docker compose exec airflow-scheduler airflow dags trigger gridweather_daily_elt
```

Watch it run:
```bash
docker compose logs -f airflow-scheduler
```

Or open **http://localhost:8080** (admin / your `AIRFLOW_ADMIN_PASSWORD`) → `gridweather_daily_elt` → Grid view.

### 📈 View the report

After the DAG completes, open:
```bash
libreoffice data/gridweather_report.xlsx
```

You should see **4 sheets**: `Daily_Impact`, `Monthly_Summary`, `Weather_Impact`, `Data_Dictionary`.

![Excel report sample](docs/images/04-excel-report-sample.png)

<p align="center"><em>The 4-sheet formatted report — Daily_Impact view</em></p>

---

## 🎮 Usage

| Action | Where |
|---|---|
| **Trigger DAG manually** | Airflow UI → DAG → ▶ Play button, or `airflow dags trigger` |
| **Pause/resume schedule** | Airflow UI → DAG → toggle top-left |
| **View task logs** | Airflow UI → task → Log tab (or `docker compose logs`) |
| **Query raw weather** | `docker exec -it gridweather-db2 su - db2inst1 -c "db2 connect to GWDB && db2 'SELECT * FROM RAW.WEATHER_DAILY FETCH FIRST 5 ROWS ONLY'"` |
| **Query audit trail** | `... db2 'SELECT * FROM RAW.PIPELINE_AUDIT ORDER BY audit_id DESC FETCH FIRST 10 ROWS ONLY'` |
| **Query final analytics** | `... db2 'SELECT * FROM ANALYTICS.FCT_DAILY_IMPACT ORDER BY date_key'` |
| **Re-run dbt manually** | `docker compose exec airflow-scheduler /home/airflow/dbt_venv/bin/dbt run --project-dir /opt/airflow/dbt_project --profiles-dir /opt/airflow/dbt_project` |
| **Re-export Excel** | `docker compose exec airflow-scheduler python /opt/airflow/scripts/export_report.py --output /opt/airflow/data/gridweather_report.xlsx` |

### To see fresh data flow through

1. Add a new row to `data/personal_logs.xlsx` with today's date (kWh, gas, commute minutes, mode)
2. Trigger the DAG manually
3. Watch `extract_excel_logs` → `run_db2_audit_sp` → `dbt_build_models` → `export_to_excel` all go green
4. Open `data/gridweather_report.xlsx` — the new date appears in `Daily_Impact`

---

## 🗄️ Database Design

GridWeather uses three logical schemas in a single Db2 database (`GWDB`).

### RAW Schema — Landing Zone

| Table | Purpose |
|-------|---------|
| `RAW.WEATHER_DAILY` | Daily weather from Open-Meteo, PK `(record_date, ingested_at)` |
| `RAW.ENERGY_COMMUTE` | Merged Excel logs, PK `(log_date, ingested_at)` |
| `RAW.PIPELINE_AUDIT` | Audit trail: one row per SP call, `audit_id` identity PK |

The `(date, ingested_at)` composite PK allows multiple rows per date — dedup happens in the SP. This is intentional: it lets you **re-ingest the same date** with new data and keep the audit history.

### STAGING Schema — Cleaned dbt Tables

| Table | Purpose |
|-------|---------|
| `STAGING.STG_WEATHER` | Deduped weather + `heating_degree_days`, `has_snowfall` |
| `STAGING.STG_LOGS` | Deduped logs + `is_extreme_commute`, `avg_commute_minutes` |

Both are `materialized='table'` (not views) because **`ibm-dbt-db2 1.0.0` does not emit `CREATE OR REPLACE VIEW`** — re-running a view model fails with `SQL0601N`. Tables drop-and-recreate correctly with the adapter's `drop_table_if_exists` macro + the `drop_dbt_tables.py` script.

### ANALYTICS Schema — Final Fact Table

| Table | Purpose |
|-------|---------|
| `ANALYTICS.FCT_DAILY_IMPACT` | Joined fact table: weather + energy + commute per date |

One row per date. Full outer join so dates present in only one source still appear.

### Stored Procedure — In-Database Control

`RAW.SP_PROCESS_RAW_WEATHER()`:

```sql
-- Pseudocode:
DELETE FROM RAW.WEATHER_DAILY w
WHERE EXISTS (
    SELECT 1 FROM RAW.WEATHER_DAILY newer
    WHERE newer.record_date = w.record_date
      AND newer.ingested_at > w.ingested_at
);
GET DIAGNOSTICS v_rows_deleted = ROW_COUNT;
SELECT COUNT(*) INTO v_rows_remaining FROM RAW.WEATHER_DAILY;
INSERT INTO RAW.PIPELINE_AUDIT VALUES ('RAW.WEATHER_DAILY', v_rows_remaining, 'SUCCESS');
```

Full source: `sql/02_sp_audit_load.sql`. Called from Airflow by `run_db2_audit_sp` (via `PythonOperator` + `ibm_db`, not `SQLExecuteQueryOperator` — see engineering decisions).

---

## 🧪 Testing

GridWeather has three layers of verification:

| Layer | Command | What it proves |
|---|---|---|
| **dbt tests** | `dbt test` (in DAG task 4) | 9 data-quality assertions on `ANALYTICS.FCT_DAILY_IMPACT` |
| **SP dedup test** | `CALL RAW.SP_PROCESS_RAW_WEATHER()` after inserting a duplicate | Stored procedure removes dupes, audit count matches |
| **Idempotency** | Run ingestion scripts twice | Second run reports `Inserted 0, skipped N` |

### dbt test breakdown

`schema.yml` declares 5 tests that expand to 9 actual assertions:

| Model | Column | Tests |
|---|---|---|
| `stg_weather` | `record_date` | `unique`, `not_null` |
| `stg_weather` | `heating_degree_days` | `not_null` |
| `stg_logs` | `log_date` | `unique`, `not_null` |
| `stg_logs` | `commute_minutes` | `not_null` |
| `fct_daily_impact` | `date_key` | `unique`, `not_null` |
| `fct_daily_impact` | `weather_category` | `accepted_values: ['Snow', 'Clear']` |

A failing test **stops the DAG** before `export_to_excel` runs — no bad data reaches the report.

### SP dedup test (manual)

```bash
# Insert a duplicate row with a newer ingested_at
docker exec -it gridweather-db2 su - db2inst1 -c "db2 connect to GWDB && db2 \"
  INSERT INTO RAW.WEATHER_DAILY
    (record_date, temp_max_c, temp_min_c, precipitation_mm, snowfall_cm, wind_max_kmh, ingested_at)
  SELECT record_date, temp_max_c, temp_min_c, precipitation_mm, snowfall_cm, wind_max_kmh,
    CURRENT TIMESTAMP
  FROM RAW.WEATHER_DAILY FETCH FIRST 1 ROWS ONLY
\""

# Confirm duplicate exists
docker exec -it gridweather-db2 su - db2inst1 -c "db2 connect to GWDB && db2 \"
  SELECT record_date, COUNT(*) FROM RAW.WEATHER_DAILY
  GROUP BY record_date HAVING COUNT(*) > 1
\""

# Run the SP
docker exec -it gridweather-db2 su - db2inst1 -c \
  "db2 connect to GWDB && db2 'CALL RAW.SP_PROCESS_RAW_WEATHER()'"

# Confirm duplicate gone
docker exec -it gridweather-db2 su - db2inst1 -c "db2 connect to GWDB && db2 \"
  SELECT record_date, COUNT(*) FROM RAW.WEATHER_DAILY
  GROUP BY record_date HAVING COUNT(*) > 1
\""
```

Expected: duplicate count goes from `1` (the grouped row) → `0` rows returned.

---

## 🏛️ Engineering Decisions

### Why Db2 (and not Postgres)

The blueprint called for IBM Db2 specifically, and it's the more interesting choice for two reasons:

1. **SQL PL stored procedures** — a real procedural language inside the database, with `CONTINUE HANDLER`, `SIGNAL`, `GET DIAGNOSTICS`. Postgres `plpgsql` is more familiar but Db2's dialect is what enterprise shops actually run.
2. **Free community edition in Docker** — `icr.io/db2_community/db2` is a full Db2 LUW instance with no license gate beyond `LICENSE=accept`.

The trade-offs are real: first-start is slow (~5 min), the 8-character database name limit bites immediately (`GWDB`, not `GRIDWEATHER`), and the dbt adapter is less mature than `dbt-postgres`. All documented in the phase READMEs.

### Why `SP_PROCESS_RAW_WEATHER` instead of deduping in dbt

dbt models could dedupe with `ROW_NUMBER() OVER (PARTITION BY record_date ORDER BY ingested_at DESC)` — and they do, as defense-in-depth. So why the SP too?

- **Bounded RAW size** — the Open-Meteo script writes 30 rows every day. Without dedup, `RAW.WEATHER_DAILY` grows by 30 rows/day forever (10,950 rows/year). The SP keeps it bounded by unique dates.
- **Durable audit trail** — `RAW.PIPELINE_AUDIT` is queryable independent of dbt state. If dbt is down, you still see when the SP last ran.
- **In-database control** — the blueprint's whole point of Phase 3 was to demonstrate SQL PL. Doing it in dbt would have skipped that.

### Why `PythonOperator` + `ibm_db` instead of `SQLExecuteQueryOperator`

`apache-airflow-providers-ibm-db2` 0.1.0 requires **`apache-airflow>=2.11.0`**, but Phase 1 pinned Airflow at **2.10.5** (a decision from the original blueprint, and unblocking dbt's Python 3.12 wheels needed it). Upgrading Airflow mid-project would have churned every dependency.

The `PythonOperator` version is 12 lines and functionally identical: connect, `ibm_db.exec_immediate(conn, "CALL ...")`, `commit`, `close`. When (if) Airflow is upgraded to 2.11+, migrating back is a 10-line change.

### Why dbt in an isolated virtualenv

`ibm-dbt-db2` requires **`dbt-core~=1.11.0`** and **`ibm_db==3.2.8`**. Airflow 2.10.5 has its own pinned dependency tree — the exact conflict that hit `apache-airflow-providers-ibm-db2` in Phase 1. Installing both in the same Python environment fails pip resolution.

The fix is a **virtualenv inside the Airflow container** (`/home/airflow/dbt_venv`), invoked by full path in `BashOperator`:

```bash
/home/airflow/dbt_venv/bin/dbt run --project-dir ... --profiles-dir ...
```

The DAG never imports `dbt` as a Python module — it shells out to the venv's `dbt` binary. This is the standard pattern for running dbt alongside Airflow and it isolates the dependency trees completely.

### Why no CTEs in dbt models

`ibm-dbt-db2 1.0.0` **cannot resolve a CTE referenced by the final `SELECT`** — it qualifies the CTE name as `DB2INST1.<cte_name>` and fails with `SQL0204N`. This bit us on `stg_weather`, then `stg_logs`, then `fct_daily_impact`. The only structure that works:

```sql
SELECT ... FROM (
    SELECT ..., ROW_NUMBER() OVER (PARTITION BY ... ORDER BY ...) AS rn
    FROM source_table
) x
WHERE rn = 1
```

One outer SELECT, one inner subquery, one alias. Every model follows this pattern. **Do not introduce `WITH` clauses without testing against this exact adapter version.**

### Why `drop_dbt_tables.py` instead of `pre_hook`

`ibm-dbt-db2 1.0.0` **does not emit `DROP TABLE` before `CREATE TABLE`** — so re-running `dbt run` on a table model fails with `SQL0601N "object already exists"`. The blueprint's standard fix is a `pre_hook`:

```yaml
{{ config(pre_hook="DROP TABLE IF EXISTS ...") }}
```

But `pre_hook` (both macro and string form) failed in testing on this adapter. The working solution is a **separate Python script** (`drop_dbt_tables.py`) that runs `DROP TABLE ... IF EXISTS` for all three target tables before `dbt run`:

```bash
python /opt/airflow/scripts/drop_dbt_tables.py && dbt run ...
```

The DAG's `dbt_build_models` task prepends this command. Ugly but reliable; if the adapter ever fixes the DROP emission, this script becomes a no-op that's safe to remove.

### Why `threads: 1` in dbt `profiles.yml`

Two reasons:

1. **`ibm-dbt-db2 1.0.0` connection pool exhaustion** — `threads: 4` occasionally hit `SQL30081N` (connection refused / timeout) when all four threads opened connections simultaneously on the first run.
2. **Model dependency order** — `fct_daily_impact` depends on both staging models. With 3 models and a serial adapter, parallelism gains nothing.

This is a conservative default. For larger projects with 20+ models, raising it back to 2–4 would help. For 3 models, serial is fine.

### Why lowercase columns in `export_report.py`

`ibm_db_dbi` returns Db2 column names **in uppercase** (`DATE_KEY`, `TEMP_MAX_C`, ...) regardless of how they were defined in SQL. Downstream pandas code expects lowercase (`df["date_key"]`). The exporter does:

```python
df.columns = [c.lower() for c in df.columns]
```

immediately after `pd.read_sql()`. This is a `ibm_db_dbi` quirk, not a bug — the cursor's `description` field is uppercase per the Db2 spec.

### Why a full outer join in `fct_daily_impact`

The blueprint said left join from weather. Using **full outer** instead is more robust for a personal tracker:

- Excel rows for days where Open-Meteo failed still appear (weather columns null, energy columns filled)
- Weather days where you forgot to log still appear (energy columns null)

The downstream `kwh_per_heating_degree_day` guards with `case when heating_degree_days > 0` so null weather doesn't produce divide-by-zero.

---

## 🤖 AI-Assisted Development

AI tools (Claude, Gemini) were used throughout development to accelerate scaffolding and support learning. Effective uses included:

- **Architecture design** — the ELT pattern, the three-schema separation, and the decision to use Db2 SQL PL for the SP were discussed and refined before any code was written.
- **Adapter workarounds** — the `ibm-dbt-db2 1.0.0` CTE resolution issue, the missing `DROP TABLE` emission, and the `pre_hook` failure were all diagnosed iteratively. The `drop_dbt_tables.py` workaround and the inline-subquery model pattern were AI-surfaced.
- **Db2-specific gotchas** — the 8-character database name limit (`GRIDWEATHER` → `GWDB`), the `fetch_tuple()` return-`False`-not-`None` bug in `row_exists()`, and the `libaio1` (not `libaio1t64`) Debian 12 package name were all AI-assisted diagnoses.
- **Dependency isolation** — the decision to put dbt in a virtualenv inside the Airflow container (rather than upgrading Airflow) was the result of a comparison of three approaches.
- **Idempotency patterns** — `row_exists()`, `drop_table_if_exists`, and `SP_PROCESS_RAW_WEATHER()`'s re-runnable design all follow a "run it as many times as you want" shape that AI surfaced as a pattern.
- **Documentation** — this README and the five `README-phase*.md` files were drafted with AI assistance and reviewed for accuracy.

---

## 🖥️ Compatibility

| | |
|---|---|
| ✅ **Tested** | Ubuntu 26.04 LTS, Docker Desktop, 32 GB RAM |
| ⚠️ **Not tested** | macOS (Docker should work; Airflow container is Linux-only), Windows WSL2 (needs ≥8 GB Docker RAM) |
| 🟣 **Db2** | Community Edition 11.5.x (image `icr.io/db2_community/db2`) |
| 🟣 **Airflow** | 2.10.5-python3.12 (pinned; higher versions require provider upgrades) |
| 🟣 **dbt** | Core 1.11.x + `ibm-dbt-db2` 1.0.0 |

---

## 🐛 Troubleshooting

### Db2

**Symptom:** `SQL1001N "GRIDWEATHER" is not a valid database name`.

**Cause:** Db2 database names are limited to **8 characters**. `GRIDWEATHER` is 11.

**Fix:** Use `GWDB` (or any 8-char name). Already applied in `.env.example`. If you've already pulled a `.env` with `GRIDWEATHER`, change `DB2_DB_NAME=GWDB`.

**Symptom:** `docker compose up` hangs at `db2` healthcheck for >10 min.

**Cause:** Db2 first-time instance creation takes 5–10 min. The healthcheck `start_period` must be long enough (600s in current `docker-compose.yml`).

**Fix:** Wait. If still unhealthy after 15 min, check logs:
```bash
docker compose logs db2 | tail -100
```
Most common cause: insufficient RAM. Allocate ≥8 GB to Docker Desktop.

**Symptom:** Healthcheck times out but Db2 is actually running.

**Fix:** Increase `start_period` in `docker-compose.yml` (currently `600s`) to `900s` and `retries: 20` → `30`.

**Symptom:** `docker exec ... db2 connect to GWDB` returns "SQL1031N The database directory cannot be found".

**Cause:** You ran `docker compose down -v` (which wiped the db2-data volume) after the DB was created, but the container wasn't recreated.

**Fix:** The Db2 container's healthcheck runs `db2 connect to GWDB` — if the DB is missing, the container will be marked unhealthy. Either re-run `docker compose up -d db2` (Db2 creates `DBNAME` on first start), or manually:
```bash
docker exec -it gridweather-db2 su - db2inst1 -c "db2 create database GWDB"
```

### Airflow

**Symptom:** DAG doesn't appear in `airflow dags list`.

**Cause:** Import error in `dags/weather_energy_dag.py`. The DAG file must be syntactically valid Python and all imports must resolve at parse time.

**Fix:** 
```bash
docker compose exec airflow-scheduler airflow dags list-import-errors
```
Look for `weather_energy_dag.py` in the output. Fix and the scheduler auto-reloads within ~30 s.

**Symptom:** `dbt_build_models` fails with `SQL0601N "object already exists"`.

**Cause:** `drop_dbt_tables.py` didn't run, or the drop failed silently. The script swallows per-table errors — check if the tables exist:
```bash
docker exec -it gridweather-db2 su - db2inst1 -c \
  "db2 connect to GWDB && db2 'SELECT TABNAME FROM SYSCAT.TABLES WHERE TABSCHEMA IN (''STAGING'',''ANALYTICS'')'"
```

**Fix:** Re-run the DAG. If it still fails, run `drop_dbt_tables.py` manually:
```bash
docker compose exec airflow-scheduler python /opt/airflow/scripts/drop_dbt_tables.py
docker compose exec airflow-scheduler /home/airflow/dbt_venv/bin/dbt run \
  --project-dir /opt/airflow/dbt_project \
  --profiles-dir /opt/airflow/dbt_project
```

**Symptom:** `dbt_test_quality` fails with `unique` on `date_key`.

**Cause:** Duplicates in `ANALYTICS.FCT_DAILY_IMPACT`. The staging models use `ROW_NUMBER() OVER (PARTITION BY ...)` to dedupe, so this shouldn't happen unless the dedup was removed.

**Fix:** Check the compiled SQL:
```bash
docker compose exec airflow-scheduler ls /opt/airflow/dbt_project/target/compiled/gridweather/models/staging/
docker compose exec airflow-scheduler cat /opt/airflow/dbt_project/target/compiled/gridweather/models/staging/stg_weather.sql
```
The compiled SQL should have `ROW_NUMBER() OVER (PARTITION BY ...)` in an inline subquery.

### Ingestion

**Symptom:** `ingest_weather.py` reports `Inserted 0, skipped 30` every run.

**Cause:** Correct behavior on a re-run — `row_exists()` returns `True` for all dates because they're already present.

**Fix:** If you want to force a re-ingest, delete the RAW rows first:
```bash
docker exec -it gridweather-db2 su - db2inst1 -c \
  "db2 connect to GWDB && db2 'DELETE FROM RAW.WEATHER_DAILY'"
```
Then re-run the DAG.

**Symptom:** `ingest_weather.py` reports `Inserted 30, skipped 0` **every** run (not just first).

**Cause:** The `fetch_tuple()` return value bug (Phase 2 fix). Originally `return row is not None` was always `True` because `fetch_tuple()` returns `False` (a bool), not `None`. The correct form is `return bool(row)`.

**Fix:** Confirm `db2_utils.py` has `return bool(row)` in `row_exists()`.

**Symptom:** `ingest_excel.py` fails with `KeyError: 'Date'`.

**Cause:** Your `personal_logs.xlsx` has column names like `date` (lowercase) or `DATE` (all caps), and the script's `_to_date_str` assumes `Date`.

**Fix:** The script's rename maps handle common variants (`kWh_Used`, `KWH_USED`, `kwh_used`). Add your specific column name to the `rename` dict in `ingest_excel.py` `load_sheets()`.

**Symptom:** `ingest_excel.py` reports "Loaded N merged rows" but `N` is 0.

**Cause:** The two sheets (`Energy_Usage` and `Commute_Log`) have different date sets and the merge produces empty output.

**Fix:** Verify both sheets have overlapping dates:
```python
import pandas as pd
e = pd.read_excel("data/personal_logs.xlsx", sheet_name="Energy_Usage")
c = pd.read_excel("data/personal_logs.xlsx", sheet_name="Commute_Log")
print("Energy dates:", e["Date"].min(), "->", e["Date"].max())
print("Commute dates:", c["Date"].min(), "->", c["Date"].max())
```

### Export

**Symptom:** `export_report.py` fails with `KeyError: 'date_key'` (lowercase) after `pd.read_sql`.

**Cause:** `ibm_db_dbi` returns Db2 column names **in uppercase** regardless of SQL. The `df.columns = [c.lower() for c in df.columns]` fix (Phase 5) handles this — if it's missing, downstream references to `date_key` fail.

**Fix:** Confirm `scripts/export_report.py` has the lowercase normalization in `query_daily()`:
```python
df = pd.read_sql(sql, pconn)
df.columns = [c.lower() for c in df.columns]
```

**Symptom:** `export_report.py` writes a workbook with 0 rows in `Daily_Impact`.

**Cause:** `ANALYTICS.FCT_DAILY_IMPACT` is empty. Either the DAG hasn't run `dbt_build_models` yet, or the source tables are empty.

**Fix:** Check:
```bash
docker exec -it gridweather-db2 su - db2inst1 -c \
  "db2 connect to GWDB && db2 'SELECT COUNT(*) FROM ANALYTICS.FCT_DAILY_IMPACT'"
```
If 0, run the DAG manually.

---

## 🔒 Security Notes

- **Db2 password is in `.env` only.** `.gitignore` excludes `.env`; only `.env.example` is committed. Never commit `.env`.
- **Airflow admin password is in `.env` only.** Same pattern.
- **Db2 container is not exposed to the internet.** Port 50000 is mapped to localhost only via Docker Desktop's default binding.
- **Airflow webserver requires login.** Default `admin` user + your `AIRFLOW_ADMIN_PASSWORD`. For any multi-user deployment, switch to LDAP/OAuth — the default is fine for a single-user local tracker.
- **No API keys or secrets are stored in the DAG file.** All secrets come from `docker-compose.yml` environment variables, which are interpolated from `.env`.
- **The Open-Meteo API requires no key.** Archive endpoint is free and unauthenticated. Nothing to protect.
- **Excel output is written to `data/`, which is bind-mounted to the host.** Anyone with filesystem access to the project directory can read it. For sensitive utility data, treat the project directory as sensitive.

---

## 📊 What This Project Demonstrates

For anyone reading the code:

- **Db2 SQL PL stored procedures** — `CREATE OR REPLACE PROCEDURE`, `CONTINUE HANDLER FOR SQLEXCEPTION`, `SIGNAL`, `GET DIAGNOSTICS`, `COMMIT` inside procedures
- **Db2-specific idioms** — `SYSCAT.ROUTINES` introspection, `db2 -tvf` vs `db2 -td@` parsing, 8-character database name limit, `CURRENT TIMESTAMP` defaults
- **Modern ELT pattern** — raw → staging → analytics, with transformation in-database
- **dbt Core project structure** — `dbt_project.yml`, `profiles.yml`, custom schema macro, model tests, `ref()` cross-references
- **dbt adapter workarounds** — CTE resolution issue, missing `DROP TABLE` emission, `pre_hook` failure, all with documented fixes
- **Apache Airflow orchestration** — DAG construction, `PythonOperator` for subprocess tasks, `BashOperator` for dbt, `LocalExecutor`, per-task retry policy
- **Dependency isolation** — dbt virtualenv inside an Airflow container to avoid pip resolution conflicts
- **Idempotent everything** — `row_exists()`, `drop_table_if_exists`, `SP_PROCESS_RAW_WEATHER` — all safe to run repeatedly
- **Python data engineering** — `ibm_db` connection management, `pandas` merging, `openpyxl` formatting, subprocess execution from Airflow
- **Multi-sheet Excel reporting** — pivot-ready output with formatting, freeze panes, auto-width columns, data dictionary
- **Five-phase project structure** — each `README-phase*.md` documents that phase's setup, verification, and troubleshooting independently
- **Real-world Docker orchestration** — multi-service compose with healthchecks, depends_on conditions, named volumes, build arguments
- **Comprehensive troubleshooting** — this README documents every real issue encountered during development, not invented ones

---

## 🙏 Acknowledgments

- **[Open-Meteo](https://open-meteo.com/)** — free archive weather API, no key required
- **[IBM Db2 Community Edition](https://www.ibm.com/products/db2/community-edition)** — the Docker image that made this project possible
- **[dbt Core](https://www.getdbt.com/)** + **[ibm-dbt-db2](https://github.com/IBM/dbt-db2)** — the transformation layer
- **[Apache Airflow](https://airflow.apache.org/)** — the orchestration layer
- The five phase READMEs (`README-phase1.md` through `README-phase5.md`) capture the setup details in much greater depth than this overview — read them if you're building something similar.

---

## 📄 License

MIT — see [LICENSE](LICENSE).