# 📡 GridWeather

> 💡 **A local ELT pipeline that answers one question every morning: *How did yesterday's weather actually affect my energy use and commute?***

GridWeather is a **four-stage data platform** built for a single household: an **Open-Meteo weather pull** and an **Excel utility/commute log** land in **IBM Db2**, a **stored procedure** deduplicates and audits the raw layer, **dbt** transforms and tests it, and **Apache Airflow** orchestrates the whole thing daily — producing a formatted Excel report you can open with your coffee.

The project demonstrates the modern ELT pattern end-to-end on a real (not toy) database: a **Db2 Community Edition** container with three schemas (`RAW` / `STAGING` / `ANALYTICS`), a **Db2 SQL PL stored procedure** for in-database control, **four Db2 triggers** for data guardrails and audit, a **dbt Core** project running through the `ibm-dbt-db2` adapter, a **custom Airflow image** with an isolated dbt virtualenv, and a **Python exporter** that writes a pivot-ready `.xlsx` workbook — all wrapped in a `docker compose up` that runs on a single laptop.

![GridWeather Airflow DAG — graph view](docs/images/01-airflow-dag-graph.png)

<p align="center"><em>Airflow DAG — parallel ingestion feeding the SP, dbt, and export</em></p>

![GridWeather Airflow DAG — Gantt view](docs/images/02-airflow-gantt-parallel.png)

<p align="center"><em>Gantt view — the two ingestion tasks run in parallel before the SP</em></p>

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

### 🛡️ Data Guardrail Triggers
- **BEFORE INSERT validation** on both RAW tables — blocks physically impossible weather and negative Excel values
- **AFTER INSERT audit** on both RAW tables — one audit row per inserted row, no explicit audit code in Python
- **Row-level enforcement** — validation triggers use `FOR EACH ROW`, audit triggers use `FOR EACH ROW` (Db2 rejects statement-level transition-table aggregates — see engineering notes)
- **`source` column** — `RAW.PIPELINE_AUDIT.source` distinguishes `SP_PROCESS_RAW_WEATHER` / `TRIGGER_WEATHER_INGEST` / `TRIGGER_EXCEL_INGEST`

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
| **Triggers** | Db2 — `BEFORE INSERT` / `AFTER INSERT`, `FOR EACH ROW`, `SIGNAL SQLSTATE` |
| **Weather source** | Open-Meteo Archive API (free, no key) |
| **Ingestion** | Python 3.12, `ibm_db`, `requests`, `pandas`, `openpyxl` |
| **Transformation** | dbt Core 1.11, `ibm-dbt-db2` adapter |
| **Orchestration** | Apache Airflow 2.10.5, `LocalExecutor`, Postgres metadata DB |
| **Export** | `pandas` + `openpyxl`, four-sheet workbook |
| **Containers** | Docker, Docker Compose |
| **Config** | `.env` + env vars passed to Airflow |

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
        ┌───────────────────────────────┐
        │  ingest_weather.py            │  Python 3.12, ibm_db
        │  ─────────────────            │
        │  - 30-day rolling window      │
        │  - row_exists() idempotency   │
        │  - insert_row() + commit      │
        └─────────────┬─────────────────┘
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
                              ┌───────────┴───────────┐
                              │  BEFORE INSERT        │
                              │  validation triggers  │
                              │  (reject bad rows)    │
                              └───────────┬───────────┘
                                          │
                              ┌───────────┴───────────┐
                              │  AFTER INSERT         │
                              │  audit triggers       │
                              │  (one row per insert) │
                              └───────────┬───────────┘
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

### Data Flow — Idempotent Ingestion with Trigger Guardrails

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
        │                │
        │                ├── BEFORE INSERT trigger validates
        │                │   ├── bad data  → SIGNAL → task fails
        │                │   └── valid     → row inserted
        │                │                    │
        │                │                    ▼
        │                │           AFTER INSERT trigger logs audit row
        │                │           (one row per insert)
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
│
├── dags/
│   └── weather_energy_dag.py           ← the DAG (6 tasks, parallel pair + serial chain)
│
├── data/
│   ├── personal_logs.xlsx              ← your manual input (2 tabs)
│   ├── gridweather_report.xlsx         ← generated output (4 sheets)
│   └── test_report.xlsx                ← test artifact (can delete)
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
│   ├── 02_sp_audit_load.sql            ← CREATE PROCEDURE SP_PROCESS_RAW_WEATHER
│   └── 03_triggers.sql                 ← validation + audit triggers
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

### 🛡️ Load the triggers

`03_triggers.sql` uses `@` as the statement terminator (needed because trigger bodies contain `;`). Use `-td@`:

```bash
docker cp sql/03_triggers.sql gridweather-db2:/tmp/03_triggers.sql
docker exec -it gridweather-db2 su - db2inst1 -c \
  "db2 connect to GWDB && db2 -td@ -f /tmp/03_triggers.sql"
```

Expected: four `CREATE TRIGGER` confirmations.

Verify the triggers exist:
```bash
docker exec -it gridweather-db2 su - db2inst1 -c \
  "db2 connect to GWDB && db2 \"
  SELECT TRIGNAME, TABNAME, TRIGTIME, TRIGEVENT
  FROM SYSCAT.TRIGGERS
  WHERE TRIGSCHEMA = 'RAW'
  ORDER BY TRIGNAME
\""
```

Expected: 4 rows — `TRG_WEATHER_VALIDATE`, `TRG_ENERGY_VALIDATE`, `TRG_WEATHER_AUDIT`, `TRG_ENERGY_AUDIT`.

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
| **Query audit trail** | `... db2 'SELECT source, status, COUNT(*) FROM RAW.PIPELINE_AUDIT GROUP BY source, status'` |
| **Query final analytics** | `... db2 'SELECT * FROM ANALYTICS.FCT_DAILY_IMPACT ORDER BY date_key'` |
| **Re-run dbt manually** | `docker compose exec airflow-scheduler /home/airflow/dbt_venv/bin/dbt run --project-dir /opt/airflow/dbt_project --profiles-dir /opt/airflow/dbt_project` |
| **Re-export Excel** | `docker compose exec airflow-scheduler python /opt/airflow/scripts/export_report.py --output /opt/airflow/data/gridweather_report.xlsx` |

### To see fresh data flow through

1. Add a new row to `data/personal_logs.xlsx` with today's date (kWh, gas, commute minutes, mode)
2. Trigger the DAG manually
3. Watch `extract_excel_logs` → `run_db2_audit_sp` → `dbt_build_models` → `export_to_excel` all go green
4. Open `data/gridweather_report.xlsx` — the new date appears in `Daily_Impact`
5. Query `RAW.PIPELINE_AUDIT WHERE source = 'TRIGGER_EXCEL_INGEST'` — the new row is there

---

## 🗄️ Database Design

GridWeather uses three logical schemas in a single Db2 database (`GWDB`).

### RAW Schema — Landing Zone

| Table | Purpose |
|-------|---------|
| `RAW.WEATHER_DAILY` | Daily weather from Open-Meteo, PK `(record_date, ingested_at)` |
| `RAW.ENERGY_COMMUTE` | Merged Excel logs, PK `(log_date, ingested_at)` |
| `RAW.PIPELINE_AUDIT` | Audit trail: SP calls + trigger audit rows. `source` column distinguishes origin |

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
INSERT INTO RAW.PIPELINE_AUDIT
    (table_name, rows_processed, status, source)
VALUES
    ('RAW.WEATHER_DAILY', v_rows_remaining, 'SUCCESS', 'SP_PROCESS_RAW_WEATHER');
```

Full source: `sql/02_sp_audit_load.sql`. Called from Airflow by `run_db2_audit_sp` (via `PythonOperator` + `ibm_db`, not `SQLExecuteQueryOperator` — see engineering decisions).

### Triggers — Data Guardrails

Four triggers live in `sql/03_triggers.sql`. Two enforce invariants (validation), two record events (audit).

| Trigger | Type | Table | Purpose |
|---------|------|-------|---------|
| `TRG_WEATHER_VALIDATE` | BEFORE INSERT, FOR EACH ROW | `RAW.WEATHER_DAILY` | Reject physically impossible weather |
| `TRG_ENERGY_VALIDATE` | BEFORE INSERT, FOR EACH ROW | `RAW.ENERGY_COMMUTE` | Reject negative values, future dates |
| `TRG_WEATHER_AUDIT` | AFTER INSERT, FOR EACH ROW | `RAW.WEATHER_DAILY` | One audit row per inserted weather row |
| `TRG_ENERGY_AUDIT` | AFTER INSERT, FOR EACH ROW | `RAW.ENERGY_COMMUTE` | One audit row per inserted Excel row |

**Validation rules — weather:**

| Condition | SQLSTATE | Message |
|-----------|----------|---------|
| `temp_max_c < temp_min_c` | `75001` | `temp_max_c must be >= temp_min_c` |
| `temp_max_c > 60` or `< -60` | `75002` | out of physical range |
| `temp_min_c > 60` or `< -60` | `75003` | out of physical range |
| `precipitation_mm < 0` | `75004` | must be `>= 0` |
| `snowfall_cm < 0` | `75005` | must be `>= 0` |
| `wind_max_kmh < 0` | `75006` | must be `>= 0` |
| `record_date > CURRENT DATE + 1 DAY` | `75007` | too far in the future |

**Validation rules — Excel:**

| Condition | SQLSTATE | Message |
|-----------|----------|---------|
| `kwh_used < 0` | `75101` | must be `>= 0` |
| `gas_m3 < 0` | `75102` | must be `>= 0` |
| `commute_minutes < 0` or `> 1440` | `75103` | must be in `[0, 1440]` |
| `log_date > CURRENT DATE` | `75104` | cannot be in the future |

**Why triggers and not application code?**
The guardrails should hold even if someone inserts into Db2 directly (e.g. via DBeaver). The Python scripts could be bypassed; a `BEFORE INSERT` trigger cannot.

**Why row-level audit instead of statement-level?**
The original plan called for `AFTER INSERT ... FOR EACH STATEMENT` with a `NEW_TABLE` transition table. Db2 rejects that with `SQL0696N reason code 4` — **transition tables cannot be referenced by aggregates, subqueries, or cursor declarations in the trigger body**. The row-level `FOR EACH ROW` variant works and writes one audit row per inserted row.

Trade-off: with `ingest_weather.py` inserting 30 rows one at a time (one statement per row), row-level and statement-level produce the same 30 audit rows. If ingestion is ever refactored to `executemany()` (one statement for 30 rows), row-level still works but writes 30 audit rows; statement-level would write 1. Row-level is what the current adapter supports, so it's the pragmatic choice.

**What triggers deliberately don't do:**
- **No transformation** — HDD and `kwh_per_heating_degree_day` are computed in dbt, not triggers. If a trigger computed HDD on insert, dbt's `stg_weather` would be redundant and untestable.
- **No dedup** — that's the SP's job (Phase 3). A dedup trigger would make the SP dead code and remove the DAG's observability.
- **No writes to STAGING or ANALYTICS** — dbt owns those schemas. A trigger writing there would cause "unknown table owner" errors on `dbt run`.
- **No SP call after insert** — that would double-invoke the SP (Airflow's `run_db2_audit_sp` task already calls it explicitly).

**The rule**: triggers enforce invariants (validation) and observe events (audit). They do not transform.

**How to test a validation trigger:**

```bash
# Insert impossible weather — expect SQLSTATE 75001
docker exec -it gridweather-db2 su - db2inst1 -c "db2 connect to GWDB && db2 \"
  INSERT INTO RAW.WEATHER_DAILY
    (record_date, temp_max_c, temp_min_c, precipitation_mm, snowfall_cm, wind_max_kmh, ingested_at)
  VALUES ('2025-06-15', -10, 5, 0, 0, 10, CURRENT TIMESTAMP)
\""
```

```bash
# Insert negative kWh — expect SQLSTATE 75101
docker exec -it gridweather-db2 su - db2inst1 -c "db2 connect to GWDB && db2 \"
  INSERT INTO RAW.ENERGY_COMMUTE
    (log_date, kwh_used, gas_m3, commute_minutes, transport_mode, notes, ingested_at)
  VALUES ('2025-06-15', -5.0, 3.0, 30, 'Car', 'test', CURRENT TIMESTAMP)
\""
```

**How to inspect the audit trail by source:**

```bash
docker exec -it gridweather-db2 su - db2inst1 -c "db2 connect to GWDB && db2 \"
  SELECT source, status, COUNT(*) AS n, SUM(rows_processed) AS rows
  FROM RAW.PIPELINE_AUDIT
  GROUP BY source, status
  ORDER BY source
\""
```

Expected after one DAG run (with ~30 rows per source):

```
SOURCE                    STATUS    N    ROWS
SP_PROCESS_RAW_WEATHER    SUCCESS   1    30
TRIGGER_EXCEL_INGEST      SUCCESS   30   30
TRIGGER_WEATHER_INGEST    SUCCESS   30   30
```

---

## 🧪 Testing

GridWeather has four layers of verification:

| Layer | Command | What it proves |
|---|---|---|
| **Trigger validation** | Insert impossible weather / negative kWh | `BEFORE INSERT` triggers reject bad data |
| **Trigger audit** | Query `RAW.PIPELINE_AUDIT WHERE source LIKE 'TRIGGER_%'` | `AFTER INSERT` triggers fire per row |
| **SP dedup test** | Insert a duplicate, call SP, confirm removal | Stored procedure removes dupes |
| **dbt tests** | `dbt test` (in DAG task 4) | 9 data-quality assertions on `ANALYTICS.FCT_DAILY_IMPACT` |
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

The trade-offs are real: first-start is slow (~5 min), the 8-character database name limit bites immediately (`GWDB`, not `GRIDWEATHER`), and the dbt adapter is less mature than `dbt-postgres`. All documented in the troubleshooting section.

### Why `SP_PROCESS_RAW_WEATHER` instead of deduping in dbt

dbt models could dedupe with `ROW_NUMBER() OVER (PARTITION BY record_date ORDER BY ingested_at DESC)` — and they do, as defense-in-depth. So why the SP too?

- **Bounded RAW size** — the Open-Meteo script writes 30 rows every day. Without dedup, `RAW.WEATHER_DAILY` grows by 30 rows/day forever (10,950 rows/year). The SP keeps it bounded by unique dates.
- **Durable audit trail** — `RAW.PIPELINE_AUDIT` is queryable independent of dbt state. If dbt is down, you still see when the SP last ran.
- **In-database control** — the blueprint's whole point of the SP phase was to demonstrate SQL PL. Doing it in dbt would have skipped that.

### Why `PythonOperator` + `ibm_db` instead of `SQLExecuteQueryOperator`

`apache-airflow-providers-ibm-db2` 0.1.0 requires **`apache-airflow>=2.11.0`**, but the project pins Airflow at **2.10.5** (a decision from the original blueprint, and unblocking dbt's Python 3.12 wheels needed it). Upgrading Airflow mid-project would have churned every dependency.

The `PythonOperator` version is 12 lines and functionally identical: connect, `ibm_db.exec_immediate(conn, "CALL ...")`, `commit`, `close`. When (if) Airflow is upgraded to 2.11+, migrating back is a 10-line change.

### Why dbt in an isolated virtualenv

`ibm-dbt-db2` requires **`dbt-core~=1.11.0`** and **`ibm_db==3.2.8`**. Airflow 2.10.5 has its own pinned dependency tree — the exact conflict that hit `apache-airflow-providers-ibm-db2`. Installing both in the same Python environment fails pip resolution.

The fix is a **virtualenv inside the Airflow container** (`/home/airflow/dbt_venv`), invoked by full path in `BashOperator`:

```bash
/home/airflow/dbt_venv/bin/dbt run --project-dir ... --profiles-dir ...
```

The DAG never imports `dbt` as a Python module — it shells out to the venv's `dbt` binary. This is the standard pattern for running dbt alongside Airflow and it isolates the dependency trees completely.

### Why no CTEs in dbt models

`ibm-dbt-db2 1.0.0` **cannot resolve a CTE referenced by the final `SELECT`** — it qualifies the CTE name as `DB2INST1.<cte_name>` and fails with `SQL0204N`. The only structure that works:

```sql
SELECT ... FROM (
    SELECT ..., ROW_NUMBER() OVER (PARTITION BY ... ORDER BY ...) AS rn
    FROM source_table
) x
WHERE rn = 1
```

One outer SELECT, one inner subquery, one alias. Every model follows this pattern. **Do not introduce `WITH` clauses without testing against this exact adapter version.**

### Why `drop_dbt_tables.py` instead of `pre_hook`

`ibm-dbt-db2 1.0.0` **does not emit `DROP TABLE` before `CREATE TABLE`** — so re-running `dbt run` on a table model fails with `SQL0601N "object already exists"`. The blueprint's standard fix is a `pre_hook`, but both macro and string forms failed in testing on this adapter.

The working solution is a **separate Python script** (`drop_dbt_tables.py`) that runs `DROP TABLE ... IF EXISTS` for all three target tables before `dbt run`. The DAG's `dbt_build_models` task prepends this command. Ugly but reliable; if the adapter ever fixes the DROP emission, this script becomes a no-op that's safe to remove.

### Why `threads: 1` in dbt `profiles.yml`

Two reasons:

1. **`ibm-dbt-db2 1.0.0` connection pool exhaustion** — `threads: 4` occasionally hit `SQL30081N` (connection refused / timeout) when all four threads opened connections simultaneously.
2. **Model dependency order** — `fct_daily_impact` depends on both staging models. With 3 models and a serial adapter, parallelism gains nothing.

This is a conservative default. For larger projects with 20+ models, raising it back to 2–4 would help.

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

### Why triggers for validation and audit (and not application code)

**Guardrails belong in the database.** The Python scripts could be bypassed — DBeaver, a manual `INSERT`, a future batch loader. A `BEFORE INSERT` trigger cannot be bypassed. And the trigger raises `SIGNAL SQLSTATE` with a clear message, which propagates to the Python `insert_row()` as a `RuntimeError`, which Airflow surfaces in the task log. The failure points directly at the bad column, not at a downstream dbt test.

**Audit belongs in the database.** The `AFTER INSERT` trigger writes to `PIPELINE_AUDIT` without any Python code. The Python scripts don't need to know the audit table exists — they just insert into `RAW.*` and the trigger handles logging. This means manual `INSERT`s via DBeaver are audited too.

**Row-level, not statement-level, because Db2 doesn't allow it otherwise.** `SQL0696N reason code 4` — transition tables cannot be referenced by aggregates, subqueries, or cursor declarations in a trigger body. The row-level variant is what the adapter supports; it writes one audit row per inserted row, which is a bit noisy for a 30-row batch but functionally correct. If ingestion is ever refactored to `executemany()` (one statement for the batch), row-level still works but writes 30 audit rows; a statement-level trigger would write 1. That would be worth revisiting at that point.

**The `source` column** distinguishes origin: `SP_PROCESS_RAW_WEATHER` vs `TRIGGER_WEATHER_INGEST` vs `TRIGGER_EXCEL_INGEST`. Query `SELECT source, status, COUNT(*) FROM RAW.PIPELINE_AUDIT GROUP BY source, status` for a per-source breakdown.

---

## 🤖 AI-Assisted Development

AI tools (Claude, Gemini) were used throughout development to accelerate scaffolding and support learning. Effective uses included:

- **Architecture design** — the ELT pattern, the three-schema separation, and the decision to use Db2 SQL PL for the SP were discussed and refined before any code was written.
- **Adapter workarounds** — the `ibm-dbt-db2 1.0.0` CTE resolution issue, the missing `DROP TABLE` emission, and the `pre_hook` failure were all diagnosed iteratively. The `drop_dbt_tables.py` workaround and the inline-subquery model pattern were AI-surfaced.
- **Db2-specific gotchas** — the 8-character database name limit (`GRIDWEATHER` → `GWDB`), the `fetch_tuple()` return-`False`-not-`None` bug in `row_exists()`, the `libaio1` (not `libaio1t64`) Debian 12 package name, and the `SQL0696N` transition-table restriction on statement-level triggers were all AI-assisted diagnoses.
- **Dependency isolation** — the decision to put dbt in a virtualenv inside the Airflow container (rather than upgrading Airflow) was the result of a comparison of three approaches.
- **Idempotency patterns** — `row_exists()`, `drop_table_if_exists`, `SP_PROCESS_RAW_WEATHER()`'s re-runnable design, and the triggers' `SIGNAL`-based rejection all follow a "run it as many times as you want" shape that AI surfaced as a pattern.
- **Documentation** — this README was drafted with AI assistance and reviewed for accuracy.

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

**Fix:** Use `GWDB` (or any 8-char name). Already applied in `.env.example`.

**Symptom:** `docker compose up` hangs at `db2` healthcheck for >10 min.

**Cause:** Db2 first-time instance creation takes 5–10 min. The healthcheck `start_period` must be long enough (600s in current `docker-compose.yml`).

**Fix:** Wait. If still unhealthy after 15 min, check logs:
```bash
docker compose logs db2 | tail -100
```
Most common cause: insufficient RAM. Allocate ≥8 GB to Docker Desktop.

**Symptom:** `docker exec ... db2 connect to GWDB` returns "SQL1031N The database directory cannot be found".

**Cause:** You ran `docker compose down -v` (which wiped the db2-data volume) after the DB was created.

**Fix:** The Db2 container's healthcheck runs `db2 connect to GWDB` — if the DB is missing, the container will be marked unhealthy. Re-run `docker compose up -d db2` (Db2 creates `DBNAME` on first start), or manually:
```bash
docker exec -it gridweather-db2 su - db2inst1 -c "db2 create database GWDB"
```

### Triggers

**Symptom:** `SQL0696N reason code 4` when loading `03_triggers.sql`.

**Cause:** You're trying to use `FOR EACH STATEMENT` with a `NEW_TABLE` transition table and an aggregate like `SELECT COUNT(*) FROM nt`. Db2 rejects this — transition tables cannot be referenced by aggregates, subqueries, or cursor declarations in the trigger body.

**Fix:** Use `FOR EACH ROW` instead. The current `03_triggers.sql` does this (see the header comment in the file). Row-level audit writes one audit row per inserted row.

**Symptom:** Trigger validation `SIGNAL` doesn't appear in Python's exception message.

**Cause:** `ibm_db` returns the `SIGNAL` SQLSTATE in the DB2 exception, but `insert_row()` wraps it in a generic `RuntimeError(f"Insert failed: {ibm_db.stmt_errormsg()}")`. The message is present, but buried.

**Fix:** Check the Airflow task log — the full Db2 error message is there. If you want it clearer, modify `insert_row()` to include `SQLSTATE` in the error. This is cosmetic.

**Symptom:** `ALTER TABLE RAW.PIPELINE_AUDIT ADD COLUMN source` fails with "column already exists".

**Cause:** You're re-running `03_triggers.sql` and the `ALTER TABLE` line is uncommented. The column was added by the earlier (partially-applied) Phase 6 load.

**Fix:** The `ALTER TABLE` line in `03_triggers.sql` is commented out — leave it that way on an existing database. Only uncomment on a fresh database.

**Symptom:** Audit table has thousands of `TRIGGER_*_INGEST` rows and you want to clean up.

**Fix:**
```bash
docker exec -it gridweather-db2 su - db2inst1 -c "db2 connect to GWDB && db2 \"
  DELETE FROM RAW.PIPELINE_AUDIT
  WHERE source LIKE 'TRIGGER_%'
    AND run_timestamp < CURRENT TIMESTAMP - 30 DAYS
\""
```
This keeps 30 days of trigger audit history; older rows are removed. The SP audit rows (`SP_PROCESS_RAW_WEATHER`) are kept regardless.

### Airflow

**Symptom:** DAG doesn't appear in `airflow dags list`.

**Cause:** Import error in `dags/weather_energy_dag.py`.

**Fix:**
```bash
docker compose exec airflow-scheduler airflow dags list-import-errors
```
Look for `weather_energy_dag.py` in the output. Fix and the scheduler auto-reloads within ~30 s.

**Symptom:** `dbt_build_models` fails with `SQL0601N "object already exists"`.

**Cause:** `drop_dbt_tables.py` didn't run, or the drop failed silently. The script swallows per-table errors.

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
docker compose exec airflow-scheduler cat /opt/airflow/dbt_project/target/compiled/gridweather/models/staging/stg_weather.sql
```

### Ingestion

**Symptom:** `ingest_weather.py` reports `Inserted 0, skipped 30` every run.

**Cause:** Correct behavior on a re-run — `row_exists()` returns `True` for all dates because they're already present.

**Fix:** To force a re-ingest, delete the RAW rows first:
```bash
docker exec -it gridweather-db2 su - db2inst1 -c \
  "db2 connect to GWDB && db2 'DELETE FROM RAW.WEATHER_DAILY'"
```
Then re-run the DAG.

**Symptom:** `ingest_weather.py` reports `Inserted 30, skipped 0` **every** run (not just first).

**Cause:** The `fetch_tuple()` return value bug. Originally `return row is not None` was always `True` because `fetch_tuple()` returns `False` (a bool), not `None`. The correct form is `return bool(row)`.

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

**Symptom:** Ingestion task fails with a Db2 `SQLSTATE 7500x` or `7510x` error.

**Cause:** A validation trigger rejected a row. The `SIGNAL` message in the Airflow log names the offending column (e.g., `kwh_used must be >= 0`).

**Fix:** Fix the bad data in `personal_logs.xlsx` (or the Open-Meteo response, which shouldn't happen — if it does, the guardrail is doing its job). Re-run the DAG.

### Export

**Symptom:** `export_report.py` fails with `KeyError: 'date_key'` (lowercase) after `pd.read_sql`.

**Cause:** `ibm_db_dbi` returns Db2 column names **in uppercase** regardless of SQL. The `df.columns = [c.lower() for c in df.columns]` fix handles this.

**Fix:** Confirm `scripts/export_report.py` has the lowercase normalization in `query_daily()`:
```python
df = pd.read_sql(sql, pconn)
df.columns = [c.lower() for c in df.columns]
```

**Symptom:** `export_report.py` writes a workbook with 0 rows in `Daily_Impact`.

**Cause:** `ANALYTICS.FCT_DAILY_IMPACT` is empty.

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
- **Trigger validation is not a security boundary.** It prevents data corruption, not malicious input. If you ever expose the Db2 port beyond localhost, add network-level auth — do not rely on triggers alone.

---

## 📊 What This Project Demonstrates

For anyone reading the code:

- **Db2 SQL PL stored procedures** — `CREATE OR REPLACE PROCEDURE`, `CONTINUE HANDLER FOR SQLEXCEPTION`, `SIGNAL`, `GET DIAGNOSTICS`, `COMMIT` inside procedures
- **Db2 triggers** — `BEFORE INSERT` / `AFTER INSERT`, `FOR EACH ROW`, `REFERENCING NEW AS`, `SIGNAL SQLSTATE`, and knowledge of the `SQL0696N` transition-table restriction
- **Db2-specific idioms** — `SYSCAT.ROUTINES` / `SYSCAT.TRIGGERS` introspection, `db2 -tvf` vs `db2 -td@` parsing, 8-character database name limit, `CURRENT TIMESTAMP` defaults
- **Modern ELT pattern** — raw → staging → analytics, with transformation in-database
- **dbt Core project structure** — `dbt_project.yml`, `profiles.yml`, custom schema macro, model tests, `ref()` cross-references
- **dbt adapter workarounds** — CTE resolution issue, missing `DROP TABLE` emission, `pre_hook` failure, all with documented fixes
- **Apache Airflow orchestration** — DAG construction, `PythonOperator` for subprocess tasks, `BashOperator` for dbt, `LocalExecutor`, per-task retry policy
- **Dependency isolation** — dbt virtualenv inside an Airflow container to avoid pip resolution conflicts
- **Idempotent everything** — `row_exists()`, `drop_table_if_exists`, `SP_PROCESS_RAW_WEATHER`, triggers — all safe to run repeatedly
- **Defense-in-depth data quality** — triggers validate at ingest, dbt tests validate at transform, both catch different classes of failure
- **Python data engineering** — `ibm_db` connection management, `pandas` merging, `openpyxl` formatting, subprocess execution from Airflow
- **Multi-sheet Excel reporting** — pivot-ready output with formatting, freeze panes, auto-width columns, data dictionary
- **Real-world Docker orchestration** — multi-service compose with healthchecks, depends_on conditions, named volumes, build arguments
- **Comprehensive troubleshooting** — this README documents every real issue encountered during development

---

## 🙏 Acknowledgments

- **[Open-Meteo](https://open-meteo.com/)** — free archive weather API, no key required
- **[IBM Db2 Community Edition](https://www.ibm.com/products/db2/community-edition)** — the Docker image that made this project possible
- **[dbt Core](https://www.getdbt.com/)** + **[ibm-dbt-db2](https://github.com/IBM/dbt-db2)** — the transformation layer
- **[Apache Airflow](https://airflow.apache.org/)** — the orchestration layer

---

## 📄 License

MIT — see [LICENSE](LICENSE).