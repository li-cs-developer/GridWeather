# GridWeather — Phase 4: dbt Transformation & Testing

## Prerequisites
- Phase 1–3 complete
- `RAW.WEATHER_DAILY` and `RAW.ENERGY_COMMUTE` populated
- `RAW.SP_PROCESS_RAW_WEATHER()` has run at least once

## Step 1: Rebuild Airflow image with dbt venv
```bash
cd ~/Storage/Projects/GridWeather
docker compose build --no-cache airflow-scheduler airflow-webserver
docker compose up -d --force-recreate airflow-scheduler airflow-webserver
```

Verify:
```bash
docker compose exec airflow-scheduler /home/airflow/dbt_venv/bin/dbt --version
```
Expected: `dbt-core` 1.11.x, `ibm-dbt-db2` adapter listed.

## Step 2: Create the dbt project files
Create all files from this deliverable under `dbt_project/`:
```
dbt_project/
├── dbt_project.yml
├── profiles.yml
├── macros/
│   └── generate_schema_name.sql
└── models/
    ├── staging/
    │   ├── stg_weather.sql
    │   └── stg_logs.sql
    └── marts/
        ├── fct_daily_impact.sql
        └── schema.yml
```

## Step 3: Run dbt debug (connection test)
```bash
docker compose exec airflow-scheduler \
  /home/airflow/dbt_venv/bin/dbt debug \
  --project-dir /opt/airflow/dbt_project \
  --profiles-dir /opt/airflow/dbt_project
```
Expected: `All checks passed!` and a successful Db2 connection.

> **If debug fails with "password not found"**: The `profiles.yml` uses `env_var('DB2_PASSWORD')`. The Airflow container has `DB2_PASSWORD` set via `docker-compose.yml` environment block. Verify:
> ```bash
> docker compose exec airflow-scheduler env | grep DB2
> ```

## Step 4: Run dbt models
```bash
docker compose exec airflow-scheduler \
  /home/airflow/dbt_venv/bin/dbt run \
  --project-dir /opt/airflow/dbt_project \
  --profiles-dir /opt/airflow/dbt_project
```
Expected output:
```
Running with dbt=1.11.x
Found 3 models, 5 tests...
Completed successfully
Done. PASS=3 WARN=0 ERROR=0 SKIP=0 TOTAL=3
```

## Step 5: Run dbt tests
```bash
docker compose exec airflow-scheduler \
  /home/airflow/dbt_venv/bin/dbt test \
  --project-dir /opt/airflow/dbt_project \
  --profiles-dir /opt/airflow/dbt_project
```
Expected: `PASS=5 WARN=0 ERROR=0`.

## Step 6: Verify in Db2
```bash
docker exec -it gridweather-db2 su - db2inst1 -c \
  "db2 connect to GWDB && db2 'SELECT COUNT(*) FROM STAGING.STG_WEATHER' && db2 'SELECT COUNT(*) FROM STAGING.STG_LOGS' && db2 'SELECT COUNT(*) FROM ANALYTICS.FCT_DAILY_IMPACT'"
```
Expected: counts roughly match `RAW.WEATHER_DAILY` and `RAW.ENERGY_COMMUTE` row counts (deduped to unique dates).

Spot-check HDD:
```bash
docker exec -it gridweather-db2 su - db2inst1 -c \
  "db2 connect to GWDB && db2 'SELECT record_date, temp_max_c, temp_min_c, heating_degree_days FROM STAGING.STG_WEATHER ORDER BY record_date FETCH FIRST 5 ROWS ONLY'"
```

## Phase 4 Done Checklist
- [ ] `dbt debug` passes
- [ ] `dbt run` completes with PASS=3
- [ ] `dbt test` completes with PASS=5
- [ ] `STAGING.STG_WEATHER` has deduped weather rows with `heating_degree_days`
- [ ] `STAGING.STG_LOGS` has deduped log rows with `is_extreme_commute`
- [ ] `ANALYTICS.FCT_DAILY_IMPACT` joins weather + logs on date
- [ ] `kwh_per_heating_degree_day` is non-null where HDD > 0 and kWh present
- [ ] `weather_category` is only `Snow` or `Clear`

## Design Notes

### Why a separate dbt venv
`ibm-dbt-db2` requires `dbt-core~=1.11.0` and `ibm_db==3.2.8`. Airflow 2.10.5 pins its own dependency tree. Installing both in the same Python environment causes pip resolution conflicts (you saw this in Phase 1 with `apache-airflow-providers-ibm-db2`). A virtualenv is the standard isolation pattern for dbt-on-Airflow deployments.

### Adapter package name
The official adapter is **`ibm-dbt-db2`** (pip install `ibm-dbt-db2`), profile type **`db2`**. The older experimental **`dbt-ibmdb2`** (profile type `ibmdb2`) is a different, less-maintained project. Do not install both.

### Schema naming via macro
The `generate_schema_name` macro overrides dbt's default `<target_schema>_<custom_schema>` concatenation. Without it, `+schema: STAGING` would create `STAGING_STAGING` (since `profiles.yml` sets `schema: STAGING`). With it, you get literal `STAGING` and `ANALYTICS` matching Phase 1.

### Deduplication defense-in-depth
`stg_weather` and `stg_logs` both use `ROW_NUMBER() OVER (PARTITION BY date ORDER BY ingested_at DESC)` to keep the latest row per date. The Phase 3 stored procedure already deduped `RAW.WEATHER_DAILY`, but the staging model re-applies it as a safety net — if someone inserts directly into RAW bypassing the SP, staging still produces clean output.

### HDD calculation
`GREATEST(0, 18 - ((temp_max_c + temp_min_c) / 2.0))` follows the blueprint. Base 18°C is standard for heating demand. The `coalesce(..., 0)` guard means a day with both temps null yields HDD = 18 (maximum demand), which is a conservative default rather than null propagation.

### Incremental materialization (future)
`fct_daily_impact` is a full table materialization for Phase 4. If the dataset grows beyond a few hundred rows, switch to `materialized='incremental'` with `unique_key='date_key'`. The `ibm-dbt-db2` adapter supports MERGE-based incremental strategy. For a personal tracker with ~365 rows/year, full refresh is fine indefinitely.

## Troubleshooting

**`dbt: command not found`**
- You're calling `dbt` directly, not the venv path. Always use `/home/airflow/dbt_venv/bin/dbt`.

**`RuntimeError: Failed to connect to Db2`**
- Check `DB2_PASSWORD` is set in the scheduler container: `docker compose exec airflow-scheduler env | grep DB2`
- Verify Db2 is reachable from the scheduler: `docker compose exec airflow-scheduler python -c "import ibm_db; print(ibm_db.connect('DATABASE=GWDB;HOSTNAME=db2;PORT=50000;PROTOCOL=TCPIP;UID=db2inst1;PWD='+__import__('os').getenv('DB2_PASSWORD'),'',''))"`

**`dbt run` fails with `SQL0204N "STAGING.STG_WEATHER" is an undefined name`**
- The `generate_schema_name` macro isn't being picked up. Check `dbt_project/macros/generate_schema_name.sql` exists and `macro-paths` in `dbt_project.yml` includes `"macros"`.
- Or run `dbt run --debug` to see the actual SQL dbt is generating.

**`ibm-dbt-db2` pip install fails during image build**
- Check the error: most common is `ibm_db` compilation needing `libaio1` and `build-essential` (already in Dockerfile). If it's a `dbt-core` version conflict, verify the venv install line uses `"dbt-core~=1.11.0"` and `"ibm-dbt-db2"` together.

**Tests fail with `unique` on `record_date`**
- Duplicate dates exist in `STAGING.STG_WEATHER`. The `ROW_NUMBER()` dedup should prevent this. Run:
  ```bash
  docker exec -it gridweather-db2 su - db2inst1 -c \
    "db2 connect to GWDB && db2 'SELECT record_date, COUNT(*) FROM RAW.WEATHER_DAILY GROUP BY record_date HAVING COUNT(*) > 1'"
  ```
  If duplicates exist in RAW, re-run `CALL RAW.SP_PROCESS_RAW_WEATHER()` then `dbt run` again.

**`FULL OUTER JOIN` not supported**
- Db2 LUW supports it. If you hit an error, your Db2 version may be older than 9.7. Check with `db2level`. Fallback: use `LEFT JOIN` from weather (as blueprint originally specified) and accept that Excel-only dates won't appear in the fact table.
