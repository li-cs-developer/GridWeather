# GridWeather — Phase 2: Data Sources & Python Ingestion

## Prerequisites
- Phase 1 complete: Db2 (`GWDB`) and Airflow running and healthy
- `data/personal_logs.xlsx` will be generated below if missing

## Step 1: Generate the sample Excel workbook
From the project root on the host:
```bash
cd ~/Storage/Projects/GridWeather
docker compose exec airflow-scheduler python /opt/airflow/scripts/make_sample_excel.py
```
This writes `/opt/airflow/data/personal_logs.xlsx` inside the container,
which is bind-mounted to `./data/personal_logs.xlsx` on the host.
Verify:
```bash
ls -l data/personal_logs.xlsx
```
(Optional) Open it in Excel/LibreOffice and replace the placeholder numbers
with your real utility/commute data. The scripts read whatever is in the file.

## Step 2: Run the weather ingestion manually
```bash
docker compose exec airflow-scheduler python /opt/airflow/scripts/ingest_weather.py
```
Expected tail of output:
```
... Inserted 30, skipped 0 (already present)
```
Re-run immediately: you should see `Inserted 0, skipped 30` — proves the
idempotency check works.

## Step 3: Run the Excel ingestion manually
```bash
docker compose exec airflow-scheduler python /opt/airflow/scripts/ingest_excel.py
```
Expected:
```
... Loaded 30 merged rows
... Inserted 30, skipped 0 (already present)
```
Re-run to confirm `Inserted 0, skipped 30`.

## Step 4: Verify rows in Db2
```bash
docker exec -it gridweather-db2 su - db2inst1 -c \
  "db2 connect to GWDB && db2 'SELECT COUNT(*) AS WEATHER_ROWS FROM RAW.WEATHER_DAILY' && db2 'SELECT COUNT(*) AS LOG_ROWS FROM RAW.ENERGY_COMMUTE'"
```
Expected: `WEATHER_ROWS` = 30, `LOG_ROWS` = 30 (or more if you ran multiple times
with different date ranges — the PK is `(record_date, ingested_at)` so re-runs
with *new* rows for the same date are allowed. Wait — actually `row_exists()`
prevents that. See note below.)

Spot-check a few rows:
```bash
docker exec -it gridweather-db2 su - db2inst1 -c \
  "db2 connect to GWDB && db2 'SELECT * FROM RAW.WEATHER_DAILY ORDER BY record_date FETCH FIRST 5 ROWS ONLY'"
docker exec -it gridweather-db2 su - db2inst1 -c \
  "db2 connect to GWDB && db2 'SELECT * FROM RAW.ENERGY_COMMUTE ORDER BY log_date FETCH FIRST 5 ROWS ONLY'"
```

## Phase 2 Done Checklist
- [ ] `data/personal_logs.xlsx` exists with `Energy_Usage` and `Commute_Log` sheets
- [ ] `ingest_weather.py` runs clean and exits 0
- [ ] `ingest_excel.py` runs clean and exits 0
- [ ] Re-running either script inserts 0 new rows (idempotency works)
- [ ] `RAW.WEATHER_DAILY` has ~30 rows
- [ ] `RAW.ENERGY_COMMUTE` has ~30 rows
- [ ] Row counts are consistent across re-runs

## Design Notes

### Idempotency
Both scripts check `row_exists()` by date before inserting, so re-runs are
no-ops. This is deliberately *stricter* than the `RAW` table's
`(date, ingested_at)` primary key, which allows multiple rows per date.
If you want to append snapshots over time (e.g. keep history of every
re-ingest), remove the `row_exists()` guard and let the PK accept duplicates.
Phase 3's stored procedure is designed to deduplicate on `ingested_at` either way.

### Open-Meteo endpoint
Using `archive-api.open-meteo.com/v1/archive`, not `api.open-meteo.com/v1/forecast`.
The forecast endpoint only returns recent past + future; for historical daily
aggregates (needed for HDD calc in Phase 4), the archive endpoint is correct.
Both are free and keyless.

### Excel sheet tolerance
`ingest_excel.py` normalizes column-name case (`kWh_Used` / `KWH_USED` /
`kwh_used` all work) and handles a date present in one sheet but not the
other. If you add new columns later, update the `rename` maps and the
`insert_row` column list.

### Missing / malformed rows
If `personal_logs.xlsx` is missing, the script exits 1 with a clear error.
If a cell is `NaN`/`NaT`, it is inserted as `NULL` — the STAGING models in
Phase 4 will handle nulls explicitly.

## Troubleshooting

**`ModuleNotFoundError: No module named 'ibm_db'`**
- You're running outside the Airflow container. Always use
  `docker compose exec airflow-scheduler python /opt/airflow/scripts/...`
  (or `docker compose run --rm airflow-scheduler ...`).

**Open-Meteo returns HTTP 429**
- Archive API has generous free limits, but if you've hammered it, wait
  a minute. Also consider adding a `retry` to `requests.get()` — Phase 5's
  DAG will add retry logic via Airflow; for manual runs it's fine to retry.

**`Insert failed: SQLSTATE 23505` (duplicate key)**
- Two ingestion runs overlapped. Re-run; the second one will skip existing
  dates. If you want true concurrency safety, use a MERGE statement in a
  stored procedure — that's what Phase 3's SP is for.

**Excel date parsing errors**
- Open `personal_logs.xlsx` in LibreOffice and re-save the Date column as
  `YYYY-MM-DD` text, or ensure the column is a real Excel date type.
  `pd.to_datetime()` handles both, but string formats like `01/02/2026`
  are ambiguous (US vs EU) and will be parsed as US by default. Prefer ISO.

**`data/personal_logs.xlsx` not visible in container**
- The bind mount is `./data:/opt/airflow/data`. Check `docker compose config`
  shows the volume under `airflow-scheduler`. If you edited compose after
  starting, run `docker compose up -d --force-recreate airflow-scheduler`.
