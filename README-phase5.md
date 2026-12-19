# GridWeather — Phase 5: Airflow Orchestration & Excel Export

## Prerequisites
- Phases 1–4 complete
- `dbt debug`, `dbt run`, `dbt test` all pass manually (Phase 4 checklist)
- `data/personal_logs.xlsx` exists

## Step 1: Deploy the DAG and export script
Place both files:
- `dags/weather_energy_dag.py`
- `scripts/export_report.py`

Verify the Airflow scheduler picks up the DAG (give it ~30s):
```bash
docker compose exec airflow-scheduler airflow dags list | grep gridweather
```
Expected: `gridweather_daily_elt` in the list.

If it doesn't appear, check the scheduler logs:
```bash
docker compose logs airflow-scheduler | tail -50
```
Most common cause: Python import error in the DAG. Fix and reload.

## Step 2: Test the export script standalone
Before wiring into the DAG, confirm `export_report.py` works:
```bash
docker compose exec airflow-scheduler python /opt/airflow/scripts/export_report.py \
  --output /opt/airflow/data/test_report.xlsx
```
Expected: log line `Wrote .../test_report.xlsx (N daily rows, ...)`.

Verify on host:
```bash
ls -lh data/test_report.xlsx
```
Open in LibreOffice Calc to confirm 4 sheets and styling.

Remove test file:
```bash
rm data/test_report.xlsx
```

## Step 3: Trigger the DAG manually (one-time test)
```bash
docker compose exec airflow-scheduler airflow dags trigger gridweather_daily_elt
```

Watch the run:
```bash
# In another terminal
docker compose logs -f airflow-scheduler
```
Or open http://localhost:8080 → DAGs → `gridweather_daily_elt` → Grid view.

Expected sequence:
1. `extract_open_meteo` ✅ (or skipped if all dates present)
2. `extract_excel_logs` ✅ (parallel with 1)
3. `run_db2_audit_sp` ✅
4. `dbt_build_models` ✅
5. `dbt_test_quality` ✅
6. `export_to_excel` ✅

Total runtime should be ~30–60 seconds for 30 days of data.

## Step 4: Verify output
```bash
ls -lh data/gridweather_report.xlsx
```
Open in LibreOffice/Excel. Expected:
- **Daily_Impact**: 30 rows (one per date), all columns populated
- **Monthly_Summary**: 1–2 rows (current + partial prior month)
- **Weather_Impact**: 2 rows (Snow, Clear) with averages
- **Data_Dictionary**: 15 rows describing columns

Spot-check values against Db2:
```bash
docker exec -it gridweather-db2 su - db2inst1 -c \
  "db2 connect to GWDB && db2 'SELECT date_key, temp_max_c, kwh_used, commute_minutes, heating_degree_days FROM ANALYTICS.FCT_DAILY_IMPACT ORDER BY date_key FETCH FIRST 5 ROWS ONLY'"
```
Compare against the `Daily_Impact` sheet in the report — should match exactly.

## Step 5: Confirm the daily schedule
The DAG runs at **07:00 UTC daily**. To verify:
```bash
docker compose exec airflow-scheduler airflow dags details gridweather_daily_elt | grep -i schedule
```
Expected: `0 7 * * *`.

**Note on timezone**: The Airflow container default timezone is UTC. 07:00 UTC = 01:00–02:00 Winnipeg depending on DST. If you want 07:00 Winnipeg time, either:
- Change the cron to `0 13 * * *` (roughly 07:00 CDT) — simple, but off by 1h during DST transitions.
- Configure `AIRFLOW__CORE__DEFAULT_TIMEZONE` + a `timezone()`-aware DAG schedule — cleaner but adds complexity.

For a personal tracker, `0 13 * * *` is fine. Change the cron in `dags/weather_energy_dag.py` if you prefer.

## Phase 5 Done Checklist
- [ ] DAG `gridweather_daily_elt` appears in `airflow dags list`
- [ ] Manual trigger succeeds end-to-end
- [ ] All 6 tasks show green in the Airflow UI
- [ ] `data/gridweather_report.xlsx` exists on host with 4 sheets
- [ ] `Daily_Impact` row count matches `ANALYTICS.FCT_DAILY_IMPACT` count
- [ ] DAG schedule is `0 7 * * *` (or your preferred cron)
- [ ] Airflow UI shows the DAG on the schedule (next run time visible)

## Design Notes

### PythonOperator instead of SQLExecuteQueryOperator for the SP
`apache-airflow-providers-ibm-db2` 0.1.0 requires `apache-airflow>=2.11.0` and conflicts
with the pinned 2.10.5 (from Phase 1). Options were:
1. Upgrade Airflow to 2.11+ — would require re-testing all dependencies.
2. Use `PythonOperator` + `ibm_db` directly — zero new dependencies, works today.

Option 2 was chosen. Functionally identical: it connects, calls the SP, checks
the return status, commits, closes. If you later upgrade Airflow, migrating
to `SQLExecuteQueryOperator` is a ~10-line change.

### Subprocess-based task execution
The ingestion tasks call `python /opt/airflow/scripts/ingest_*.py` via `subprocess.run()`
rather than importing the script modules. This keeps the DAG file lightweight (Airflow
parses DAGs every ~30s — importing pandas/ibm_db at parse time would slow the scheduler),
and it matches how Phase 2 was tested manually. `check=False` + explicit return-code
check gives clean error messages on failure.

### `--no-partial-parse` on dbt commands
The `ibm-dbt-db2` adapter has had occasional issues with dbt's partial-parse cache
(stale metadata after schema changes). Disabling it trades a small perf hit (~2–5s)
for reliability. Worth it for a daily DAG.

### Excel output format
- **Daily_Impact**: pivot-ready (one row per date, typed columns, freeze top row)
- **Monthly_Summary**: pre-aggregated for trend charts
- **Weather_Impact**: Snow vs Clear comparison for quick insights
- **Data_Dictionary**: self-documenting so you can share the report

This workbook can be consumed by Power BI, Excel's Power Query, or Google Sheets
directly. The sheet names are stable across runs.

### Retries
- **Ingestion tasks (1a, 1b)**: 2 retries, 5min delay — transient network errors
  (Open-Meteo 5xx, brief Db2 connection blips) usually resolve.
- **SP call**: 1 retry — SP errors are usually deterministic (bad data); one retry
  handles rare transient Db2 issues without wasting time.
- **dbt run**: 2 retries — if a staging model fails due to a Db2 hiccup, retry helps.
- **dbt test**: 0 retries — test failures indicate bad data, not transient errors.
  Retrying would just re-fail.
- **Export**: 2 retries — file system / connection hiccups.

### What happens on failure
Airflow marks the task red, stops downstream tasks, and logs the error. There is
**no email/Slack alerting** configured (per blueprint — "retry logic and failure alerts"
means Airflow's built-in run history + task logs). To add alerts later:
- **Slack**: add `on_failure_callback=send_slack_alert` to `DEFAULT_ARGS`
- **Email**: configure `AIRFLOW__SMTP__*` env vars and set `email_on_failure=True`

Both are ~5-line changes.

## Troubleshooting

**DAG doesn't appear in UI**
```bash
docker compose exec airflow-scheduler airflow dags list-import-errors
```
Look for `weather_energy_dag.py` in the errors. Common causes: missing env vars
at parse time (unlikely — all are deferred to task runtime), or a typo in the
file. Fix and Airflow auto-reloads within ~30s.

**`extract_open_meteo` fails with `ModuleNotFoundError: ibm_db`**
- This shouldn't happen — `ibm_db` is in the Airflow image. If it does, you may
  have rebuilt the image without the pip install block. Verify:
  ```bash
  docker compose exec airflow-scheduler python -c "import ibm_db; print('ok')"
  ```

**`dbt_build_models` fails with `command not found`**
- `dbt` is at `/home/airflow/dbt_venv/bin/dbt`, not on PATH. The DAG already
  uses the full path — verify it matches your image:
  ```bash
  docker compose exec airflow-scheduler ls -l /home/airflow/dbt_venv/bin/dbt
  ```
  If it's somewhere else (e.g. `/opt/airflow/dbt_venv/bin/dbt`), update `DBT_VENV_BIN`
  in the DAG.

**`dbt_test_quality` fails with `unique` on `date_key`**
- Duplicate dates in `ANALYTICS.FCT_DAILY_IMPACT`. Check:
  ```bash
  docker exec -it gridweather-db2 su - db2inst1 -c \
    "db2 connect to GWDB && db2 'SELECT date_key, COUNT(*) FROM ANALYTICS.FCT_DAILY_IMPACT GROUP BY date_key HAVING COUNT(*) > 1'"
  ```
  If duplicates exist, the staging models' `ROW_NUMBER()` dedup isn't working.
  Re-run `dbt run` and inspect the compiled SQL:
  ```bash
  docker compose exec airflow-scheduler ls /opt/airflow/dbt_project/target/compiled/gridweather/models/staging/
  ```

**`export_to_excel` fails with `No module named 'ibm_db_dbi'`**
- `ibm_db_dbi` ships inside the `ibm_db` package. If it's missing:
  ```bash
  docker compose exec airflow-scheduler python -c "import ibm_db_dbi; print('ok')"
  ```
  If that fails, `ibm_db` install may have been incomplete. Rebuild:
  ```bash
  docker compose build --no-cache airflow-scheduler
  ```

**Report is empty (0 rows in Daily_Impact)**
- `ANALYTICS.FCT_DAILY_IMPACT` is empty. Verify:
  ```bash
  docker exec -it gridweather-db2 su - db2inst1 -c \
    "db2 connect to GWDB && db2 'SELECT COUNT(*) FROM ANALYTICS.FCT_DAILY_IMPACT'"
  ```
  If 0, run the DAG's `dbt_build_models` task manually:
  ```bash
  docker compose exec airflow-scheduler /home/airflow/dbt_venv/bin/dbt run \
    --project-dir /opt/airflow/dbt_project \
    --profiles-dir /opt/airflow/dbt_project
  ```
  Then re-trigger the DAG.

**DAG runs twice / duplicate exports**
- `max_active_runs=1` prevents overlapping runs. If you see two exports, you
  triggered a manual run while a scheduled one was in progress. Check Airflow UI
  → Runs history. Nothing to fix — just expected behavior when you manually
  trigger.