"""
GridWeather: Daily ELT pipeline DAG

Task order:
  1a. extract_open_meteo       (PythonOperator)  -> RAW.WEATHER_DAILY
  1b. extract_excel_logs       (PythonOperator)  -> RAW.ENERGY_COMMUTE  [parallel]
  2.  run_db2_audit_sp         (PythonOperator)  -> CALL SP_PROCESS_RAW_WEATHER()
  3.  dbt_build_models         (BashOperator)    -> dbt run
  4.  dbt_test_quality         (BashOperator)    -> dbt test
  5.  export_to_excel          (BashOperator)    -> ANALYTICS.FCT_DAILY_IMPACT -> xlsx

Schedule: daily at 07:00 (local timezone of the Airflow container, UTC).
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

log = logging.getLogger(__name__)

# ------------------------------------------------------------
# Constants
# ------------------------------------------------------------
SCRIPTS_DIR = "/opt/airflow/scripts"
DBT_PROJECT_DIR = "/opt/airflow/dbt_project"
DBT_VENV_BIN = "/home/airflow/dbt_venv/bin/dbt"
EXPORT_PATH = "/opt/airflow/data/gridweather_report.xlsx"

DEFAULT_ARGS = {
    "owner": "gridweather",
    "depends_on_past": False,
    "email": [],
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=20),
}


# ------------------------------------------------------------
# Python callables (for PythonOperator tasks)
# ------------------------------------------------------------
def _run_script(script_name: str) -> None:
    """
    Execute one of the Phase 2 ingestion scripts as a subprocess inside
    the scheduler container. Importing directly would run at DAG parse
    time — subprocess keeps the DAG lightweight and isolates failures.
    """
    import subprocess
    import sys

    path = f"{SCRIPTS_DIR}/{script_name}"
    log.info("Running %s", path)
    result = subprocess.run(
        [sys.executable, path],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.stdout:
        log.info("%s stdout:\n%s", script_name, result.stdout)
    if result.stderr:
        log.warning("%s stderr:\n%s", script_name, result.stderr)
    if result.returncode != 0:
        raise RuntimeError(
            f"{script_name} exited with code {result.returncode}. "
            f"stderr: {result.stderr[-500:]}"
        )


def _call_audit_sp() -> None:
    """
    CALL RAW.SP_PROCESS_RAW_WEATHER() via ibm_db.

    The blueprint specified SQLExecuteQueryOperator + ibm-db2 provider,
    but that provider was deferred in Phase 1 due to an Airflow 2.10.5
    conflict. ibm_db direct call is functionally equivalent and lets us
    inspect the SP's return status directly.
    """
    import os
    import ibm_db

    host = os.getenv("DB2_HOST", "db2")
    port = os.getenv("DB2_PORT", "50000")
    db = os.getenv("DB2_DATABASE", "GWDB")
    user = os.getenv("DB2_USER", "db2inst1")
    pwd = os.getenv("DB2_PASSWORD")
    if not pwd:
        raise RuntimeError("DB2_PASSWORD env var is required")

    conn_str = (
        f"DATABASE={db};HOSTNAME={host};PORT={port};"
        f"PROTOCOL=TCPIP;UID={user};PWD={pwd};"
    )
    conn = ibm_db.connect(conn_str, "", "")
    if not conn:
        raise RuntimeError(f"Db2 connect failed: {ibm_db.conn_errormsg()}")

    try:
        log.info("Calling RAW.SP_PROCESS_RAW_WEATHER()")
        stmt = ibm_db.exec_immediate(conn, "CALL RAW.SP_PROCESS_RAW_WEATHER()")
        if not stmt:
            raise RuntimeError(f"SP call failed: {ibm_db.stmt_errormsg()}")
        log.info("SP call completed successfully")
        ibm_db.commit(conn)
    finally:
        ibm_db.close(conn)


# ------------------------------------------------------------
# DAG
# ------------------------------------------------------------
with DAG(
    dag_id="gridweather_daily_elt",
    description="GridWeather daily ELT: weather + Excel logs -> Db2 -> dbt -> Excel",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 1, 1),
    schedule="0 7 * * *",  # daily 07:00 UTC (= 01:00/02:00 Winnipeg, fine for local tracker)
    catchup=False,
    max_active_runs=1,
    tags=["gridweather", "elt", "db2", "dbt"],
) as dag:

    extract_open_meteo = PythonOperator(
        task_id="extract_open_meteo",
        python_callable=_run_script,
        op_kwargs={"script_name": "ingest_weather.py"},
        doc_md="""
        Pulls last 30 days of daily weather from Open-Meteo Archive
        and inserts new rows into RAW.WEATHER_DAILY. Idempotent via
        row_exists() in scripts/db2_utils.py.
        """,
    )

    extract_excel_logs = PythonOperator(
        task_id="extract_excel_logs",
        python_callable=_run_script,
        op_kwargs={"script_name": "ingest_excel.py"},
        doc_md="""
        Reads data/personal_logs.xlsx and inserts new rows into
        RAW.ENERGY_COMMUTE. Runs in parallel with extract_open_meteo.
        """,
    )

    run_db2_audit_sp = PythonOperator(
        task_id="run_db2_audit_sp",
        python_callable=_call_audit_sp,
        doc_md="""
        Calls RAW.SP_PROCESS_RAW_WEATHER() to deduplicate RAW.WEATHER_DAILY
        and write a summary to RAW.PIPELINE_AUDIT.

        NOTE: Using PythonOperator + ibm_db rather than
        SQLExecuteQueryOperator because apache-airflow-providers-ibm-db2
        is incompatible with Airflow 2.10.5 (see Phase 1 notes).
        """,
        retries=1,  # SP errors are usually not transient; don't retry twice
    )

    # Common dbt flags
    dbt_flags = (
        f"--project-dir {DBT_PROJECT_DIR} "
        f"--profiles-dir {DBT_PROJECT_DIR} "
        f"--no-partial-parse"
    )

    dbt_build_models = BashOperator(
        task_id="dbt_build_models",
        bash_command=(
            "python /opt/airflow/scripts/drop_dbt_tables.py && "
            "/home/airflow/dbt_venv/bin/dbt run "
            "--project-dir /opt/airflow/dbt_project "
            "--profiles-dir /opt/airflow/dbt_project "
            "--no-partial-parse"
        ),
        append_env=True,
    )

    dbt_test_quality = BashOperator(
        task_id="dbt_test_quality",
        bash_command=f"{DBT_VENV_BIN} test {dbt_flags}",
        doc_md="""
        Runs schema.yml tests: unique/not_null on date keys,
        accepted_values on weather_category. Fails the DAG if any
        data quality check fails.
        """,
        append_env=True,
        retries=0,  # test failures are data issues, not transient
    )

    export_to_excel = BashOperator(
        task_id="export_to_excel",
        bash_command=(
            f"python {SCRIPTS_DIR}/export_report.py "
            f"--output {EXPORT_PATH}"
        ),
        doc_md="""
        Queries ANALYTICS.FCT_DAILY_IMPACT and writes a formatted
        .xlsx report to data/gridweather_report.xlsx (bind-mounted
        to the host). Includes pivot-ready sheets.
        """,
        append_env=True,
    )

    # ------------------------------------------------------------
    # Dependency graph
    # ------------------------------------------------------------
    # 1a and 1b run in parallel, both must finish before SP
    [extract_open_meteo, extract_excel_logs] >> run_db2_audit_sp
    # Linear chain after the SP
    run_db2_audit_sp >> dbt_build_models >> dbt_test_quality >> export_to_excel