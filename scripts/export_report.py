#!/usr/bin/env python3
"""
GridWeather: Export ANALYTICS.FCT_DAILY_IMPACT to a formatted Excel workbook.

Sheets produced:
  1. Daily_Impact      - full fact table, formatted, freeze pane
  2. Monthly_Summary   - aggregated by YYYY-MM (avg HDD, total kWh, etc.)
  3. Weather_Impact    - commute/energy averages split by Snow vs Clear
  4. Data_Dictionary   - column descriptions

Usage:
    python export_report.py --output /opt/airflow/data/gridweather_report.xlsx
"""
import argparse
import logging
import os
from datetime import datetime

import pandas as pd
import ibm_db
import ibm_db_dbi
from openpyxl import load_workbook
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
log = logging.getLogger("export_report")

DEFAULT_OUT = "/opt/airflow/data/gridweather_report.xlsx"


def db_conn():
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
    ibm = ibm_db.connect(conn_str, "", "")
    if not ibm:
        raise RuntimeError(f"Db2 connect failed: {ibm_db.conn_errormsg()}")
    return ibm, ibm_db_dbi.Connection(ibm)


def query_daily(pconn) -> pd.DataFrame:
    sql = "SELECT * FROM ANALYTICS.FCT_DAILY_IMPACT ORDER BY date_key"
    df = pd.read_sql(sql, pconn)
    df.columns = [c.lower() for c in df.columns]   # <-- add this line
    log.info("Fetched %d rows from ANALYTICS.FCT_DAILY_IMPACT", len(df))
    return df


def build_monthly_summary(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame()
    work = df.copy()
    work["date_key"] = pd.to_datetime(work["date_key"])
    work["month"] = work["date_key"].dt.strftime("%Y-%m")
    agg = work.groupby("month", as_index=False).agg(
        days=("date_key", "count"),
        avg_temp_max_c=("temp_max_c", "mean"),
        avg_temp_min_c=("temp_min_c", "mean"),
        total_snowfall_cm=("snowfall_cm", "sum"),
        total_precip_mm=("precipitation_mm", "sum"),
        total_kwh=("kwh_used", "sum"),
        total_gas_m3=("gas_m3", "sum"),
        avg_commute_min=("commute_minutes", "mean"),
        total_hdd=("heating_degree_days", "sum"),
        extreme_commute_days=("is_extreme_commute", "sum"),
    ).round(2)
    return agg


def build_weather_impact(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame()
    agg = df.groupby("weather_category", as_index=False).agg(
        days=("date_key", "count"),
        avg_temp_max_c=("temp_max_c", "mean"),
        avg_commute_min=("commute_minutes", "mean"),
        avg_kwh=("kwh_used", "mean"),
        avg_gas_m3=("gas_m3", "mean"),
        avg_hdd=("heating_degree_days", "mean"),
        extreme_commute_days=("is_extreme_commute", "sum"),
    ).round(2)
    return agg


def build_data_dictionary() -> pd.DataFrame:
    return pd.DataFrame([
        ("date_key", "Date (YYYY-MM-DD). Primary key.", "ANALYTICS.FCT_DAILY_IMPACT"),
        ("temp_max_c", "Daily maximum temperature in Celsius.", "RAW.WEATHER_DAILY"),
        ("temp_min_c", "Daily minimum temperature in Celsius.", "RAW.WEATHER_DAILY"),
        ("precipitation_mm", "Total daily precipitation in mm.", "RAW.WEATHER_DAILY"),
        ("snowfall_cm", "Total daily snowfall in cm.", "RAW.WEATHER_DAILY"),
        ("wind_max_kmh", "Daily maximum wind speed in km/h.", "RAW.WEATHER_DAILY"),
        ("heating_degree_days", "HDD base 18C: GREATEST(0, 18 - daily_mean_temp).", "STAGING.STG_WEATHER"),
        ("has_snowfall", "TRUE if snowfall_cm > 0.", "STAGING.STG_WEATHER"),
        ("kwh_used", "Daily electricity usage in kWh.", "RAW.ENERGY_COMMUTE"),
        ("gas_m3", "Daily natural gas usage in cubic meters.", "RAW.ENERGY_COMMUTE"),
        ("commute_minutes", "Daily commute duration in minutes.", "RAW.ENERGY_COMMUTE"),
        ("transport_mode", "Car / Transit / Walk.", "RAW.ENERGY_COMMUTE"),
        ("is_extreme_commute", "TRUE if commute > 20% above period average.", "STAGING.STG_LOGS"),
        ("kwh_per_heating_degree_day", "kWh_used / heating_degree_days (null if HDD=0).", "ANALYTICS.FCT_DAILY_IMPACT"),
        ("weather_category", "Snow if snowfall_cm > 0 else Clear.", "ANALYTICS.FCT_DAILY_IMPACT"),
    ], columns=["column", "description", "source"])


def write_workbook(sheets: dict[str, pd.DataFrame], output_path: str) -> None:
    os.makedirs(os.path.dirname(output_path) or ".", exist_ok=True)
    with pd.ExcelWriter(output_path, engine="openpyxl") as writer:
        for name, df in sheets.items():
            df.to_excel(writer, sheet_name=name, index=False)

    # Formatting pass
    wb = load_workbook(output_path)
    header_fill = PatternFill("solid", fgColor="1F4E78")
    header_font = Font(color="FFFFFF", bold=True)
    for ws in wb.worksheets:
        # Header style
        for cell in ws[1]:
            cell.fill = header_fill
            cell.font = header_font
            cell.alignment = Alignment(horizontal="center", vertical="center")
        ws.freeze_panes = "A2"
        # Auto-width columns (cap at 40 chars)
        for col_idx, col_cells in enumerate(ws.iter_cols(values_only=True), start=1):
            max_len = 0
            for v in col_cells:
                if v is None:
                    continue
                max_len = max(max_len, len(str(v)))
            ws.column_dimensions[get_column_letter(col_idx)].width = min(max_len + 2, 40)
    wb.save(output_path)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", default=DEFAULT_OUT)
    args = parser.parse_args()

    ibm, pconn = db_conn()
    try:
        daily = query_daily(pconn)
    finally:
        ibm_db.close(ibm)

    sheets = {
        "Daily_Impact": daily,
        "Monthly_Summary": build_monthly_summary(daily),
        "Weather_Impact": build_weather_impact(daily),
        "Data_Dictionary": build_data_dictionary(),
    }
    write_workbook(sheets, args.output)
    log.info(
        "Wrote %s (%d daily rows, %d monthly rows, %d category rows)",
        args.output,
        len(sheets["Daily_Impact"]),
        len(sheets["Monthly_Summary"]),
        len(sheets["Weather_Impact"]),
    )


if __name__ == "__main__":
    main()