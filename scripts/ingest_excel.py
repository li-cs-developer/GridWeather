#!/usr/bin/env python3
"""
GridWeather: Ingest personal Excel logs -> RAW.ENERGY_COMMUTE.

Expects data/personal_logs.xlsx with two sheets:

  Sheet "Energy_Usage":
      Date (YYYY-MM-DD or Excel date) | kWh_Used | Gas_m3 | Notes (optional)

  Sheet "Commute_Log":
      Date | Commute_Minutes | Transport_Mode | Notes (optional)

Rows are merged on Date. Any date present in one sheet but not the other
is inserted with NULLs for the missing side.

Environment variables:
    EXCEL_PATH       - path to workbook (default: /opt/airflow/data/personal_logs.xlsx)
    DB2_HOST, DB2_PORT, DB2_DATABASE, DB2_USER, DB2_PASSWORD
"""
import os
import sys
import logging
from datetime import datetime

import pandas as pd
import ibm_db

from db2_utils import get_connection, row_exists, insert_row

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
log = logging.getLogger("ingest_excel")

DEFAULT_PATH = "/opt/airflow/data/personal_logs.xlsx"


def _to_date_str(v) -> str:
    """Normalize a pandas cell to YYYY-MM-DD."""
    if isinstance(v, (datetime, pd.Timestamp)):
        return v.strftime("%Y-%m-%d")
    return pd.to_datetime(v).strftime("%Y-%m-%d")


def load_sheets(path: str) -> pd.DataFrame:
    log.info("Reading %s", path)
    energy = pd.read_excel(path, sheet_name="Energy_Usage")
    commute = pd.read_excel(path, sheet_name="Commute_Log")

    energy["Date"] = energy["Date"].apply(_to_date_str)
    commute["Date"] = commute["Date"].apply(_to_date_str)

    # Normalize column names case-insensitively
    energy = energy.rename(columns={
        "kwh_used": "kWh_Used", "KWH_USED": "kWh_Used",
        "gas_m3": "Gas_m3", "GAS_M3": "Gas_m3",
        "notes": "Notes", "NOTES": "Notes",
    })
    commute = commute.rename(columns={
        "commute_minutes": "Commute_Minutes",
        "COMMUTE_MINUTES": "Commute_Minutes",
        "transport_mode": "Transport_Mode",
        "TRANSPORT_MODE": "Transport_Mode",
        "notes": "Notes", "NOTES": "Notes",
    })

    merged = pd.merge(
        energy[["Date", "kWh_Used", "Gas_m3", "Notes"]]
            .rename(columns={"Notes": "Energy_Notes"}),
        commute[["Date", "Commute_Minutes", "Transport_Mode", "Notes"]]
            .rename(columns={"Notes": "Commute_Notes"}),
        on="Date",
        how="outer",
    )
    merged["Notes"] = (
        merged["Energy_Notes"].fillna("").astype(str).str.strip()
        + " | "
        + merged["Commute_Notes"].fillna("").astype(str).str.strip()
    ).str.strip(" |")
    merged["Notes"] = merged["Notes"].replace("", None)
    merged = merged.drop(columns=["Energy_Notes", "Commute_Notes"])
    merged = merged.sort_values("Date")
    return merged


def main() -> int:
    path = os.getenv("EXCEL_PATH", DEFAULT_PATH)
    if not os.path.exists(path):
        log.error("Excel file not found: %s", path)
        return 1

    df = load_sheets(path)
    log.info("Loaded %d merged rows", len(df))

    conn = get_connection()
    try:
        inserted = 0
        skipped = 0
        for _, row in df.iterrows():
            if row_exists(conn, "RAW.ENERGY_COMMUTE", "log_date", row["Date"]):
                skipped += 1
                continue
            insert_row(
                conn,
                "RAW.ENERGY_COMMUTE",
                [
                    "log_date", "kwh_used", "gas_m3",
                    "commute_minutes", "transport_mode", "notes",
                ],
                [
                    row["Date"],
                    None if pd.isna(row["kWh_Used"]) else float(row["kWh_Used"]),
                    None if pd.isna(row["Gas_m3"]) else float(row["Gas_m3"]),
                    None if pd.isna(row["Commute_Minutes"]) else int(row["Commute_Minutes"]),
                    None if pd.isna(row["Transport_Mode"]) else str(row["Transport_Mode"]),
                    row["Notes"] if row["Notes"] is not None else None,
                ],
            )
            inserted += 1
        log.info("Inserted %d, skipped %d (already present)", inserted, skipped)
    finally:
        ibm_db.close(conn)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as e:
        log.exception("ingest_excel failed: %s", e)
        sys.exit(1)