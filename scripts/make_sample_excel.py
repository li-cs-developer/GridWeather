#!/usr/bin/env python3
"""
Generate a sample data/personal_logs.xlsx with 30 days of placeholder
energy and commute data. Run once to seed the workbook; edit in Excel
afterward to add your real numbers.
"""
import os
import random
from datetime import date, timedelta

from openpyxl import Workbook
from openpyxl.utils import get_column_letter

OUT_PATH = os.getenv("EXCEL_OUT_PATH", "data/personal_logs.xlsx")

random.seed(42)

def main():
    end = date.today()
    start = end - timedelta(days=29)
    days = [start + timedelta(days=i) for i in range(30)]

    wb = Workbook()

    # Sheet 1: Energy_Usage
    ws1 = wb.active
    ws1.title = "Energy_Usage"
    ws1.append(["Date", "kWh_Used", "Gas_m3", "Notes"])
    for d in days:
        is_weekend = d.weekday() >= 5
        kwh = round(random.uniform(28, 42) + (8 if is_weekend else 0), 2)
        gas = round(random.uniform(3.5, 6.5), 2)
        notes = "weekend" if is_weekend else ""
        ws1.append([d.isoformat(), kwh, gas, notes])

    # Sheet 2: Commute_Log
    ws2 = wb.create_sheet("Commute_Log")
    ws2.append(["Date", "Commute_Minutes", "Transport_Mode", "Notes"])
    for d in days:
        is_weekend = d.weekday() >= 5
        if is_weekend:
            minutes = random.randint(0, 15)
            mode = "Walk"
        else:
            minutes = random.randint(22, 48)
            mode = random.choice(["Car", "Transit", "Car", "Transit"])
        ws2.append([d.isoformat(), minutes, mode, ""])

    # Column widths for readability
    for ws, widths in [
        (ws1, [12, 10, 10, 20]),
        (ws2, [12, 16, 16, 20]),
    ]:
        for i, w in enumerate(widths, start=1):
            ws.column_dimensions[get_column_letter(i)].width = w

    os.makedirs(os.path.dirname(OUT_PATH) or ".", exist_ok=True)
    wb.save(OUT_PATH)
    print(f"Wrote {OUT_PATH} with {len(days)} rows per sheet")

if __name__ == "__main__":
    main()