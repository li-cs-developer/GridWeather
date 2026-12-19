#!/usr/bin/env python3
"""Drop the dbt target tables before dbt run (ibm-dbt-db2 adapter workaround)."""
import os
import ibm_db

host = os.getenv("DB2_HOST", "db2")
port = os.getenv("DB2_PORT", "50000")
db = os.getenv("DB2_DATABASE", "GWDB")
user = os.getenv("DB2_USER", "db2inst1")
pwd = os.getenv("DB2_PASSWORD")

conn_str = (
    f"DATABASE={db};HOSTNAME={host};PORT={port};"
    f"PROTOCOL=TCPIP;UID={user};PWD={pwd};"
)
conn = ibm_db.connect(conn_str, "", "")
if not conn:
    raise RuntimeError(f"Db2 connect failed: {ibm_db.conn_errormsg()}")

try:
    for t in ["ANALYTICS.FCT_DAILY_IMPACT", "STAGING.STG_WEATHER", "STAGING.STG_LOGS"]:
        try:
            ibm_db.exec_immediate(conn, f"DROP TABLE {t} IF EXISTS")
            print(f"Dropped {t}")
        except Exception as e:
            print(f"Skipped {t}: {e}")
finally:
    ibm_db.close(conn)