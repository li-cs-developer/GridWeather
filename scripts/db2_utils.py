"""
Shared Db2 connection helpers for GridWeather ingestion scripts.
"""
import os
import logging
import ibm_db
import ibm_db_dbi

log = logging.getLogger(__name__)


def get_db2_conn_str() -> str:
    """Build a Db2 connection string from environment variables."""
    host = os.getenv("DB2_HOST", "db2")
    port = os.getenv("DB2_PORT", "50000")
    db = os.getenv("DB2_DATABASE", "GWDB")
    user = os.getenv("DB2_USER", "db2inst1")
    pwd = os.getenv("DB2_PASSWORD")
    if not pwd:
        raise RuntimeError("DB2_PASSWORD env var is required")
    return (
        f"DATABASE={db};HOSTNAME={host};PORT={port};"
        f"PROTOCOL=TCPIP;UID={user};PWD={pwd};"
    )


def get_connection():
    """Return a live ibm_db connection. Caller is responsible for closing."""
    conn_str = get_db2_conn_str()
    conn = ibm_db.connect(conn_str, "", "")
    if not conn:
        raise RuntimeError(f"Db2 connect failed: {ibm_db.conn_errormsg()}")
    log.info("Connected to Db2 %s@%s:%s",
             os.getenv("DB2_DATABASE", "GWDB"),
             os.getenv("DB2_HOST", "db2"),
             os.getenv("DB2_PORT", "50000"))
    return conn


def get_pandas_connection():
    """Return an ibm_db_dbi connection suitable for pandas.read_sql."""
    conn = get_connection()
    return ibm_db_dbi.Connection(conn)


def row_exists(conn, table: str, date_col: str, date_value: str,
               ingested_col: str = "ingested_at") -> bool:
    """
    Check whether any row exists for the given date.
    Used by ingestion scripts to avoid duplicate inserts on re-runs.
    """
    sql = f"SELECT 1 FROM {table} WHERE {date_col} = ? FETCH FIRST 1 ROWS ONLY"
    stmt = ibm_db.prepare(conn, sql)
    ibm_db.bind_param(stmt, 1, date_value)
    ibm_db.execute(stmt)
    row = ibm_db.fetch_tuple(stmt)
    # ibm_db.fetch_tuple returns False when there are no rows,
    # and a tuple like (1,) when a row exists.
    return bool(row)


def insert_row(conn, table: str, columns: list[str], params: list):
    """Insert one row using a parameterized statement."""
    placeholders = ", ".join(["?"] * len(columns))
    cols = ", ".join(columns)
    sql = f"INSERT INTO {table} ({cols}) VALUES ({placeholders})"
    stmt = ibm_db.prepare(conn, sql)
    for i, val in enumerate(params, start=1):
        ibm_db.bind_param(stmt, i, val)
    if not ibm_db.execute(stmt):
        raise RuntimeError(f"Insert failed: {ibm_db.stmt_errormsg()}")
    ibm_db.commit(conn) 