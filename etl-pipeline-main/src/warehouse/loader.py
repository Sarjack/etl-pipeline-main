"""Copy shop and pipeline data into the DuckDB analytics warehouse.

Every run replaces the `raw` schema in one transaction, so the warehouse is
always a consistent snapshot. Tables are created with explicit types so an
empty source table still produces the right columns for dbt.
"""
from datetime import datetime
from pathlib import Path
from typing import Callable, Dict, List

import duckdb
import pandas as pd

from src.config.settings import INVALID_REFUND_CSV, PRODUCTS_CSV

# (raw table, columns with DuckDB types, MySQL query or None for file sources)
MYSQL_TABLES = [
    ("users",
     [("user_id", "VARCHAR"), ("user_email", "VARCHAR"), ("user_name", "VARCHAR"),
      ("source", "VARCHAR"), ("is_prime", "INTEGER"), ("signup_time", "TIMESTAMP")],
     "SELECT user_id, user_email, user_name, source, is_prime, signup_time FROM users"),
    ("transactions",
     [("transaction_id", "VARCHAR"), ("user_id", "VARCHAR"), ("product_id", "VARCHAR"),
      ("transaction_time", "TIMESTAMP"), ("price", "BIGINT")],
     "SELECT transaction_id, user_id, product_id, transaction_time, price FROM `transaction`"),
    ("refund_tickets",
     [("ticket_id", "VARCHAR"), ("user_name", "VARCHAR"), ("transaction_id", "VARCHAR"),
      ("transaction_amount", "BIGINT"), ("ticket_raise_time", "TIMESTAMP")],
     "SELECT ticket_id, user_name, transaction_id, transaction_amount, ticket_raise_time FROM refund_detail"),
    ("valid_refunds",
     [("ticket_id", "VARCHAR"), ("transaction_id", "VARCHAR"), ("user_id", "VARCHAR"),
      ("price", "BIGINT"), ("ticket_raise_time", "TIMESTAMP")],
     "SELECT ticket_id, transaction_id, user_id, price, ticket_raise_time FROM valid_refund"),
    ("signup_metrics",
     [("bucket_start", "TIMESTAMP"), ("bucket_end", "TIMESTAMP"), ("source", "VARCHAR"),
      ("signups", "BIGINT"), ("prime_signups", "BIGINT")],
     "SELECT bucket_start, bucket_end, source, signups, prime_signups FROM signup_metrics"),
    ("sales_metrics",
     [("bucket_start", "TIMESTAMP"), ("bucket_end", "TIMESTAMP"), ("dimension", "VARCHAR"),
      ("dimension_value", "VARCHAR"), ("units", "BIGINT"), ("revenue", "BIGINT")],
     "SELECT bucket_start, bucket_end, dimension, dimension_value, units, revenue FROM sales_metrics"),
    ("pipeline_watermarks",
     [("pipeline_name", "VARCHAR"), ("last_processed_at", "TIMESTAMP")],
     "SELECT pipeline_name, last_processed_at FROM pipeline_watermark"),
]

PRODUCT_COLUMNS = [("product_id", "VARCHAR"), ("product_name", "VARCHAR"),
                   ("product_category", "VARCHAR"), ("product_price", "BIGINT")]
REJECTED_COLUMNS = [("ticket_id", "VARCHAR"), ("user_name", "VARCHAR"), ("transaction_id", "VARCHAR"),
                    ("transaction_amount", "BIGINT"), ("ticket_raise_time", "TIMESTAMP"),
                    ("refund_reject_reason", "VARCHAR")]


def _replace_table(con, table: str, columns: List[tuple], frame: pd.DataFrame) -> int:
    ddl = ", ".join(f'"{name}" {dtype}' for name, dtype in columns)
    con.execute(f'CREATE OR REPLACE TABLE raw."{table}" ({ddl})')
    if frame.empty:
        return 0
    frame = frame[[name for name, _ in columns]]
    con.register("incoming", frame)
    casts = ", ".join(f'CAST("{name}" AS {dtype})' for name, dtype in columns)
    con.execute(f'INSERT INTO raw."{table}" SELECT {casts} FROM incoming')
    con.unregister("incoming")
    return len(frame)


def _read_csv(path: Path, columns: List[tuple]) -> pd.DataFrame:
    if not path.exists():
        return pd.DataFrame(columns=[name for name, _ in columns])
    return pd.read_csv(path)


def load_warehouse(
    fetch_rows: Callable[[str], list],
    warehouse_path: str,
    products_csv: str = PRODUCTS_CSV,
    rejected_csv: str = INVALID_REFUND_CSV,
) -> Dict[str, int]:
    """Replace the warehouse's raw schema with a fresh copy of all sources.

    Args:
        fetch_rows: runs a MySQL query and returns a list of dict rows
        warehouse_path: DuckDB file to write (created if missing)

    Returns:
        Row count per raw table
    """
    frames = {}
    for table, columns, query in MYSQL_TABLES:
        frames[table] = (pd.DataFrame(fetch_rows(query) or [], columns=[c for c, _ in columns]), columns)
    frames["products"] = (_read_csv(Path(products_csv), PRODUCT_COLUMNS), PRODUCT_COLUMNS)
    frames["rejected_refunds"] = (_read_csv(Path(rejected_csv), REJECTED_COLUMNS), REJECTED_COLUMNS)

    Path(warehouse_path).parent.mkdir(parents=True, exist_ok=True)
    counts = {}
    with duckdb.connect(warehouse_path) as con:
        con.execute("BEGIN TRANSACTION")
        try:
            con.execute("CREATE SCHEMA IF NOT EXISTS raw")
            for table, (frame, columns) in frames.items():
                counts[table] = _replace_table(con, table, columns, frame)
            con.execute("CREATE OR REPLACE TABLE raw.load_log (table_name VARCHAR, row_count BIGINT, loaded_at TIMESTAMP)")
            loaded_at = datetime.now().replace(microsecond=0)
            con.executemany("INSERT INTO raw.load_log VALUES (?, ?, ?)",
                            [(t, n, loaded_at) for t, n in counts.items()])
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise
    return counts
