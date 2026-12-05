"""Reset the database to an empty, known state for demos."""
from pathlib import Path
from typing import Dict

from src.config.settings import INVALID_REFUND_CSV
from src.pipeline.state import ensure_schema

SOURCE_TABLES = ["users", "transaction", "refund_detail"]
PIPELINE_TABLES = ["signup_metrics", "sales_metrics", "valid_refund", "pipeline_watermark", "refund_risk_score"]


def reset_database(db, invalid_refund_csv: str = INVALID_REFUND_CSV) -> Dict[str, int]:
    """Empty the shop's source tables and every pipeline table.

    Returns the number of rows each table held before the reset.
    """
    ensure_schema(db)
    removed = {}
    for table in SOURCE_TABLES + PIPELINE_TABLES:
        row = db.execute_query(f"SELECT COUNT(*) AS n FROM `{table}`", fetch=True, fetch_all=False)
        removed[table] = row["n"] if row else 0
        db.execute_query(f"TRUNCATE TABLE `{table}`", fetch=False)

    csv_path = Path(invalid_refund_csv)
    if csv_path.exists():
        csv_path.unlink()
    return removed
