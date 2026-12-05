"""Run the dbt project in analytics/ against the DuckDB warehouse."""
import os
from pathlib import Path
from typing import List, Optional

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DBT_PROJECT_DIR = PROJECT_ROOT / "analytics"


def run_dbt(args: List[str], warehouse_path: str, extra_args: Optional[List[str]] = None) -> bool:
    """Invoke dbt in-process, e.g. run_dbt(["build"], path). Returns True on success.

    extra_args are appended after the command's own arguments, e.g.
    ["--target-path", tmp] to keep build artifacts out of analytics/target.
    """
    from dbt.cli.main import dbtRunner

    os.environ["DUCKDB_PATH"] = str(Path(warehouse_path).resolve())
    result = dbtRunner().invoke(
        args
        + ["--project-dir", str(DBT_PROJECT_DIR), "--profiles-dir", str(DBT_PROJECT_DIR)]
        + (extra_args or [])
    )
    return bool(result.success)
