"""Shared fixtures."""
import pandas as pd
import pytest

from src.data_generator.backfill import build_backfill
from src.warehouse import load_warehouse, run_dbt
from tests.helpers import END, fake_mysql


@pytest.fixture(scope="session")
def built_warehouse(tmp_path_factory):
    """40 days of generated history loaded into DuckDB, with every dbt model built.

    Returns (dbt_succeeded, warehouse_path, backfill_data).
    """
    tmp = tmp_path_factory.mktemp("warehouse")
    path = str(tmp / "wh.duckdb")
    data = build_backfill(pd.read_csv("dataset/product_table.csv"), days=40, seed=3, end=END)
    load_warehouse(fake_mysql(data), path, rejected_csv=str(tmp / "missing.csv"))
    ok = run_dbt(["build"], path, ["--target-path", str(tmp / "target"), "--log-path", str(tmp / "logs")])
    return ok, path, data
