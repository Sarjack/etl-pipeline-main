"""Tests for the DuckDB warehouse loader and the dbt project."""
from datetime import datetime

import duckdb
import pandas as pd
import pytest

from src.data_generator.backfill import build_backfill
from src.warehouse import load_warehouse, run_dbt

END = datetime(2026, 12, 5, 22, 0)


def rows_as_dicts(rows, columns):
    return [dict(zip(columns, row)) for row in rows]


def fake_mysql(data=None):
    """fetch_rows stand-in that serves backfill rows for the shop tables."""
    def fetch(query):
        if data is None:
            return []
        if "FROM users" in query:
            return rows_as_dicts(data.users, ["user_id", "user_email", "user_name", "source", "is_prime", "signup_time"])
        if "FROM `transaction`" in query:
            return rows_as_dicts(data.transactions, ["transaction_id", "user_id", "product_id", "transaction_time", "price"])
        if "FROM refund_detail" in query:
            return rows_as_dicts(data.tickets, ["ticket_id", "user_name", "transaction_id", "transaction_amount", "ticket_raise_time"])
        return []
    return fetch


def test_empty_sources_still_get_typed_tables(tmp_path):
    path = str(tmp_path / "wh.duckdb")
    counts = load_warehouse(fake_mysql(), path, rejected_csv=str(tmp_path / "missing.csv"))

    assert counts["users"] == 0 and counts["products"] == 100
    with duckdb.connect(path) as con:
        types = dict(con.execute(
            "select column_name, data_type from information_schema.columns "
            "where table_schema = 'raw' and table_name = 'transactions'"
        ).fetchall())
    assert types["transaction_time"] == "TIMESTAMP"
    assert types["price"] == "BIGINT"


def test_reload_replaces_previous_snapshot(tmp_path):
    path = str(tmp_path / "wh.duckdb")
    data = build_backfill(pd.read_csv("dataset/product_table.csv"), days=5, seed=1, end=END)
    load_warehouse(fake_mysql(data), path, rejected_csv=str(tmp_path / "missing.csv"))
    counts = load_warehouse(fake_mysql(), path, rejected_csv=str(tmp_path / "missing.csv"))

    with duckdb.connect(path) as con:
        assert con.execute("select count(*) from raw.users").fetchone()[0] == 0
    assert counts["users"] == 0


@pytest.fixture(scope="module")
def built_warehouse(tmp_path_factory):
    """Load 40 days of generated history and run the full dbt build on it."""
    tmp = tmp_path_factory.mktemp("warehouse")
    path = str(tmp / "wh.duckdb")
    data = build_backfill(pd.read_csv("dataset/product_table.csv"), days=40, seed=3, end=END)
    load_warehouse(fake_mysql(data), path, rejected_csv=str(tmp / "missing.csv"))
    ok = run_dbt(["build"], path, ["--target-path", str(tmp / "target"), "--log-path", str(tmp / "logs")])
    return ok, path, data


def test_dbt_build_passes(built_warehouse):
    ok, _, _ = built_warehouse
    assert ok


def test_marts_match_sources(built_warehouse):
    _, path, data = built_warehouse
    with duckdb.connect(path) as con:
        units, revenue = con.execute("select sum(units), sum(revenue) from marts.fct_daily_sales").fetchone()
        signups = con.execute("select sum(signups) from marts.fct_daily_signups").fetchone()[0]
        tickets = con.execute("select count(*) from marts.ml_refund_features").fetchone()[0]
    assert units == len(data.transactions)
    assert revenue == sum(t[4] for t in data.transactions)
    assert signups == len(data.users)
    assert tickets == len(data.tickets)


def test_ml_features_separate_refund_abusers(built_warehouse):
    _, path, data = built_warehouse
    abusers = data.manifest["refund_abuser_user_ids"]
    with duckdb.connect(path) as con:
        con.execute("create temp table abusers as select unnest(?::varchar[]) as user_id", [abusers])
        rows = dict(
            (is_abuser, (hours, rate))
            for is_abuser, hours, rate in con.execute(
                """
                select a.user_id is not null, median(hours_since_purchase), avg(prior_refund_rate)
                from marts.ml_refund_features f left join abusers a using (user_id)
                where transaction_found group by 1
                """
            ).fetchall()
        )
    abuser_hours, abuser_rate = rows[True]
    normal_hours, normal_rate = rows[False]
    assert abuser_hours < normal_hours / 3
    assert abuser_rate > 5 * normal_rate
