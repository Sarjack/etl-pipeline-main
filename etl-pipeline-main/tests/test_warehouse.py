"""Tests for the DuckDB warehouse loader and the dbt project."""
import duckdb
import pandas as pd

from src.data_generator.backfill import build_backfill
from src.warehouse import load_warehouse
from tests.helpers import END, fake_mysql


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
