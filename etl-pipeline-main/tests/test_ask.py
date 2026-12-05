"""Tests for questions in plain English: guardrails, retries and the evaluation.

The LLM is replaced by scripted replies, so these run without Ollama.
"""

import duckdb
import pytest
import requests

from src.ai import ask as ask_module
from src.ai.ask import UnsafeQuery, ask, check_sql, connect, describe_marts, extract_sql, run_sql
from src.ai.eval_ask import CASES, Case, evaluate, matches


@pytest.fixture(scope="module")
def warehouse(built_warehouse, tmp_path_factory):
    """A copy of the generated warehouse that nothing else has open.

    (dbt, run in-process by the fixture, keeps its own connection, and DuckDB
    will not open the same file read-only next to it.)
    """
    ok, path, data = built_warehouse
    assert ok
    copy = (tmp_path_factory.mktemp("ask") / "wh.duckdb").as_posix()
    # Windows will not let a plain file copy read the open database: copy through DuckDB
    with duckdb.connect(path) as con:
        source = con.execute("select current_database()").fetchone()[0]
        con.execute(f"attach '{copy}' as ask_copy")
        con.execute(f"copy from database {source} to ask_copy")
        con.execute("detach ask_copy")
    return copy


def scripted(*replies):
    """chat() stand-in that returns the given replies in turn and records prompts."""
    calls = []

    def chat(messages):
        calls.append(messages)
        return replies[len(calls) - 1]
    chat.calls = calls
    return chat


# --- Guardrails ----------------------------------------------------------------

@pytest.mark.parametrize("sql, reason", [
    ("delete from marts.dim_customers", "Only SELECT"),
    ("select 1; select 2", "exactly one statement"),
    ("select * from raw.users", "raw.users is not allowed"),
    ("select * from staging.stg_users", "raw.users is not allowed"),  # a view over raw data
    ("select * from read_csv('C:/Windows/win.ini')", "cannot be checked"),
    ("select * from fct_daily_sales", "not allowed"),  # must say marts.
    ('select * from raw.users "marts.fct_daily_sales"', "raw.users is not allowed"),  # alias disguise
    ("select * from marts.fct_daily_sales s join raw.users u on true", "raw.users is not allowed"),
])
def test_unsafe_queries_are_blocked(warehouse, sql, reason):
    with connect(warehouse) as con, pytest.raises(UnsafeQuery, match=reason):
        check_sql(con, sql)


def test_marts_queries_pass(warehouse):
    sql = ("with daily as (select sale_date, sum(units) as units from marts.fct_daily_sales group by 1) "
           "select avg(units) from daily join marts.fct_daily_signups s on s.signup_date = daily.sale_date")
    with connect(warehouse) as con:
        assert check_sql(con, sql) == sql
        # aliases, quoting, case and the catalog prefix are all fine
        for ok in ("select * from marts.fct_daily_sales as s", "select * from MARTS.FCT_DAILY_SALES",
                   'select * from "marts"."dim_customers" c', "select * from wh.marts.dim_customers d"):
            check_sql(con, ok)


def test_connection_cannot_write_or_read_files(warehouse):
    with connect(warehouse) as con:
        with pytest.raises(duckdb.Error):
            con.execute("create table marts.x as select 1")
        with pytest.raises(duckdb.Error):
            con.execute("select * from read_csv('dataset/product_table.csv')")


def test_row_cap_and_timeout(warehouse):
    with connect(warehouse) as con:
        columns, rows, truncated = run_sql(con, "select * from range(10)", max_rows=5)
        assert columns == ["range"] and len(rows) == 5 and truncated
        with pytest.raises(TimeoutError):
            run_sql(con, "select count(*) from range(100000000000)", timeout_s=0.5)


def test_marts_hold_no_personal_data(warehouse):
    with connect(warehouse) as con:
        personal = con.execute(
            "select table_name, column_name from information_schema.columns "
            "where table_schema = 'marts' and (column_name like '%email%' or column_name like '%name%')"
        ).fetchall()
    assert personal == []


def test_prompt_describes_every_mart_with_values(warehouse):
    with connect(warehouse) as con:
        schema = describe_marts(con)
    for mart in ask_module.MARTS:
        assert f"marts.{mart}:" in schema
    assert "'Instagram'" in schema  # channel values listed
    assert "Share of signups that took Prime" in schema  # dbt description included


# --- Asking ----------------------------------------------------------------------

def test_extract_sql():
    assert extract_sql("Here:\n```sql\nSELECT 1;\n```\nDone") == "SELECT 1"
    assert extract_sql("SELECT 2") == "SELECT 2"


def test_answers_with_the_model_sql(warehouse):
    chat = scripted("```sql\nSELECT channel, SUM(signups) AS signups FROM marts.fct_daily_signups "
                    "GROUP BY channel ORDER BY signups DESC LIMIT 1\n```")
    answer = ask("Which channel brings the most signups?", warehouse, chat=chat)
    assert answer.ok and answer.attempts == 1
    assert answer.columns == ["channel", "signups"] and len(answer.rows) == 1
    assert "Which channel brings the most signups?" == chat.calls[0][-1]["content"]


def test_failed_sql_goes_back_to_the_model_once(warehouse):
    chat = scripted("SELECT nope FROM marts.fct_daily_sales",
                    "SELECT SUM(units) AS units FROM marts.fct_daily_sales")
    answer = ask("How many units?", warehouse, chat=chat)
    assert answer.ok and answer.attempts == 2
    assert "nope" in chat.calls[1][-1]["content"]  # the error was fed back


def test_gives_up_after_two_unsafe_attempts(warehouse):
    chat = scripted("SELECT * FROM raw.users", "SELECT email FROM raw.users")
    answer = ask("Show me emails", warehouse, chat=chat)
    assert not answer.ok and answer.attempts == 2
    assert "not allowed" in answer.error and answer.rows == []


def test_unreachable_model(warehouse):
    def chat(messages):
        raise requests.ConnectionError("refused")
    answer = ask("Anything?", warehouse, chat=chat)
    assert not answer.ok and "Could not reach the language model" in answer.error


def test_empty_question():
    assert ask("   ").error == "Ask a question."


# --- Evaluation ----------------------------------------------------------------------

def answer_with(rows, error=None):
    return ask_module.Answer(question="q", rows=rows, error=error)


def test_matching_rules():
    assert matches(answer_with([["Email", 388, 0.5381]]), [["Email"]], ordered=False)  # extra columns ok
    assert matches(answer_with([[53.81]]), [[0.5381]], ordered=False)  # percent vs share
    assert matches(answer_with([["2026-11-01", 75]]), [[__import__("datetime").date(2026, 11, 1)]], False)
    assert not matches(answer_with([["Email"], ["Organic"]]), [["Email"]], ordered=False)  # row count
    assert not matches(answer_with([["b"], ["a"]]), [["a"], ["b"]], ordered=True)
    assert matches(answer_with([["b"], ["a"]]), [["a"], ["b"]], ordered=False)
    assert not matches(answer_with([], error="boom"), [], ordered=False)


def test_reference_answers_score_full_marks(warehouse):
    """A model that writes exactly the reference SQL must pass every case."""
    by_question = {case.question: case.reference_sql for case in CASES}

    def perfect(question, path):
        return ask(question, path, chat=lambda messages: by_question[question])

    result = evaluate(warehouse, asker=perfect)
    assert result["passed"] == result["total"] == len(CASES)


def test_wrong_answers_fail(warehouse):
    cases = [Case("Which brand sold the most units?",
                  "select brand from marts.fct_daily_sales group by brand order by sum(units) desc limit 1")]

    def wrong(question, path):
        return ask(question, path, chat=lambda m: "select brand from marts.fct_daily_sales "
                                                  "group by brand order by sum(units) limit 1")

    assert evaluate(warehouse, cases=cases, asker=wrong)["passed"] == 0
