"""Answer plain-English questions about the shop with a local LLM.

The LLM (through Ollama) sees only a description of the analytics marts and
writes one SQL query; this module checks it and runs it against DuckDB.

Guardrails, in order:
1. exactly one statement, and it must be a SELECT;
2. every table it reads (DuckDB resolves views to their tables) must be one
   of the marts, which hold no names or emails;
3. it runs on a read-only connection with file and network access disabled,
   returns at most MAX_ROWS rows and is cancelled after QUERY_TIMEOUT_S.
If the SQL fails a check or errors, the error goes back to the LLM for one
more attempt.
"""
import re
import threading
import time
from dataclasses import dataclass, field
from typing import Callable, Dict, List, Optional

import duckdb
import requests
import yaml

from src.config.settings import PROJECT_ROOT, config

MARTS = ["fct_daily_sales", "fct_daily_signups", "dim_customers", "ml_refund_features"]
ALLOWED_TABLES = {f"marts.{name}" for name in MARTS}
MARTS_DOCS = PROJECT_ROOT / "analytics" / "models" / "marts" / "_marts.yml"
MAX_ROWS = 200
QUERY_TIMEOUT_S = 10
MAX_ATTEMPTS = 2
# List a text column's values in the prompt when it has at most this many
MAX_LISTED_VALUES = 12

SYSTEM_PROMPT = """You are a data analyst for an online shop. You answer questions by writing one DuckDB SQL query.

Rules:
- Use only these tables. Write their names exactly as shown, with the marts. prefix.
- Write a single SELECT statement (WITH ... SELECT is fine). Never modify data.
- Give columns clear names with AS. Round decimals to 2 places.
- The daily tables have one row per day AND category/brand (sales) or per day AND channel (signups).
  Counts are columns: use SUM(signups), SUM(units), never COUNT(*) of rows. For per-day figures,
  first SUM per day, then average those daily totals.
- Dates: "today" is {today}. The data covers {first_day} to {last_day}.
- For "top"/"most" questions, ORDER BY and LIMIT. Never return more than 50 rows.
- Reply with only the SQL in a ```sql block, no explanation.

Tables:
{schema}"""

EXAMPLES = [
    ("Which category had the most revenue in the last 30 days?",
     "SELECT category, SUM(revenue) AS revenue\n"
     "FROM marts.fct_daily_sales\n"
     "WHERE sale_date >= current_date - INTERVAL 30 DAY\n"
     "GROUP BY category\nORDER BY revenue DESC\nLIMIT 1"),
    ("How many refund tickets were rejected, by reason?",
     "SELECT reject_reason, COUNT(*) AS tickets\n"
     "FROM marts.ml_refund_features\n"
     "WHERE decision = 'rejected'\n"
     "GROUP BY reject_reason\nORDER BY tickets DESC"),
]


class UnsafeQuery(ValueError):
    """The generated SQL failed a guardrail check."""


@dataclass
class Answer:
    question: str
    sql: Optional[str] = None
    columns: List[str] = field(default_factory=list)
    rows: List[list] = field(default_factory=list)
    truncated: bool = False
    attempts: int = 0
    seconds: float = 0.0
    model: str = ""
    error: Optional[str] = None

    @property
    def ok(self) -> bool:
        return self.error is None

    def to_dict(self) -> Dict:
        return {
            "question": self.question, "sql": self.sql, "columns": self.columns,
            "rows": self.rows, "row_count": len(self.rows), "truncated": self.truncated,
            "attempts": self.attempts, "seconds": round(self.seconds, 1),
            "model": self.model, "error": self.error,
        }


# --- Warehouse access -------------------------------------------------------------

def connect(warehouse_path: str):
    """Read-only connection that cannot read files or the network."""
    return duckdb.connect(warehouse_path, read_only=True, config={"enable_external_access": False})


def describe_marts(con) -> str:
    """Schema text for the prompt: tables, column types, dbt descriptions, values."""
    docs = {}
    if MARTS_DOCS.exists():
        for model in yaml.safe_load(MARTS_DOCS.read_text(encoding="utf-8"))["models"]:
            docs[model["name"]] = model
    lines = []
    for name in MARTS:
        model = docs.get(name, {})
        column_docs = {c["name"]: c.get("description", "") for c in model.get("columns", [])}
        lines.append(f"\nmarts.{name}: {' '.join(model.get('description', '').split())}")
        columns = con.execute(
            "select column_name, data_type from information_schema.columns "
            "where table_schema = 'marts' and table_name = ? order by ordinal_position", [name]
        ).fetchall()
        for column, dtype in columns:
            note = column_docs.get(column, "")
            if dtype == "VARCHAR" and not column.endswith("_id"):
                values = con.execute(
                    f'select distinct "{column}" from marts."{name}" where "{column}" is not null '
                    f"order by 1 limit {MAX_LISTED_VALUES + 1}"
                ).fetchall()
                if len(values) <= MAX_LISTED_VALUES:
                    note = (note + " " if note else "") + "Values: " + ", ".join(repr(v[0]) for v in values)
            lines.append(f"  - {column} {dtype}" + (f": {note}" if note else ""))
    return "\n".join(lines)


def date_range(con):
    return con.execute("select min(sale_date), max(sale_date) from marts.fct_daily_sales").fetchone()


def check_sql(con, sql: str) -> str:
    """Return the SQL if it passes the guardrails, else raise UnsafeQuery."""
    statements = con.extract_statements(sql)
    if len(statements) != 1:
        raise UnsafeQuery(f"Write exactly one statement (got {len(statements)}).")
    if statements[0].type != duckdb.StatementType.SELECT:
        raise UnsafeQuery("Only SELECT queries are allowed.")
    catalog = con.execute("select current_database()").fetchone()[0].lower() + "."
    try:
        tables = con.get_table_names(sql, qualified=True)
    except duckdb.Error as e:
        raise UnsafeQuery(f"Query cannot be checked: {e}") from e
    for table in tables:
        # DuckDB reports "schema.table AS alias"; the part before AS is the real table
        name = re.split(r"\s+AS\s+", table, maxsplit=1)[0].strip().lower()
        name = name[len(catalog):] if name.startswith(catalog) else name
        if name not in ALLOWED_TABLES:
            raise UnsafeQuery(f"Table {name} is not allowed. Use only: {', '.join(sorted(ALLOWED_TABLES))}.")
    return sql


def run_sql(con, sql: str, max_rows: int = MAX_ROWS, timeout_s: float = QUERY_TIMEOUT_S):
    """Run a checked query with a row cap and a time limit."""
    timer = threading.Timer(timeout_s, con.interrupt)
    timer.start()
    try:
        cursor = con.execute(sql)
        rows = cursor.fetchmany(max_rows + 1)
        columns = [d[0] for d in cursor.description]
    except duckdb.InterruptException as e:
        raise TimeoutError(f"Query took longer than {timeout_s} s") from e
    finally:
        timer.cancel()
    return columns, [list(r) for r in rows[:max_rows]], len(rows) > max_rows


# --- LLM ---------------------------------------------------------------------------

def extract_sql(reply: str) -> str:
    block = re.search(r"```(?:sql)?\s*(.*?)```", reply, re.S | re.I)
    sql = (block.group(1) if block else reply).strip()
    return sql.rstrip(";").strip()


def ollama_chat(messages: List[Dict], model: Optional[str] = None) -> str:
    response = requests.post(
        f"{config.ai.ollama_url}/api/chat",
        json={
            "model": model or config.ai.model,
            "messages": messages,
            "stream": False,
            "keep_alive": "30m",
            "options": {"temperature": 0, "num_ctx": 4096},
        },
        timeout=config.ai.timeout_seconds,
    )
    response.raise_for_status()
    return response.json()["message"]["content"]


def ollama_status() -> Dict:
    """Whether Ollama is reachable and the configured model is downloaded."""
    try:
        tags = requests.get(f"{config.ai.ollama_url}/api/tags", timeout=3).json()
    except requests.RequestException:
        return {"ollama": False, "model": config.ai.model, "model_ready": False,
                "hint": "Start Ollama (it runs in the system tray), or run: ollama serve"}
    names = {m["name"] for m in tags.get("models", [])}
    ready = config.ai.model in names or f"{config.ai.model}:latest" in names
    return {"ollama": True, "model": config.ai.model, "model_ready": ready,
            "hint": None if ready else f"Download the model: ollama pull {config.ai.model}"}


def preload_model() -> bool:
    """Ask Ollama to load the model into memory; False if Ollama is not available."""
    if not ollama_status()["model_ready"]:
        return False
    try:
        requests.post(f"{config.ai.ollama_url}/api/generate",
                      json={"model": config.ai.model, "keep_alive": "30m"},
                      timeout=config.ai.timeout_seconds).raise_for_status()
        return True
    except requests.RequestException:
        return False


def build_messages(schema: str, today, first_day, last_day, question: str) -> List[Dict]:
    messages = [{"role": "system", "content": SYSTEM_PROMPT.format(
        schema=schema, today=today, first_day=first_day, last_day=last_day)}]
    for example_question, example_sql in EXAMPLES:
        messages.append({"role": "user", "content": example_question})
        messages.append({"role": "assistant", "content": f"```sql\n{example_sql}\n```"})
    messages.append({"role": "user", "content": question})
    return messages


# --- Entry point ---------------------------------------------------------------------

def ask(
    question: str,
    warehouse_path: Optional[str] = None,
    chat: Callable[[List[Dict]], str] = ollama_chat,
) -> Answer:
    """Turn a question into checked SQL, run it, and return the result."""
    started = time.perf_counter()
    answer = Answer(question=question.strip(), model=config.ai.model)
    if not answer.question:
        answer.error = "Ask a question."
        return answer

    try:
        con = connect(warehouse_path or config.warehouse.path)
    except duckdb.Error as e:
        answer.error = f"The warehouse is not available right now (is a warehouse build running?): {e}"
        return answer

    with con:
        first_day, last_day = date_range(con)
        messages = build_messages(describe_marts(con), last_day, first_day, last_day, answer.question)
        while answer.attempts < MAX_ATTEMPTS:
            answer.attempts += 1
            try:
                reply = chat(messages)
            except requests.RequestException as e:
                answer.error = f"Could not reach the language model at {config.ai.ollama_url}: {e}"
                break
            answer.sql = extract_sql(reply)
            try:
                check_sql(con, answer.sql)
                answer.columns, answer.rows, answer.truncated = run_sql(con, answer.sql)
                answer.error = None
                break
            except (UnsafeQuery, TimeoutError, duckdb.Error) as e:
                answer.error = f"{type(e).__name__}: {e}"
                messages += [
                    {"role": "assistant", "content": reply},
                    {"role": "user", "content": f"That query failed: {answer.error}\n"
                                                f"Fix it. Reply with only the corrected SQL."},
                ]
    answer.rows = [[_jsonable(v) for v in row] for row in answer.rows]
    answer.seconds = time.perf_counter() - started
    return answer


def _jsonable(value):
    if hasattr(value, "isoformat"):
        return value.isoformat()
    if isinstance(value, float):
        return round(value, 4)
    if hasattr(value, "__float__") and not isinstance(value, (int, bool)):
        return round(float(value), 4)
    return value
