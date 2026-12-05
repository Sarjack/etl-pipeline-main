"""Measure how often the local LLM answers questions correctly.

Each case pairs a question with a reference query written by hand. An answer
passes when it returns the same number of rows (for ranked questions: the
reference rows, in order) and every value of each reference row appears in
the matching answer row. Extra columns are fine; numbers are compared after
rounding, and a share may come back as 0.54 or as 54 (percent).

Most questions target patterns the backfill planted, so a correct answer is
also a check that the patterns can be found by asking.
"""
import re
from dataclasses import dataclass
from typing import Callable, Dict, List, Optional

from src.ai.ask import Answer, ask, connect, run_sql
from src.config.settings import config


@dataclass
class Case:
    question: str
    reference_sql: str
    ordered: bool = False  # compare rows in order (ranked questions)


CASES = [
    Case("Which signup channel brought the most signups?",
         "select channel from marts.fct_daily_signups group by channel order by sum(signups) desc limit 1"),
    Case("Which signup channel has the highest share of Prime members?",
         "select channel from marts.fct_daily_signups group by channel "
         "order by sum(prime_signups) / sum(signups) desc limit 1"),
    Case("Which signup channel has the lowest share of Prime members?",
         "select channel from marts.fct_daily_signups group by channel "
         "order by sum(prime_signups) / sum(signups) limit 1"),
    Case("How many customers signed up in total?",
         "select sum(signups) from marts.fct_daily_signups"),
    Case("On which day were there the most signups without a recorded source?",
         "select signup_date from marts.fct_daily_signups group by signup_date "
         "order by sum(untracked_signups) desc limit 1"),
    Case("What is the total revenue for each product category, highest first?",
         "select category, sum(revenue) from marts.fct_daily_sales group by category order by 2 desc",
         ordered=True),
    Case("Which brand sold the most units?",
         "select brand from marts.fct_daily_sales group by brand order by sum(units) desc limit 1"),
    Case("On which day were the most Samsung units sold?",
         "select sale_date from marts.fct_daily_sales where brand = 'Samsung' "
         "group by sale_date order by sum(units) desc limit 1"),
    Case("How many units were sold below list price in total?",
         "select sum(discounted_units) from marts.fct_daily_sales"),
    Case("How many refund tickets were accepted and how many rejected?",
         "select decision, count(*) from marts.ml_refund_features "
         "where decision in ('accepted', 'rejected') group by decision"),
    Case("What is the most common reason for rejecting a refund?",
         "select reject_reason from marts.ml_refund_features where decision = 'rejected' "
         "group by reject_reason order by count(*) desc limit 1"),
    Case("How many refund tickets claimed more than the price paid?",
         "select count(*) from marts.ml_refund_features where claim_ratio > 1"),
    Case("How many customers have asked for a refund on more than half of their purchases?",
         "select count(*) from marts.dim_customers where refund_rate > 0.5"),
    Case("Which customer has spent the most? Give the user id.",
         "select user_id from marts.dim_customers order by total_spent desc limit 1"),
    Case("What is the average revenue per day in the last 7 days?",
         "select sum(revenue) / 7 from marts.fct_daily_sales where sale_date > current_date - interval 7 day"),
]


def _norm(value) -> List[str]:
    """Comparable forms of a value: text, rounded number, and percent form."""
    if value is None:
        return ["none"]
    if isinstance(value, bool):
        return [str(value).lower()]
    if isinstance(value, (int, float)) or hasattr(value, "__float__"):
        number = float(value)
        forms = [f"{number:.2f}", f"{round(number):d}"]
        if abs(number) <= 1:
            forms.append(f"{number * 100:.2f}")
        return forms
    text = value.isoformat() if hasattr(value, "isoformat") else str(value).strip().lower()
    return [text[:10]] if re.match(r"\d{4}-\d{2}-\d{2}", text) else [text]


def _row_contains(answer_row: list, reference_row: list) -> bool:
    answer_forms = set()
    for value in answer_row:
        answer_forms.update(_norm(value))
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            answer_forms.add(f"{float(value) / 100:.2f}")  # percent back to a share
    return all(any(form in answer_forms for form in _norm(v)) for v in reference_row)


def matches(answer: Answer, reference_rows: List[list], ordered: bool) -> bool:
    if not answer.ok or len(answer.rows) != len(reference_rows):
        return False
    if ordered:
        return all(_row_contains(a, r) for a, r in zip(answer.rows, reference_rows))
    remaining = list(answer.rows)
    for reference in reference_rows:
        hit = next((a for a in remaining if _row_contains(a, reference)), None)
        if hit is None:
            return False
        remaining.remove(hit)
    return True


def evaluate(
    warehouse_path: Optional[str] = None,
    cases: List[Case] = CASES,
    asker: Callable[..., Answer] = ask,
    on_result: Optional[Callable[[Case, Answer, bool], None]] = None,
) -> Dict:
    warehouse_path = warehouse_path or config.warehouse.path
    with connect(warehouse_path) as con:
        references = [run_sql(con, case.reference_sql)[1] for case in cases]
    results = []
    for case, reference in zip(cases, references):
        answer = asker(case.question, warehouse_path)
        passed = matches(answer, reference, case.ordered)
        results.append({"question": case.question, "passed": passed, "sql": answer.sql,
                        "error": answer.error, "attempts": answer.attempts,
                        "seconds": round(answer.seconds, 1), "expected": reference[:5],
                        "got": answer.rows[:5]})
        if on_result:
            on_result(case, answer, passed)
    passed = sum(r["passed"] for r in results)
    return {
        "model": config.ai.model,
        "passed": passed,
        "total": len(results),
        "accuracy": round(passed / len(results), 3) if results else None,
        "needed_retry": sum(r["attempts"] > 1 for r in results),
        "average_seconds": round(sum(r["seconds"] for r in results) / len(results), 1) if results else None,
        "results": results,
    }
