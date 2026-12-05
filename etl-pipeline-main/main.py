#!/usr/bin/env python3
"""Main entry point for the ETL Pipeline application."""
import argparse
import sys
from pathlib import Path

# Add project root to path
sys.path.insert(0, str(Path(__file__).parent))


def run_api():
    """Start the FastAPI server."""
    from src.api.main import start_server
    start_server()


def run_pipeline(pipeline_name: str, time_range: int = None, full_refresh: bool = False):
    """Run a specific pipeline."""
    from src.pipeline import UserPipeline, TransactionPipeline, RefundPipeline
    from src.utils.database import DatabaseConnection

    DatabaseConnection.initialize_pool()

    pipelines = {
        "user": UserPipeline,
        "transaction": TransactionPipeline,
        "refund": RefundPipeline
    }

    if pipeline_name not in pipelines:
        print(f"Unknown pipeline: {pipeline_name}")
        print(f"Available: {', '.join(pipelines.keys())}")
        sys.exit(1)

    pipeline = pipelines[pipeline_name]()
    result = pipeline.run(time_range_minutes=time_range, full_refresh=full_refresh)

    print(f"\nPipeline: {result['pipeline']}")
    print(f"Status: {result['status']}")
    if result.get("records_processed"):
        print(f"Records processed: {result['records_processed']}")
    if result.get("window_start"):
        print(f"Window: {result['window_start']} -> {result['window_end']}")
        print(f"Watermark: {result.get('watermark')}")
    if result.get("duration_seconds"):
        print(f"Duration: {result['duration_seconds']:.2f}s")
    if result.get("error"):
        print(f"Error: {result['error']}")

    return result


def run_all_pipelines(time_range: int = None, full_refresh: bool = False):
    """Run all pipelines."""
    from src.api.pipeline_manager import get_pipeline_manager

    manager = get_pipeline_manager()
    results = manager.run_all_pipelines(
        time_range_minutes=time_range, parallel=True, full_refresh=full_refresh
    )

    print("\n" + "=" * 50)
    print("PIPELINE EXECUTION SUMMARY")
    print("=" * 50)

    for result in results:
        status_icon = "OK" if result["status"] == "success" else "FAIL"
        line = f"{result['pipeline']}: [{status_icon}] {result.get('records_processed', 0)} records"
        if result.get("watermark"):
            line += f" (watermark {result['watermark']})"
        if result.get("error"):
            line += f" - {result['error']}"
        print(line)

    return results


def generate_data(users: int = 100, transactions: int = 25, refunds: int = 10):
    """Generate test data."""
    from src.data_generator import run_data_generators
    from src.utils.database import DatabaseConnection

    DatabaseConnection.initialize_pool()

    result = run_data_generators(
        user_count=users,
        transaction_count=transactions,
        refund_count=refunds
    )

    print(f"\nGenerated: {result['users']} users, {result['transactions']} transactions, {result['refunds']} refunds")
    return result


def backfill(days: int = 90, seed: int = 42):
    """Generate shop history with planted patterns."""
    import pandas as pd
    from src.data_generator.backfill import build_backfill, write_backfill, save_manifest
    from src.pipeline.state import ensure_schema
    from src.utils.database import DatabaseConnection

    DatabaseConnection.initialize_pool()
    ensure_schema(DatabaseConnection)

    from src.config.settings import PRODUCTS_CSV
    data = build_backfill(pd.read_csv(PRODUCTS_CSV), days=days, seed=seed)
    counts = write_backfill(DatabaseConnection, data)
    manifest_path = save_manifest(data)

    print()
    print(f"Backfilled {days} days ({data.manifest['start']} -> {data.manifest['end']}), seed {seed}")
    print(f"  {counts['users']} users, {counts['transactions']} transactions, "
          f"{counts['refund_tickets']} refund tickets ({counts['refund_abusers']} refund abusers)")
    print(f"  Planted patterns: {manifest_path}")
    return data


def reset(confirmed: bool):
    """Empty all shop and pipeline tables."""
    if not confirmed:
        print("This deletes ALL users, transactions, refunds and pipeline results.")
        print("Run again with --yes to confirm.")
        sys.exit(1)

    from src.data_generator.reset import reset_database
    from src.utils.database import DatabaseConnection

    DatabaseConnection.initialize_pool()
    removed = reset_database(DatabaseConnection)
    print("Reset complete. Rows removed: " + ", ".join(f"{t}={n}" for t, n in removed.items()))


def build_warehouse(skip_dbt: bool = False, docs: bool = False) -> bool:
    """Copy MySQL data into DuckDB and build the dbt models and tests."""
    from src.config.settings import config
    from src.utils.database import DatabaseConnection
    from src.warehouse import load_warehouse, run_dbt

    DatabaseConnection.initialize_pool()
    path = config.warehouse.path
    counts = load_warehouse(
        lambda query: DatabaseConnection.execute_query(query, fetch=True, fetch_all=True),
        path,
    )
    print(f"\nLoaded warehouse {path}")
    print("  " + ", ".join(f"{table}={rows}" for table, rows in counts.items()))
    if skip_dbt:
        return True

    print("\nBuilding dbt models and running tests...")
    ok = run_dbt(["build"], path)
    if ok and docs:
        ok = run_dbt(["docs", "generate"], path)
        print("Docs generated: run 'python main.py warehouse-docs' to browse them")
    return ok


def serve_warehouse_docs(port: int = 8080):
    """Serve the dbt documentation site (blocks until stopped)."""
    from src.config.settings import config
    from src.warehouse import run_dbt

    run_dbt(["docs", "serve", "--port", str(port)], config.warehouse.path)


def refund_risk(retrain: bool = True) -> bool:
    """Train and evaluate the refund risk model, then score every ticket."""
    from src.ml.refund_risk import run_refund_risk
    from src.pipeline.state import ensure_schema
    from src.utils.database import DatabaseConnection

    DatabaseConnection.initialize_pool()
    ensure_schema(DatabaseConnection)
    result = run_refund_risk(DatabaseConnection, retrain=retrain)
    if result["status"] != "success":
        print()
        print(f"Refund risk: skipped ({result['reason']})")
        return True

    print()
    print(f"Refund risk model {result['model_version']} "
          f"({'trained' if result['trained'] else 'loaded'})")
    ev = result["evaluation"]
    newer, unseen = ev["newer_tickets"], ev["new_customers"]
    m, rule = newer["model"], newer["rule"]
    print(f"  Newer tickets ({newer['test_tickets']}): AUC {m['auc']}, "
          f"precision {m['precision']:.0%}, recall {m['recall']:.0%} "
          f"(rule: precision {rule['precision']:.0%}, recall {rule['recall']:.0%})")
    print(f"  Abusive tickets the rule accepted: {newer['abusive_accepted_by_rule']}, "
          f"model flags {newer['of_which_model_flags']}")
    print(f"  New customers ({unseen['test_tickets']}): AUC {unseen['model']['auc']}, "
          f"recall {unseen['model']['recall']:.0%}")
    print(f"  Scored {result['scored']} tickets: {result['high_risk']} high risk, "
          f"{result['high_risk_accepted']} of them accepted by the rule")

    top = result["scores"].query("rule_decision == 'accepted'").nlargest(3, "risk_score")
    if len(top):
        print("  Riskiest accepted refunds:")
        for r in top.itertuples():
            print(f"    {r.ticket_id}  {r.risk_score:.2f}  {'; '.join(r.reasons)}")
    return True


def ask_question(question: str) -> bool:
    """Answer a question about the data with the local LLM."""
    from src.ai.ask import ask

    answer = ask(question)
    print(answer.sql or "(no SQL)")
    print()
    if not answer.ok:
        print(f"Error: {answer.error}")
        return False
    print(" | ".join(answer.columns))
    for row in answer.rows[:20]:
        print(" | ".join(str(v) for v in row))
    more = " (more not shown)" if answer.truncated or len(answer.rows) > 20 else ""
    print(f"{len(answer.rows)} rows{more}, {answer.seconds:.1f} s, {answer.attempts} attempt(s), {answer.model}")
    return True


def ask_eval() -> bool:
    """Score the local LLM on questions with known answers."""
    from src.ai.eval_ask import evaluate

    def show(case, answer, passed):
        mark = "PASS" if passed else "FAIL"
        print(f"  {mark}  {answer.seconds:5.1f}s  {case.question}")
        if not passed:
            print(f"        sql: {' '.join((answer.sql or '').split())}")
            print(f"        got: {answer.rows[:3] if answer.ok else answer.error}")

    result = evaluate(on_result=show)
    print(f"{result['passed']}/{result['total']} correct ({result['accuracy']:.0%}) with {result['model']}, "
          f"{result['needed_retry']} needed a retry, {result['average_seconds']} s per question")
    return True


def demo_reset(confirmed: bool, days: int = 90, seed: int = 42, if_empty: bool = False):
    """Reset, backfill history and process it: a known starting point for demos.

    With if_empty, do nothing when the shop already has users (Docker runs
    this on every start; only a fresh database gets the demo history).
    """
    if if_empty:
        from src.pipeline.state import ensure_schema
        from src.utils.database import DatabaseConnection

        DatabaseConnection.initialize_pool()
        ensure_schema(DatabaseConnection)
        users = DatabaseConnection.execute_query("SELECT COUNT(*) AS n FROM users", fetch=True, fetch_all=False)
        if users and users["n"]:
            print(f"Database already has {users['n']} users: keeping it (no demo reset)")
            return
        confirmed = True
    reset(confirmed)
    backfill(days, seed)
    print()
    print("Processing history (full refresh)...")
    results = run_all_pipelines(full_refresh=True)
    if any(r["status"] != "success" for r in results):
        sys.exit(1)
    if not build_warehouse():
        sys.exit(1)
    refund_risk()


def main():
    parser = argparse.ArgumentParser(
        description="ETL Pipeline for E-commerce Data Processing",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python main.py api                    # Start the API server
  python main.py run user               # Run user pipeline
  python main.py run all                # Run all pipelines (continues from the last run)
  python main.py run all --full-refresh # Reprocess all data from scratch
  python main.py run user -t 60         # Reprocess the last 60 minutes
  python main.py generate --users 50    # Generate 50 test users (live, one by one)
  python main.py backfill --days 90     # Generate 90 days of history with planted patterns
  python main.py reset --yes            # Empty all shop and pipeline tables
  python main.py demo-reset --yes       # Reset + backfill + process: known demo state
  python main.py warehouse --docs       # Load DuckDB, build dbt models + tests, generate docs
  python main.py warehouse-docs         # Browse the dbt docs at http://localhost:8080
  python main.py refund-risk            # Train + evaluate the refund risk model, score tickets
  python main.py ask "Which channel brings the most Prime members?"   # local LLM (Ollama)
  python main.py ask-eval               # Score the LLM on questions with known answers
"""
    )

    subparsers = parser.add_subparsers(dest="command", help="Available commands")

    # API command
    subparsers.add_parser("api", help="Start the FastAPI server")

    # Run command
    run_parser = subparsers.add_parser("run", help="Run pipelines")
    run_parser.add_argument(
        "pipeline",
        choices=["user", "transaction", "refund", "all"],
        help="Pipeline to run"
    )
    run_parser.add_argument(
        "--time-range", "-t",
        type=int,
        default=None,
        help="Reprocess this many minutes back (default: continue from the last run)"
    )
    run_parser.add_argument(
        "--full-refresh",
        action="store_true",
        help="Reprocess everything from the oldest source record"
    )

    # Generate command
    gen_parser = subparsers.add_parser("generate", help="Generate test data")
    gen_parser.add_argument("--users", "-u", type=int, default=100, help="Number of users")
    gen_parser.add_argument("--transactions", "-tr", type=int, default=25, help="Number of transactions")
    gen_parser.add_argument("--refunds", "-r", type=int, default=10, help="Number of refunds")

    # Backfill / reset commands
    backfill_parser = subparsers.add_parser("backfill", help="Generate history with planted patterns")
    backfill_parser.add_argument("--days", type=int, default=90, help="Days of history (default: 90)")
    backfill_parser.add_argument("--seed", type=int, default=42, help="Random seed (default: 42)")

    reset_parser = subparsers.add_parser("reset", help="Empty all shop and pipeline tables")
    reset_parser.add_argument("--yes", action="store_true", help="Confirm deleting all data")

    demo_parser = subparsers.add_parser("demo-reset", help="Reset, backfill and process history")
    demo_parser.add_argument("--yes", action="store_true", help="Confirm deleting all data")
    demo_parser.add_argument("--days", type=int, default=90, help="Days of history (default: 90)")
    demo_parser.add_argument("--seed", type=int, default=42, help="Random seed (default: 42)")
    demo_parser.add_argument("--if-empty", action="store_true",
                             help="Only if the database has no users yet (no --yes needed)")

    # Analytics warehouse
    wh_parser = subparsers.add_parser("warehouse", help="Load DuckDB and build the dbt models")
    wh_parser.add_argument("--skip-dbt", action="store_true", help="Only load the raw tables")
    wh_parser.add_argument("--docs", action="store_true", help="Also generate the dbt docs site")
    docs_parser = subparsers.add_parser("warehouse-docs", help="Serve the dbt docs site")
    docs_parser.add_argument("--port", type=int, default=8080, help="Port (default: 8080)")

    # Refund risk model
    risk_parser = subparsers.add_parser("refund-risk", help="Train the refund risk model and score tickets")
    risk_parser.add_argument("--no-retrain", action="store_true", help="Score with the saved model")

    # Questions in plain English
    ask_parser = subparsers.add_parser("ask", help="Ask a question about the data (local LLM)")
    ask_parser.add_argument("question", nargs="+", help="The question")
    subparsers.add_parser("ask-eval", help="Score the local LLM on questions with known answers")


    args = parser.parse_args()

    if not args.command:
        parser.print_help()
        sys.exit(1)

    if args.command == "api":
        run_api()
    elif args.command == "run":
        if args.pipeline == "all":
            run_all_pipelines(args.time_range, args.full_refresh)
        else:
            run_pipeline(args.pipeline, args.time_range, args.full_refresh)
    elif args.command == "generate":
        generate_data(args.users, args.transactions, args.refunds)
    elif args.command == "backfill":
        backfill(args.days, args.seed)
    elif args.command == "reset":
        reset(args.yes)
    elif args.command == "demo-reset":
        demo_reset(args.yes, args.days, args.seed, args.if_empty)
    elif args.command == "warehouse":
        if not build_warehouse(args.skip_dbt, args.docs):
            sys.exit(1)
    elif args.command == "warehouse-docs":
        serve_warehouse_docs(args.port)
    elif args.command == "ask":
        if not ask_question(" ".join(args.question)):
            sys.exit(1)
    elif args.command == "ask-eval":
        ask_eval()
    elif args.command == "refund-risk":
        if not refund_risk(retrain=not args.no_retrain):
            sys.exit(1)


if __name__ == "__main__":
    main()
