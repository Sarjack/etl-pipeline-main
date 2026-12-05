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
  python main.py generate --users 50    # Generate 50 test users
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


if __name__ == "__main__":
    main()
