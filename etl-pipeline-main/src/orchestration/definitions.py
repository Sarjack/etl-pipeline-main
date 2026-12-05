"""Dagster definitions: the pipelines, the warehouse load and the dbt models as
one asset graph, with jobs and schedules.

Start the UI from the project folder:
    set DAGSTER_HOME=<project>\\dagster_home
    venv\\Scripts\\dagster dev -m src.orchestration.definitions
(start_demo.ps1 -WithDagster does this for you.)
"""
import os
import shutil
import sys
from pathlib import Path

from dagster import (
    AssetExecutionContext,
    AssetKey,
    AssetSelection,
    AssetSpec,
    DefaultScheduleStatus,
    Definitions,
    Failure,
    MaterializeResult,
    ScheduleDefinition,
    asset,
    define_asset_job,
    in_process_executor,
    multi_asset,
)
from dagster_dbt import DbtCliResource, DbtProject, dbt_assets

from src.config.settings import PROJECT_ROOT, config
from src.pipeline import RefundPipeline, TransactionPipeline, UserPipeline
from src.utils.database import DatabaseConnection
from src.warehouse.loader import load_warehouse

DBT_PROJECT_DIR = PROJECT_ROOT / "analytics"
# dagster_home/dagster.yaml allows one run at a time per tag key: DuckDB allows a
# single writer, and two refund runs at once could log the same rejection twice
DUCKDB_WRITER_TAG = {"duckdb": "writer"}
PIPELINES_TAG = {"etl": "pipelines"}

# dbt runs as a subprocess: it reads the warehouse path from DUCKDB_PATH, and
# must be found even when the virtual environment is not activated (e.g. when
# start_demo.ps1 launches Dagster in the background)
os.environ["DUCKDB_PATH"] = config.warehouse.path
_VENV_BIN = str(Path(sys.executable).parent)
if _VENV_BIN not in os.environ.get("PATH", "").split(os.pathsep):
    os.environ["PATH"] = _VENV_BIN + os.pathsep + os.environ.get("PATH", "")


# --- Sources: tables the shop application writes ----------------------------

SHOP_USERS = AssetKey(["shop", "users"])
SHOP_TRANSACTIONS = AssetKey(["shop", "transaction"])
SHOP_REFUND_TICKETS = AssetKey(["shop", "refund_detail"])
PRODUCT_CATALOGUE = AssetKey(["shop", "product_catalogue"])

shop_sources = [
    AssetSpec(SHOP_USERS, group_name="shop", description="MySQL users table, written by the shop."),
    AssetSpec(SHOP_TRANSACTIONS, group_name="shop", description="MySQL transaction table, written by the shop."),
    AssetSpec(SHOP_REFUND_TICKETS, group_name="shop", description="MySQL refund_detail table: refund requests."),
    AssetSpec(PRODUCT_CATALOGUE, group_name="shop", description="dataset/product_table.csv"),
]


# --- ETL pipelines -----------------------------------------------------------

def _run_pipeline(context: AssetExecutionContext, pipeline) -> MaterializeResult:
    """Run an ETL pipeline incrementally and report its result to Dagster."""
    result = pipeline.run()
    metadata = {
        "records_processed": result.get("records_processed", 0),
        "window_start": str(result.get("window_start")),
        "window_end": str(result.get("window_end")),
        "watermark": str(result.get("watermark")),
        "duration_seconds": result.get("duration_seconds", 0.0),
    }
    if result["status"] != "success":
        raise Failure(description=f"{result['pipeline']} failed: {result.get('error')}", metadata=metadata)
    context.log.info(f"{result['pipeline']}: {metadata['records_processed']} records, "
                     f"watermark {metadata['watermark']}")
    return MaterializeResult(metadata=metadata)


@asset(
    key=["pipeline", "signup_metrics"],
    group_name="pipelines",
    deps=[SHOP_USERS],
    description="Signups and Prime signups per time bucket and source (MySQL signup_metrics).",
)
def signup_metrics(context: AssetExecutionContext) -> MaterializeResult:
    return _run_pipeline(context, UserPipeline())


@asset(
    key=["pipeline", "sales_metrics"],
    group_name="pipelines",
    deps=[SHOP_TRANSACTIONS, PRODUCT_CATALOGUE],
    description="Units and revenue per time bucket, category and brand (MySQL sales_metrics).",
)
def sales_metrics(context: AssetExecutionContext) -> MaterializeResult:
    return _run_pipeline(context, TransactionPipeline())


@asset(
    key=["pipeline", "refund_decisions"],
    group_name="pipelines",
    deps=[SHOP_REFUND_TICKETS, SHOP_TRANSACTIONS],
    description="Refund tickets validated: accepted to MySQL valid_refund, rejected to the invalid refund CSV.",
)
def refund_decisions(context: AssetExecutionContext) -> MaterializeResult:
    return _run_pipeline(context, RefundPipeline())


PIPELINE_KEYS = [signup_metrics.key, sales_metrics.key, refund_decisions.key]


# --- Warehouse load: MySQL and files -> DuckDB raw schema ---------------------

# raw table -> upstream assets. Keys match the dbt sources (source "raw"),
# so dagster-dbt connects the dbt models to these automatically.
RAW_TABLE_DEPS = {
    "users": [SHOP_USERS],
    "transactions": [SHOP_TRANSACTIONS],
    "refund_tickets": [SHOP_REFUND_TICKETS],
    "products": [PRODUCT_CATALOGUE],
    "valid_refunds": [refund_decisions.key],
    "rejected_refunds": [refund_decisions.key],
    "signup_metrics": [signup_metrics.key],
    "sales_metrics": [sales_metrics.key],
    "pipeline_watermarks": PIPELINE_KEYS,
    "load_log": [],
}


@multi_asset(
    name="warehouse_raw",
    group_name="warehouse",
    specs=[
        AssetSpec(["raw", table], deps=deps, description=f"DuckDB raw.{table}, copied by the warehouse loader.")
        for table, deps in RAW_TABLE_DEPS.items()
    ],
)
def warehouse_raw(context: AssetExecutionContext):
    """Replace the DuckDB raw schema with a fresh snapshot of every source."""
    DatabaseConnection.initialize_pool()
    counts = load_warehouse(
        lambda query: DatabaseConnection.execute_query(query, fetch=True, fetch_all=True),
        config.warehouse.path,
    )
    for table in RAW_TABLE_DEPS:
        # load_log has one row per copied table
        rows = counts.get(table, len(counts))
        yield MaterializeResult(asset_key=AssetKey(["raw", table]), metadata={"rows": rows})


# --- dbt models and tests ------------------------------------------------------

dbt_project = DbtProject(project_dir=DBT_PROJECT_DIR, profiles_dir=DBT_PROJECT_DIR)
dbt_project.prepare_if_dev()  # under `dagster dev`, re-parses the dbt project on reload
if not dbt_project.manifest_path.exists():
    # Outside `dagster dev` (tests, CLI) make sure a manifest exists
    from src.warehouse.dbt_runner import run_dbt
    run_dbt(["parse"], config.warehouse.path)


@dbt_assets(manifest=dbt_project.manifest_path, project=dbt_project)
def analytics_dbt_models(context: AssetExecutionContext, dbt: DbtCliResource):
    """Build the dbt models and run their tests (tests appear as asset checks)."""
    yield from dbt.cli(["build"], context=context).stream()


# --- Jobs and schedules ----------------------------------------------------------

DBT_SELECTION = AssetSelection.assets(analytics_dbt_models)

pipelines_job = define_asset_job(
    "pipelines_job",
    selection=AssetSelection.groups("pipelines"),
    description="Run the three ETL pipelines incrementally.",
    tags=PIPELINES_TAG,
)
warehouse_job = define_asset_job(
    "warehouse_job",
    selection=AssetSelection.groups("warehouse") | DBT_SELECTION,
    description="Copy sources into DuckDB and build + test the dbt models.",
    tags=DUCKDB_WRITER_TAG,
)
refresh_all_job = define_asset_job(
    "refresh_all_job",
    selection=AssetSelection.groups("pipelines", "warehouse") | DBT_SELECTION,
    description="Pipelines, then warehouse load, then dbt: everything in dependency order.",
    tags={**DUCKDB_WRITER_TAG, **PIPELINES_TAG},
)

pipelines_schedule = ScheduleDefinition(
    name="pipelines_every_5_minutes",
    job=pipelines_job,
    cron_schedule="*/5 * * * *",
    default_status=DefaultScheduleStatus.RUNNING,
)
warehouse_schedule = ScheduleDefinition(
    name="warehouse_every_30_minutes",
    job=warehouse_job,
    # A few minutes after the pipelines, so the snapshot includes their latest results
    cron_schedule="2,32 * * * *",
    default_status=DefaultScheduleStatus.RUNNING,
)

defs = Definitions(
    assets=[*shop_sources, signup_metrics, sales_metrics, refund_decisions, warehouse_raw, analytics_dbt_models],
    jobs=[pipelines_job, warehouse_job, refresh_all_job],
    schedules=[pipelines_schedule, warehouse_schedule],
    # Steps take seconds; a process per step would add ~20 s of imports each on
    # Windows. Each run still gets its own process, separate from the UI.
    executor=in_process_executor,
    resources={
        "dbt": DbtCliResource(
            project_dir=dbt_project,
            profiles_dir=str(DBT_PROJECT_DIR),
            dbt_executable=shutil.which("dbt") or "dbt",
        ),
    },
)
