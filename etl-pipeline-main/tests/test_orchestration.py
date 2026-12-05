"""Tests for the Dagster definitions."""
from datetime import datetime

import duckdb
import pandas as pd
import pytest
from dagster import AssetKey, Failure, build_asset_context

from src.data_generator.backfill import build_backfill
from src.orchestration import definitions
from src.orchestration.definitions import defs
from src.warehouse.loader import load_warehouse
from tests.helpers import END, RecordingDB



def test_definitions_load():
    defs.validate_loadable(defs)
    assert {"pipelines_job", "warehouse_job", "refresh_all_job"} <= {j.name for j in defs.jobs}


def test_every_dbt_source_is_produced_by_the_warehouse_load():
    graph = defs.resolve_asset_graph()
    raw_keys = {k for k in graph.get_all_asset_keys() if k.path[0] == "raw"}
    staging = [k for k in graph.get_all_asset_keys() if k.path[0] == "staging"]
    assert staging
    for key in staging:
        parents = graph.get(key).parent_keys
        assert parents and parents <= raw_keys, (key, parents)
        for parent in parents:
            assert graph.get(parent).is_materializable  # not a dangling external asset


def test_ml_features_trace_back_to_the_shop_and_the_refund_pipeline():
    graph = defs.resolve_asset_graph()
    ancestors = set()
    frontier = [AssetKey(["marts", "ml_refund_features"])]
    while frontier:
        for parent in graph.get(frontier.pop()).parent_keys:
            if parent not in ancestors:
                ancestors.add(parent)
                frontier.append(parent)
    assert AssetKey(["shop", "refund_detail"]) in ancestors
    assert AssetKey(["pipeline", "refund_decisions"]) in ancestors


def test_jobs_carry_the_concurrency_tags():
    for name in ("warehouse_job", "refresh_all_job"):
        assert defs.resolve_job_def(name).tags.get("duckdb") == "writer"
    for name in ("pipelines_job", "refresh_all_job"):
        assert defs.resolve_job_def(name).tags.get("etl") == "pipelines"


def test_instance_config_limits_those_tags():
    import yaml
    from src.config.settings import PROJECT_ROOT
    instance = yaml.safe_load((PROJECT_ROOT / "dagster_home" / "dagster.yaml").read_text())
    limits = {l["key"]: l["limit"] for l in instance["concurrency"]["runs"]["tag_concurrency_limits"]}
    assert limits == {"duckdb": 1, "etl": 1}


def test_warehouse_schedule_runs_after_a_pipeline_tick():
    schedules = {s.name: s for s in defs.schedules}
    pipeline_minutes = set(range(0, 60, 5))
    warehouse_minutes = {int(m) for m in schedules["warehouse_every_30_minutes"].cron_schedule.split()[0].split(",")}
    assert schedules["pipelines_every_5_minutes"].cron_schedule == "*/5 * * * *"
    assert not warehouse_minutes & pipeline_minutes  # never starts at the same moment


class FailingPipeline:
    def run(self):
        return {"pipeline": "user_signup", "status": "failed", "error": "MySQL down", "records_processed": 0}


class OkPipeline:
    def run(self):
        return {"pipeline": "user_signup", "status": "success", "records_processed": 7,
                "window_start": datetime(2026, 1, 1), "window_end": datetime(2026, 1, 1, 0, 15),
                "watermark": datetime(2026, 1, 1, 0, 15), "duration_seconds": 0.1}


def test_pipeline_asset_reports_records(monkeypatch):
    monkeypatch.setattr(definitions, "UserPipeline", OkPipeline)
    result = definitions.signup_metrics(build_asset_context())
    assert result.metadata["records_processed"] == 7


def test_failed_pipeline_fails_the_asset(monkeypatch):
    monkeypatch.setattr(definitions, "UserPipeline", FailingPipeline)
    with pytest.raises(Failure, match="MySQL down"):
        definitions.signup_metrics(build_asset_context())


def test_warehouse_job_end_to_end(tmp_path, monkeypatch):
    """Generated history through DuckDB, dbt (with checks) and the refund risk model."""
    data = build_backfill(pd.read_csv("dataset/product_table.csv"), days=20, seed=5, end=END)
    db = RecordingDB(data)
    path = str(tmp_path / "wh.duckdb")
    monkeypatch.setattr(definitions, "DatabaseConnection", db)
    monkeypatch.setattr(definitions, "ensure_schema", lambda db: None)
    monkeypatch.setattr(definitions.config.warehouse, "path", path)
    monkeypatch.setenv("DUCKDB_PATH", path)
    # Keep this test away from the local demo's files: rejected-refund CSV,
    # backfill manifest (labels) and saved model
    monkeypatch.setattr(
        definitions, "load_warehouse",
        lambda fetch_rows, warehouse_path: load_warehouse(
            fetch_rows, warehouse_path, rejected_csv=str(tmp_path / "missing.csv")),
    )
    monkeypatch.setattr(definitions.risk, "load_labels", lambda: set(data.manifest["refund_abuser_user_ids"]))
    monkeypatch.setattr(definitions.risk, "default_model_dir", lambda: tmp_path / "models")

    result = defs.resolve_job_def("warehouse_job").execute_in_process(raise_on_error=False)

    assert result.success
    checks = list(result.get_asset_check_evaluations())
    assert checks and all(c.passed for c in checks)
    with duckdb.connect(path) as con:
        tickets = con.execute("select count(*) from marts.ml_refund_features").fetchone()[0]
        scorable = con.execute("select count(*) from marts.ml_refund_features where transaction_found").fetchone()[0]
    assert tickets == len(data.tickets)
    assert len(db.rows_written("refund_risk_score")) == scorable
    assert (tmp_path / "models" / "refund_risk.joblib").exists()
