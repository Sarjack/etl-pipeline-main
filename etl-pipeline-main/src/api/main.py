"""FastAPI application for ETL pipeline management."""
from fastapi import FastAPI, HTTPException, BackgroundTasks, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from datetime import datetime
from typing import List
from pathlib import Path

from src.api.schemas import (
    RunPipelineRequest,
    RunPipelineResponse,
    PipelineStatusResponse,
    MetricsResponse,
    HealthResponse,
    PipelineResult,
    PipelineStatus,
    AskRequest
)
from src.api.pipeline_manager import get_pipeline_manager
from src.utils.database import DatabaseConnection
from src.utils.logger import setup_logger
from src.config.settings import config

logger = setup_logger("api")

# Create FastAPI app
app = FastAPI(
    title="ETL Pipeline API",
    description="API for managing and monitoring ETL pipelines for e-commerce data",
    version="1.0.0",
    docs_url="/docs",
    redoc_url="/redoc"
)

# Add CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

@app.on_event("startup")
async def startup_event():
    """Initialize resources on startup."""
    logger.info("Starting ETL Pipeline API")
    try:
        # Initialize database connection pool
        DatabaseConnection.initialize_pool()
        logger.info("Database connection pool initialized")
    except Exception as e:
        logger.error(f"Failed to initialize database: {e}")

    # Load the "Ask your data" model in the background so the first question is fast
    import threading
    from src.ai.ask import preload_model
    threading.Thread(target=preload_model, name="ollama-preload", daemon=True).start()


@app.on_event("shutdown")
async def shutdown_event():
    """Cleanup resources on shutdown."""
    logger.info("Shutting down ETL Pipeline API")
    manager = get_pipeline_manager()
    manager.shutdown()


@app.get("/", tags=["Root"])
async def root():
    """Root endpoint with API info."""
    return {
        "name": "ETL Pipeline API",
        "version": "1.0.0",
        "docs": "/docs",
        "endpoints": {
            "run_pipeline": "/run-pipeline",
            "status": "/status",
            "metrics": "/metrics",
            "health": "/health"
        }
    }


@app.get("/health", response_model=HealthResponse, tags=["Health"])
async def health_check():
    """Health check endpoint."""
    db_status = "connected"
    try:
        connected = DatabaseConnection.test_connection()
        if not connected:
            db_status = "disconnected"
    except Exception:
        db_status = "error"

    return HealthResponse(
        status="healthy" if db_status == "connected" else "degraded",
        database=db_status,
        timestamp=datetime.utcnow().isoformat() + "Z"
    )


@app.get("/ping", tags=["Health"])
async def ping():
    """Lightweight liveness check that does not touch the database."""
    return {"status": "awake", "timestamp": datetime.utcnow().isoformat() + "Z"}


@app.post("/run-pipeline", response_model=RunPipelineResponse, tags=["Pipeline"])
async def run_pipeline(request: RunPipelineRequest, background_tasks: BackgroundTasks):
    """Run one or all pipelines.

    - **pipeline**: Which pipeline to run (user, transaction, refund, or all)
    - **time_range_minutes**: Reprocess this many minutes back (default: continue from the last run)
    - **full_refresh**: Reprocess everything from the oldest source record (default: false)
    - **async_mode**: Run in background (default: false)
    """
    manager = get_pipeline_manager()
    results: List[PipelineResult] = []

    async def run_and_collect():
        """Run pipelines and collect results."""
        if request.pipeline.value == "all":
            raw_results = manager.run_all_pipelines(
                time_range_minutes=request.time_range_minutes,
                parallel=True,
                full_refresh=request.full_refresh
            )
        else:
            raw_result = manager.run_pipeline(
                pipeline_name=request.pipeline.value,
                time_range_minutes=request.time_range_minutes,
                full_refresh=request.full_refresh
            )
            raw_results = [raw_result]

        return [
            PipelineResult(
                pipeline=r.get("pipeline"),
                status=PipelineStatus(r.get("status", "failed")),
                records_processed=r.get("records_processed"),
                start_time=r.get("start_time"),
                end_time=r.get("end_time"),
                duration_seconds=r.get("duration_seconds"),
                window_start=r.get("window_start"),
                window_end=r.get("window_end"),
                watermark=r.get("watermark"),
                error=r.get("error")
            )
            for r in raw_results
        ]

    if request.async_mode:
        # Run in background
        if request.pipeline.value == "all":
            background_tasks.add_task(
                manager.run_all_pipelines,
                time_range_minutes=request.time_range_minutes,
                full_refresh=request.full_refresh
            )
        else:
            background_tasks.add_task(
                manager.run_pipeline,
                request.pipeline.value,
                time_range_minutes=request.time_range_minutes,
                full_refresh=request.full_refresh
            )
        return RunPipelineResponse(
            success=True,
            message="Pipeline(s) started in background",
            results=[],
            total_records_processed=0
        )

    # Run synchronously
    results = await run_and_collect()

    total_records = sum(r.records_processed or 0 for r in results)
    success = all(r.status == PipelineStatus.SUCCESS for r in results)

    return RunPipelineResponse(
        success=success,
        message="Pipeline(s) completed successfully" if success else "Some pipelines failed",
        results=results,
        total_records_processed=total_records
    )


@app.get("/status", response_model=PipelineStatusResponse, tags=["Pipeline"])
async def get_status():
    """Get current status of all pipelines."""
    manager = get_pipeline_manager()
    status = manager.get_status()

    return PipelineStatusResponse(
        pipelines=status["pipelines"],
        database_connected=status["database_connected"],
        uptime_seconds=status["uptime_seconds"]
    )


@app.get("/metrics", response_model=MetricsResponse, tags=["Pipeline"])
async def get_metrics():
    """Get pipeline execution metrics."""
    manager = get_pipeline_manager()
    metrics = manager.get_metrics()

    return MetricsResponse(
        total_runs=metrics["total_runs"],
        successful_runs=metrics["successful_runs"],
        failed_runs=metrics["failed_runs"],
        total_records_processed=metrics["total_records_processed"],
        average_duration_seconds=metrics["average_duration_seconds"],
        pipeline_metrics=metrics["pipeline_metrics"]
    )


@app.get("/pipeline/{pipeline_name}/history", tags=["Pipeline"])
async def get_pipeline_history(pipeline_name: str, limit: int = 10):
    """Get execution history for a specific pipeline."""
    manager = get_pipeline_manager()

    if pipeline_name not in ["user", "transaction", "refund"]:
        raise HTTPException(status_code=404, detail=f"Pipeline '{pipeline_name}' not found")

    metrics = manager.get_metrics()
    history = manager._metrics.get(pipeline_name, [])[-limit:]

    return {
        "pipeline": pipeline_name,
        "history": history,
        "summary": metrics["pipeline_metrics"].get(pipeline_name, {})
    }


@app.get("/refund-risk", tags=["Refund risk"])
def get_refund_risk(days: int = Query(7, ge=1, le=365), limit: int = Query(10, ge=1, le=100)):
    """Refunds the rule approved (or has not decided) that the risk model rates highest.

    Scores are refreshed by `python main.py refund-risk` or Dagster's warehouse job.
    """
    import json as _json
    from src.ml.refund_risk import HIGH_RISK, load_model_info
    from src.pipeline.state import ensure_schema

    try:
        ensure_schema(DatabaseConnection)
        since = "raised_at >= NOW() - INTERVAL %s DAY AND rule_decision IN ('accepted', 'pending')"
        summary = DatabaseConnection.execute_query(
            f"""SELECT COUNT(*) AS reviewed,
                       COALESCE(SUM(risk_score >= %s), 0) AS high_risk,
                       COALESCE(SUM(CASE WHEN risk_score >= %s THEN claimed_amount END), 0) AS high_risk_amount,
                       MAX(scored_at) AS scored_at
                FROM refund_risk_score WHERE {since}""",
            (HIGH_RISK, HIGH_RISK, days), fetch=True, fetch_all=False,
        )
        rows = DatabaseConnection.execute_query(
            f"""SELECT ticket_id, transaction_id, user_id, raised_at, claimed_amount, price,
                       risk_score, risk_level, reasons, rule_decision
                FROM refund_risk_score WHERE {since}
                ORDER BY risk_score DESC, raised_at DESC LIMIT %s""",
            (days, limit), fetch=True,
        ) or []
    except Exception as e:
        logger.error(f"Refund risk query failed: {e}")
        raise HTTPException(status_code=503, detail="Refund risk scores unavailable")

    for row in rows:
        row["reasons"] = _json.loads(row["reasons"])
    info = load_model_info()
    model = None
    if info:
        newer = info["evaluation"]["newer_tickets"]
        model = {
            "version": info["version"],
            "trained_at": info["trained_at"],
            "precision": newer["model"]["precision"],
            "recall": newer["model"]["recall"],
            "rule_recall": newer["rule"]["recall"],
            "auc": newer["model"]["auc"],
        }
    return {
        "model": model,
        "window_days": days,
        "summary": {
            "reviewed": int(summary["reviewed"] or 0),
            "high_risk": int(summary["high_risk"] or 0),
            "high_risk_amount": int(summary["high_risk_amount"] or 0),
            "scored_at": summary["scored_at"],
        },
        "tickets": rows,
    }


@app.get("/ask/status", tags=["Ask"])
def get_ask_status():
    """Whether the local LLM (Ollama) is running and its model is downloaded."""
    from src.ai.ask import ollama_status
    return ollama_status()


@app.post("/ask", tags=["Ask"])
def post_ask(request: AskRequest):
    """Answer a question with the local LLM: it writes SQL over the analytics marts.

    The SQL is checked (one SELECT, marts only) and run read-only. The answer
    includes the SQL so it can be checked.
    """
    from src.ai.ask import ask
    return ask(request.question).to_dict()


@app.get("/dashboard", tags=["Dashboard"])
async def get_dashboard():
    """Serve the dashboard HTML page."""
    dashboard_path = Path(__file__).parent.parent.parent / "dashboard" / "index.html"
    if dashboard_path.exists():
        return FileResponse(dashboard_path, media_type="text/html")
    raise HTTPException(status_code=404, detail="Dashboard not found")


# Error handlers
@app.exception_handler(Exception)
async def global_exception_handler(request, exc):
    """Global exception handler."""
    logger.error(f"Unhandled exception: {exc}")
    return {
        "error": "Internal server error",
        "detail": str(exc),
        "timestamp": datetime.utcnow().isoformat() + "Z"
    }


def start_server():
    """Start the API server."""
    import uvicorn
    uvicorn.run(
        "src.api.main:app",
        host=config.api.host,
        port=config.api.port,
        reload=config.api.debug
    )


if __name__ == "__main__":
    start_server()
