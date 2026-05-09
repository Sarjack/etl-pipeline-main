"""FastAPI application for ETL pipeline management."""
import os
import time
import urllib.request
from threading import Thread
from fastapi import FastAPI, HTTPException, BackgroundTasks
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
    PipelineStatus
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

# Self-ping for cold start prevention
def self_ping_task():
    """Background task to ping self every 5 minutes to prevent cold start."""
    while True:
        try:
            # Get the public URL from environment or use localhost
            public_url = os.getenv("RENDER_EXTERNAL_URL") or "http://localhost:8000"
            urllib.request.urlopen(f"{public_url}/ping", timeout=10)
            logger.debug(f"Self-ping successful to {public_url}")
        except Exception as e:
            logger.debug(f"Self-ping failed: {e}")
        time.sleep(300)  # Ping every 5 minutes

# Start self-ping thread
ping_thread = Thread(target=self_ping_task, daemon=True)
ping_thread.start()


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
    """Lightweight ping endpoint for cold start prevention."""
    return {"status": "awake", "timestamp": datetime.utcnow().isoformat() + "Z"}


@app.post("/run-pipeline", response_model=RunPipelineResponse, tags=["Pipeline"])
async def run_pipeline(request: RunPipelineRequest, background_tasks: BackgroundTasks):
    """Run one or all pipelines.

    - **pipeline**: Which pipeline to run (user, transaction, refund, or all)
    - **time_range_minutes**: Time range in minutes to process (default: 5)
    - **async_mode**: Run in background (default: false)
    """
    manager = get_pipeline_manager()
    results: List[PipelineResult] = []

    async def run_and_collect():
        """Run pipelines and collect results."""
        if request.pipeline.value == "all":
            raw_results = manager.run_all_pipelines(
                time_range_minutes=request.time_range_minutes,
                parallel=True
            )
        else:
            raw_result = manager.run_pipeline(
                pipeline_name=request.pipeline.value,
                time_range_minutes=request.time_range_minutes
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
                error=r.get("error")
            )
            for r in raw_results
        ]

    if request.async_mode:
        # Run in background
        background_tasks.add_task(manager.run_all_pipelines if request.pipeline.value == "all"
                                  else lambda: manager.run_pipeline(request.pipeline.value))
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
