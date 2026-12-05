"""Pipeline execution manager with metrics tracking."""
from typing import Dict, Any, List, Optional
from datetime import datetime
from threading import Lock
from concurrent.futures import ThreadPoolExecutor
import time
from src.pipeline import UserPipeline, TransactionPipeline, RefundPipeline
from src.utils.database import DatabaseConnection
from src.utils.logger import setup_logger
from src.config.settings import config

logger = setup_logger("pipeline_manager")


class PipelineManager:
    """Manages pipeline execution, scheduling, and metrics."""

    def __init__(self):
        self._pipelines: Dict[str, Any] = {}
        self._metrics: Dict[str, List[Dict]] = {}
        self._lock = Lock()
        self._start_time = datetime.utcnow()
        self._running = False
        self._executor = ThreadPoolExecutor(max_workers=3)

        # Initialize pipelines
        self._init_pipelines()

    def _init_pipelines(self):
        """Initialize all pipelines."""
        try:
            self._pipelines = {
                "user": UserPipeline(),
                "transaction": TransactionPipeline(),
                "refund": RefundPipeline()
            }
            self._metrics = {
                "user": [],
                "transaction": [],
                "refund": []
            }
            logger.info("Pipelines initialized successfully")
        except Exception as e:
            logger.error(f"Failed to initialize pipelines: {e}")
            raise

    def run_pipeline(
        self,
        pipeline_name: str,
        time_range_minutes: Optional[int] = None,
        full_refresh: bool = False
    ) -> Dict[str, Any]:
        """Run a single pipeline.

        Args:
            pipeline_name: Name of pipeline (user, transaction, refund)
            time_range_minutes: Reprocess this many minutes back (default: incremental)
            full_refresh: Reprocess everything from the oldest source record

        Returns:
            Pipeline execution result
        """
        if pipeline_name not in self._pipelines:
            return {
                "pipeline": pipeline_name,
                "status": "failed",
                "error": f"Unknown pipeline: {pipeline_name}"
            }

        pipeline = self._pipelines[pipeline_name]
        result = pipeline.run(time_range_minutes=time_range_minutes, full_refresh=full_refresh)

        # Store metrics
        with self._lock:
            self._metrics[pipeline_name].append(result)
            # Keep only last 100 runs
            if len(self._metrics[pipeline_name]) > 100:
                self._metrics[pipeline_name] = self._metrics[pipeline_name][-100:]

        return result

    def run_all_pipelines(
        self,
        time_range_minutes: Optional[int] = None,
        parallel: bool = True,
        full_refresh: bool = False
    ) -> List[Dict]:
        """Run all pipelines.

        Args:
            time_range_minutes: Reprocess this many minutes back (default: incremental)
            parallel: Run pipelines in parallel
            full_refresh: Reprocess everything from the oldest source record

        Returns:
            List of pipeline results
        """
        results = []

        if parallel:
            # Run pipelines in parallel using thread pool
            futures = {
                self._executor.submit(self.run_pipeline, name, time_range_minutes, full_refresh): name
                for name in self._pipelines.keys()
            }

            for future in futures:
                try:
                    result = future.result(timeout=60)
                    results.append(result)
                except Exception as e:
                    results.append({
                        "pipeline": futures[future],
                        "status": "failed",
                        "error": str(e)
                    })
        else:
            # Run sequentially
            for name in self._pipelines.keys():
                result = self.run_pipeline(name, time_range_minutes, full_refresh)
                results.append(result)

        return results

    def get_status(self) -> Dict[str, Any]:
        """Get current status of all pipelines."""
        status = {
            "pipelines": {},
            "database_connected": False,
            "uptime_seconds": (datetime.utcnow() - self._start_time).total_seconds()
        }

        # Check database connection
        try:
            status["database_connected"] = DatabaseConnection.test_connection()
        except Exception:
            status["database_connected"] = False

        # Get pipeline status
        for name, pipeline in self._pipelines.items():
            status["pipelines"][name] = pipeline.get_status()

        return status

    def get_metrics(self) -> Dict[str, Any]:
        """Get aggregated metrics for all pipelines."""
        metrics = {
            "total_runs": 0,
            "successful_runs": 0,
            "failed_runs": 0,
            "total_records_processed": 0,
            "average_duration_seconds": 0.0,
            "pipeline_metrics": {}
        }

        total_duration = 0.0

        for name, runs in self._metrics.items():
            pipeline_metrics = {
                "total_runs": len(runs),
                "successful_runs": 0,
                "failed_runs": 0,
                "total_records_processed": 0,
                "average_duration_seconds": 0.0
            }

            for run in runs:
                metrics["total_runs"] += 1
                pipeline_metrics["total_runs"] = len(runs)

                if run.get("status") == "success":
                    metrics["successful_runs"] += 1
                    pipeline_metrics["successful_runs"] += 1
                    records = run.get("records_processed", 0)
                    metrics["total_records_processed"] += records
                    pipeline_metrics["total_records_processed"] += records
                else:
                    metrics["failed_runs"] += 1
                    pipeline_metrics["failed_runs"] += 1

                duration = run.get("duration_seconds", 0)
                if duration:
                    total_duration += duration

            # Calculate average for this pipeline
            if pipeline_metrics["successful_runs"] > 0:
                pipeline_durations = [
                    r.get("duration_seconds", 0)
                    for r in runs
                    if r.get("status") == "success"
                ]
                pipeline_metrics["average_duration_seconds"] = (
                    sum(pipeline_durations) / len(pipeline_durations)
                    if pipeline_durations else 0.0
                )

            metrics["pipeline_metrics"][name] = pipeline_metrics

        # Calculate overall average
        if metrics["successful_runs"] > 0:
            metrics["average_duration_seconds"] = total_duration / metrics["successful_runs"]

        return metrics

    def start_scheduler(self):
        """Start the pipeline scheduler."""
        import schedule

        self._running = True

        # Schedule pipelines based on config
        schedule.every(config.pipeline.user_interval_seconds).seconds.do(
            self.run_pipeline, "user"
        )
        schedule.every(config.pipeline.transaction_interval_seconds).seconds.do(
            self.run_pipeline, "transaction"
        )
        schedule.every(config.pipeline.refund_interval_seconds).seconds.do(
            self.run_pipeline, "refund"
        )

        logger.info("Pipeline scheduler started")

        while self._running:
            schedule.run_pending()
            time.sleep(1)

    def stop_scheduler(self):
        """Stop the pipeline scheduler."""
        self._running = False
        logger.info("Pipeline scheduler stopped")

    def shutdown(self):
        """Shutdown the pipeline manager."""
        self.stop_scheduler()
        self._executor.shutdown(wait=True)
        logger.info("Pipeline manager shutdown complete")


# Global pipeline manager instance
pipeline_manager: Optional[PipelineManager] = None


def get_pipeline_manager() -> PipelineManager:
    """Get or create the pipeline manager instance."""
    global pipeline_manager
    if pipeline_manager is None:
        pipeline_manager = PipelineManager()
    return pipeline_manager
