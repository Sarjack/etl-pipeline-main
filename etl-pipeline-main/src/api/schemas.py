"""Pydantic schemas for API request/response validation."""
from pydantic import BaseModel, Field
from typing import Optional, Dict, Any, List
from datetime import datetime
from enum import Enum


class PipelineType(str, Enum):
    """Available pipeline types."""
    USER = "user"
    TRANSACTION = "transaction"
    REFUND = "refund"
    ALL = "all"


class PipelineStatus(str, Enum):
    """Pipeline execution status."""
    SUCCESS = "success"
    FAILED = "failed"
    RUNNING = "running"
    PENDING = "pending"


class RunPipelineRequest(BaseModel):
    """Request to run a pipeline."""
    pipeline: PipelineType = Field(
        default=PipelineType.ALL,
        description="Pipeline to run (user, transaction, refund, or all)"
    )
    time_range_minutes: Optional[int] = Field(
        default=None,
        ge=1,
        le=1440,
        description="Reprocess this many minutes back. Omit to continue from the last run"
    )
    full_refresh: bool = Field(
        default=False,
        description="Reprocess everything from the oldest source record"
    )
    async_mode: bool = Field(
        default=False,
        description="Run pipeline asynchronously"
    )


class PipelineResult(BaseModel):
    """Result of a pipeline execution."""
    pipeline: str
    status: PipelineStatus
    records_processed: Optional[int] = None
    start_time: Optional[str] = None
    end_time: Optional[str] = None
    duration_seconds: Optional[float] = None
    window_start: Optional[str] = None
    window_end: Optional[str] = None
    watermark: Optional[str] = None
    error: Optional[str] = None


class RunPipelineResponse(BaseModel):
    """Response from running pipelines."""
    success: bool
    message: str
    results: List[PipelineResult]
    total_records_processed: int


class PipelineStatusResponse(BaseModel):
    """Response for pipeline status."""
    pipelines: Dict[str, Dict[str, Any]]
    database_connected: bool
    uptime_seconds: float


class MetricsResponse(BaseModel):
    """Response for pipeline metrics."""
    total_runs: int
    successful_runs: int
    failed_runs: int
    total_records_processed: int
    average_duration_seconds: float
    pipeline_metrics: Dict[str, Dict[str, Any]]


class HealthResponse(BaseModel):
    """Health check response."""
    status: str
    database: str
    timestamp: str


class ErrorResponse(BaseModel):
    """Error response."""
    error: str
    detail: Optional[str] = None
    timestamp: str = Field(default_factory=lambda: datetime.utcnow().isoformat() + "Z")


class AskRequest(BaseModel):
    """A question about the shop's data, in plain English."""
    question: str = Field(..., min_length=3, max_length=500,
                          examples=["Which signup channel brings the most Prime members?"])
