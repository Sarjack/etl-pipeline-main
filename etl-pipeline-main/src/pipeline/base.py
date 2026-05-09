"""Base pipeline class with ETL structure."""
from abc import ABC, abstractmethod
from typing import Any, Optional
from datetime import datetime, timedelta
import pandas as pd
from src.utils.database import DatabaseConnection
from src.utils.logger import PipelineLogger
from src.utils.retry import retry
from mysql.connector import Error as MySQLError


class BasePipeline(ABC):
    """Abstract base class for ETL pipelines."""

    def __init__(self, pipeline_name: str, db: DatabaseConnection = None):
        self.pipeline_name = pipeline_name
        self.db = db or DatabaseConnection()
        self.logger = PipelineLogger(pipeline_name)
        self._records_processed = 0
        self._start_time: Optional[datetime] = None
        self._end_time: Optional[datetime] = None

    @abstractmethod
    def extract(self, start_time: datetime, end_time: datetime) -> pd.DataFrame:
        """Extract data from source.

        Args:
            start_time: Start of time range
            end_time: End of time range

        Returns:
            DataFrame with extracted data
        """
        pass

    @abstractmethod
    def transform(self, data: pd.DataFrame, start_time: datetime, end_time: datetime) -> Any:
        """Transform extracted data.

        Args:
            data: Raw extracted data
            start_time: Start of time range
            end_time: End of time range

        Returns:
            Transformed data
        """
        pass

    @abstractmethod
    def load(self, data: Any) -> int:
        """Load transformed data to destination.

        Args:
            data: Transformed data

        Returns:
            Number of records loaded
        """
        pass

    @retry(max_attempts=3, delay=1.0, exceptions=(MySQLError,))
    def run(self, time_range_minutes: int = 5) -> dict:
        """Execute the full ETL pipeline.

        Args:
            time_range_minutes: Time range to process in minutes

        Returns:
            Pipeline execution summary
        """
        self._start_time = datetime.now()
        end_time = self._start_time
        start_time = end_time - timedelta(minutes=time_range_minutes)

        self.logger.info(
            "Starting pipeline execution",
            time_range_minutes=time_range_minutes
        )

        try:
            # Extract
            self.logger.start_extraction("database", start=str(start_time), end=str(end_time))
            extracted_data = self.extract(start_time, end_time)
            extract_count = len(extracted_data) if isinstance(extracted_data, pd.DataFrame) else 0
            self.logger.info(f"Extracted {extract_count} records")

            # Transform
            self.logger.start_transformation(extract_count)
            transformed_data = self.transform(extracted_data, start_time, end_time)
            self.logger.info("Transformation completed")

            # Load
            self.logger.start_loading("database")
            records_loaded = self.load(transformed_data)
            self._records_processed = records_loaded

            # Complete
            self.logger.complete(records_loaded)
            self._end_time = datetime.now()

            return {
                "pipeline": self.pipeline_name,
                "status": "success",
                "records_processed": records_loaded,
                "start_time": str(self._start_time),
                "end_time": str(self._end_time),
                "duration_seconds": (self._end_time - self._start_time).total_seconds()
            }

        except Exception as e:
            self.logger.error(f"Pipeline execution failed: {e}", exception=e)
            self._end_time = datetime.now()
            return {
                "pipeline": self.pipeline_name,
                "status": "failed",
                "error": str(e),
                "start_time": str(self._start_time),
                "end_time": str(self._end_time)
            }

    def get_status(self) -> dict:
        """Get current pipeline status."""
        return {
            "pipeline_name": self.pipeline_name,
            "records_processed": self._records_processed,
            "last_run_start": str(self._start_time) if self._start_time else None,
            "last_run_end": str(self._end_time) if self._end_time else None,
        }
