"""Base pipeline class with ETL structure."""
from abc import ABC, abstractmethod
from typing import Any, Optional
from datetime import datetime, timedelta
import pandas as pd
from src.utils.database import DatabaseConnection
from src.utils.logger import PipelineLogger
from src.utils.retry import retry
from src.pipeline.state import ensure_schema, get_watermark, set_watermark, floor_to_bucket, BUCKET_EPOCH
from src.config.settings import config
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

    def earliest_event_time(self) -> Optional[datetime]:
        """Time of the oldest source record; where a first run starts."""
        return None

    def align_start(self, start_time: datetime) -> datetime:
        """Adjust the start of the range to process (e.g. to a bucket boundary)."""
        return start_time

    def next_watermark(self, start_time: datetime, end_time: datetime, transformed: Any) -> Optional[datetime]:
        """Watermark to store after a successful run; None keeps the current one."""
        return end_time

    def _resolve_start(
        self,
        end_time: datetime,
        watermark: Optional[datetime],
        time_range_minutes: Optional[int],
        full_refresh: bool
    ) -> datetime:
        """Pick where this run starts.

        - time_range_minutes: reprocess that many minutes back from now
        - full_refresh: reprocess everything from the oldest source record
        - otherwise: continue from the stored watermark (first run = everything)
        """
        if time_range_minutes:
            start = end_time - timedelta(minutes=time_range_minutes)
        elif watermark is not None and not full_refresh:
            start = watermark
        else:
            start = self.earliest_event_time() or end_time
        return self.align_start(min(start, end_time))

    @retry(max_attempts=3, delay=1.0, exceptions=(MySQLError,))
    def run(self, time_range_minutes: Optional[int] = None, full_refresh: bool = False) -> dict:
        """Execute the full ETL pipeline.

        By default the run is incremental: it continues from where the previous
        run stopped (the watermark), so no records are skipped or counted twice.

        Args:
            time_range_minutes: Reprocess this many minutes back instead
            full_refresh: Reprocess everything from the oldest source record

        Returns:
            Pipeline execution summary
        """
        self._start_time = datetime.now().replace(microsecond=0)
        end_time = self._start_time

        try:
            ensure_schema(self.db)
            watermark = get_watermark(self.db, self.pipeline_name)
            start_time = self._resolve_start(end_time, watermark, time_range_minutes, full_refresh)

            self.logger.info(
                "Starting pipeline execution",
                window_start=str(start_time),
                window_end=str(end_time),
                previous_watermark=str(watermark)
            )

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

            # Advance the watermark only after a successful load, and never move it
            # backwards (a time-range reprocess of old data must not rewind it)
            new_watermark = self.next_watermark(start_time, end_time, transformed_data)
            if new_watermark is not None and (watermark is None or new_watermark > watermark):
                set_watermark(self.db, self.pipeline_name, new_watermark)
                watermark = new_watermark

            # Complete
            self.logger.complete(records_loaded)
            self._end_time = datetime.now()

            return {
                "pipeline": self.pipeline_name,
                "status": "success",
                "records_processed": records_loaded,
                "window_start": str(start_time),
                "window_end": str(end_time),
                "watermark": str(watermark) if watermark else None,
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


class BucketedPipeline(BasePipeline):
    """Pipeline that summarises events into fixed-size time buckets.

    Each run recomputes whole buckets from the watermark up to now and upserts
    them, so re-running is safe. The watermark is the start of the bucket that
    is still open, which is recomputed on the next run as more events arrive.
    """

    # Source table and timestamp column, set by subclasses
    source_table: str = ""
    time_column: str = ""

    def __init__(self, pipeline_name: str, db: DatabaseConnection = None, bucket_minutes: int = None):
        super().__init__(pipeline_name, db)
        self.bucket_minutes = bucket_minutes or config.pipeline.bucket_minutes

    def earliest_event_time(self) -> Optional[datetime]:
        row = self.db.execute_query(
            f"SELECT MIN({self.time_column}) AS earliest FROM `{self.source_table}`",
            fetch=True,
            fetch_all=False
        )
        return row["earliest"] if row else None

    def align_start(self, start_time: datetime) -> datetime:
        return floor_to_bucket(start_time, self.bucket_minutes)

    def next_watermark(self, start_time: datetime, end_time: datetime, transformed: Any) -> Optional[datetime]:
        return floor_to_bucket(end_time, self.bucket_minutes)

    def add_buckets(self, data: pd.DataFrame) -> pd.DataFrame:
        """Add bucket_start / bucket_end columns based on the event time."""
        data = data.copy()
        times = pd.to_datetime(data[self.time_column])
        size = pd.Timedelta(minutes=self.bucket_minutes)
        epoch = pd.Timestamp(BUCKET_EPOCH)
        data["bucket_start"] = epoch + ((times - epoch) // size) * size
        data["bucket_end"] = data["bucket_start"] + size
        return data
