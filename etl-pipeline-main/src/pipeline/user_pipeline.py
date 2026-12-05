"""User signup metrics ETL pipeline."""
from datetime import datetime
import pandas as pd
from mysql.connector import Error as MySQLError
from src.pipeline.base import BucketedPipeline
from src.utils.retry import retry

METRIC_COLUMNS = ["bucket_start", "bucket_end", "source", "signups", "prime_signups"]


class UserPipeline(BucketedPipeline):
    """Summarises user signups per time bucket and acquisition source."""

    source_table = "users"
    time_column = "signup_time"

    def __init__(self, db=None, bucket_minutes: int = None):
        super().__init__("user_signup", db, bucket_minutes)

    @retry(max_attempts=3, delay=1.0, exceptions=(MySQLError,))
    def extract(self, start_time: datetime, end_time: datetime) -> pd.DataFrame:
        """Extract users who signed up in [start_time, end_time]."""
        query = """
            SELECT user_id, user_email, user_name, source, is_prime, signup_time
            FROM users
            WHERE signup_time >= %s AND signup_time <= %s
        """
        results = self.db.execute_query(
            query,
            params=(start_time, end_time),
            fetch=True,
            fetch_all=True
        )

        if not results:
            return pd.DataFrame(columns=["user_id", "user_email", "user_name", "source", "is_prime", "signup_time"])

        return pd.DataFrame(results)

    def transform(self, data: pd.DataFrame, start_time: datetime, end_time: datetime) -> pd.DataFrame:
        """Count signups and Prime signups per bucket and source.

        Returns:
            One row per (bucket_start, source) that had at least one signup
        """
        if data.empty:
            return pd.DataFrame(columns=METRIC_COLUMNS)

        data = self.add_buckets(data)

        # Missing or unknown sources count as organic traffic
        data["source"] = data["source"].fillna("Organic").replace("Not Available", "Organic")
        data["is_prime"] = data["is_prime"].fillna(0).astype(int)

        metrics = (
            data.groupby(["bucket_start", "bucket_end", "source"])
            .agg(signups=("user_id", "count"), prime_signups=("is_prime", "sum"))
            .reset_index()
        )
        return metrics[METRIC_COLUMNS]

    @retry(max_attempts=3, delay=1.0, exceptions=(MySQLError,))
    def load(self, data: pd.DataFrame) -> int:
        """Upsert signup metrics; re-running a bucket overwrites its counts."""
        if data.empty:
            self.logger.info("No signups to load")
            return 0

        records = [
            (
                row.bucket_start.to_pydatetime(),
                row.bucket_end.to_pydatetime(),
                row.source,
                int(row.signups),
                int(row.prime_signups),
            )
            for row in data.itertuples(index=False)
        ]
        query = """
            INSERT INTO signup_metrics (bucket_start, bucket_end, source, signups, prime_signups)
            VALUES (%s, %s, %s, %s, %s)
            ON DUPLICATE KEY UPDATE
                bucket_end = VALUES(bucket_end),
                signups = VALUES(signups),
                prime_signups = VALUES(prime_signups)
        """
        self.db.execute_many(query, records)
        self.logger.info(f"Upserted {len(records)} signup metric rows")
        return len(records)
