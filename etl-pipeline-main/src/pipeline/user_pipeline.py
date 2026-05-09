"""User signup summary ETL pipeline."""
from datetime import datetime
from typing import Tuple
import pandas as pd
from mysql.connector import Error as MySQLError
from src.pipeline.base import BasePipeline
from src.utils.retry import retry


class UserPipeline(BasePipeline):
    """Pipeline for processing user signup data."""

    # Source categories for aggregation
    SOURCE_CATEGORIES = ["Email", "Facebook", "Instagram", "LinkedIn", "Organic"]

    def __init__(self, db=None):
        super().__init__("user_signup", db)

    @retry(max_attempts=3, delay=1.0, exceptions=(MySQLError,))
    def extract(self, start_time: datetime, end_time: datetime) -> pd.DataFrame:
        """Extract user signup data from database.

        Args:
            start_time: Start of time range
            end_time: End of time range

        Returns:
            DataFrame with user data
        """
        query = """
            SELECT user_id, user_email, user_name, source, is_prime, signup_time
            FROM users
            WHERE signup_time BETWEEN %s AND %s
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

    def transform(self, data: pd.DataFrame, start_time: datetime, end_time: datetime) -> Tuple:
        """Transform user data into summary format.

        Args:
            data: Raw user data
            start_time: Start of time range
            end_time: End of time range

        Returns:
            Tuple of summary data ready for insertion
        """
        if data.empty:
            # Return zeros for all categories
            return (
                start_time.strftime("%Y-%m-%d %H:%M:%S"),
                end_time.strftime("%Y-%m-%d %H:%M:%S"),
                *(0 for _ in self.SOURCE_CATEGORIES),  # Total counts
                *(0 for _ in self.SOURCE_CATEGORIES)   # Prime counts
            )

        # Handle missing source values
        data["source"] = data["source"].fillna("Organic")
        data["source"] = data["source"].replace("Not Available", "Organic")

        # Calculate total signups by source
        source_counts = data["source"].value_counts()
        source_total = [
            int(source_counts.get(src, 0))
            for src in self.SOURCE_CATEGORIES
        ]

        # Calculate prime signups by source
        prime_data = data[data["is_prime"] == 1]
        prime_counts = prime_data["source"].value_counts()
        source_prime = [
            int(prime_counts.get(src, 0))
            for src in self.SOURCE_CATEGORIES
        ]

        return (
            start_time.strftime("%Y-%m-%d %H:%M:%S"),
            end_time.strftime("%Y-%m-%d %H:%M:%S"),
            *source_total,
            *source_prime
        )

    @retry(max_attempts=3, delay=1.0, exceptions=(MySQLError,))
    def load(self, data: Tuple) -> int:
        """Load user summary data to database.

        Args:
            data: Summary tuple

        Returns:
            Number of records loaded (1 for summary)
        """
        query = """
            INSERT INTO signup_summary
            (start_time, end_time, Email, Facebook, Instagram, LinkedIn, Organic,
             prime_from_Email, prime_from_Facebook, prime_from_Instagram,
             prime_from_LinkedIn, prime_from_Organic)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """
        self.db.execute_query(query, params=data, fetch=False)
        self.logger.info("User summary loaded to database")
        return 1
