"""Refund validation ETL pipeline."""
from datetime import datetime, timedelta
from typing import Tuple
import pandas as pd
from pathlib import Path
from mysql.connector import Error as MySQLError
from src.pipeline.base import BasePipeline
from src.utils.retry import retry


class RefundPipeline(BasePipeline):
    """Pipeline for validating and processing refund requests."""

    def __init__(self, db=None, invalid_refund_path: str = None):
        super().__init__("refund_validation", db)
        self._invalid_refund_path = invalid_refund_path or "invalid_refund_request/invalid_refund_data.csv"

    @retry(max_attempts=3, delay=1.0, exceptions=(MySQLError,))
    def extract(self, start_time: datetime, end_time: datetime) -> pd.DataFrame:
        """Extract refund and transaction data for validation.

        This method extracts:
        - Transactions from last 48 hours (for validation window)
        - Refund requests raised between start_time and end_time
        - Already processed valid refunds

        Args:
            start_time: Start of the refund request window
            end_time: End of the refund request window (the current time)

        Returns:
            DataFrame with combined data
        """
        current_time = end_time
        refund_window_start = start_time
        transaction_window_start = current_time - timedelta(hours=48)

        # Extract transactions from last 48 hours
        transaction_query = """
            SELECT transaction_id, user_id, product_id, transaction_time, price
            FROM transaction
            WHERE transaction_time BETWEEN %s AND %s
        """
        transactions = self.db.execute_query(
            transaction_query,
            params=(transaction_window_start, current_time),
            fetch=True,
            fetch_all=True
        )
        transaction_df = pd.DataFrame(transactions) if transactions else pd.DataFrame(
            columns=["transaction_id", "user_id", "product_id", "transaction_time", "price"]
        )

        # Extract refund requests from last 30 minutes
        refund_query = """
            SELECT ticket_id, user_name, transaction_id, transaction_amount, ticket_raise_time
            FROM refund_detail
            WHERE ticket_raise_time BETWEEN %s AND %s
        """
        refunds = self.db.execute_query(
            refund_query,
            params=(refund_window_start, current_time),
            fetch=True,
            fetch_all=True
        )
        refund_df = pd.DataFrame(refunds) if refunds else pd.DataFrame(
            columns=["ticket_id", "user_name", "transaction_id", "transaction_amount", "ticket_raise_time"]
        )

        # Extract already processed valid refunds
        # (window also covers the whole refund window, so every ticket
        # this run reads can be matched against earlier decisions)
        valid_refund_query = """
            SELECT ticket_id, transaction_id
            FROM valid_refund
            WHERE ticket_raise_time BETWEEN %s AND %s
        """
        valid_refunds = self.db.execute_query(
            valid_refund_query,
            params=(min(transaction_window_start, refund_window_start), current_time),
            fetch=True,
            fetch_all=True
        ) or []
        valid_refund_ids = [r["transaction_id"] for r in valid_refunds]

        # Tickets decided by an earlier run (accepted or rejected) are skipped,
        # so overlapping runs do not report them again
        processed_ticket_ids = {r["ticket_id"] for r in valid_refunds}
        processed_ticket_ids |= self._rejected_ticket_ids()

        return {
            "transactions": transaction_df,
            "refunds": refund_df,
            "valid_refund_ids": valid_refund_ids,
            "processed_ticket_ids": processed_ticket_ids
        }

    def _rejected_ticket_ids(self) -> set:
        """Ticket IDs already written to the invalid refund CSV."""
        csv_path = Path(self._invalid_refund_path)
        if not csv_path.exists():
            return set()
        try:
            rejected = pd.read_csv(csv_path, usecols=["ticket_id"])
        except (ValueError, pd.errors.EmptyDataError):
            return set()
        return set(rejected["ticket_id"].astype(str))

    def transform(self, data: dict, start_time: datetime, end_time: datetime) -> Tuple[pd.DataFrame, pd.DataFrame]:
        """Validate refund requests and categorize them.

        Args:
            data: Dictionary with transactions, refunds, valid_refund_ids
                and processed_ticket_ids
            start_time: Not used
            end_time: Not used

        Returns:
            Tuple of (valid_refunds, invalid_refunds) DataFrames
        """
        transactions = data["transactions"]
        refunds = data["refunds"]
        valid_refund_ids = data["valid_refund_ids"]
        processed_ticket_ids = data.get("processed_ticket_ids", set())

        # Skip tickets an earlier run already accepted or rejected
        if not refunds.empty and processed_ticket_ids:
            refunds = refunds[~refunds["ticket_id"].astype(str).isin(processed_ticket_ids)]

        if refunds.empty:
            return pd.DataFrame(), pd.DataFrame()

        # Validate transaction IDs exist in recent transactions
        valid_transaction_ids = set(transactions["transaction_id"].tolist())
        refunds_with_valid_tid = refunds[refunds["transaction_id"].isin(valid_transaction_ids)].copy()
        refunds_with_invalid_tid = refunds[~refunds["transaction_id"].isin(valid_transaction_ids)].copy()

        # Mark invalid transaction IDs
        if not refunds_with_invalid_tid.empty:
            refunds_with_invalid_tid["refund_reject_reason"] = "Invalid Transaction ID or Transaction ID expired"

        # Check if already processed
        already_processed = refunds_with_valid_tid[
            refunds_with_valid_tid["transaction_id"].isin(valid_refund_ids)
        ].copy()
        valid_new_refunds = refunds_with_valid_tid[
            ~refunds_with_valid_tid["transaction_id"].isin(valid_refund_ids)
        ].copy()

        # Mark already processed
        if not already_processed.empty:
            already_processed["refund_reject_reason"] = "Refund Already Processed"

        # Several tickets in this batch may target the same transaction:
        # accept only the earliest one, reject the rest as duplicates
        valid_new_refunds = valid_new_refunds.sort_values("ticket_raise_time", kind="stable")
        is_duplicate = valid_new_refunds.duplicated(subset="transaction_id", keep="first")
        duplicate_in_batch = valid_new_refunds[is_duplicate].copy()
        valid_new_refunds = valid_new_refunds[~is_duplicate].copy()

        if not duplicate_in_batch.empty:
            duplicate_in_batch["refund_reject_reason"] = "Duplicate Refund Request"

        # Combine invalid refunds
        invalid_refunds = pd.concat(
            [refunds_with_invalid_tid, already_processed, duplicate_in_batch],
            ignore_index=True
        )

        # Enrich valid refunds with user_id and price from transactions
        if not valid_new_refunds.empty:
            valid_new_refunds = valid_new_refunds.merge(
                transactions[["transaction_id", "user_id", "price"]],
                on="transaction_id",
                how="left"
            )

        return valid_new_refunds, invalid_refunds

    @retry(max_attempts=3, delay=1.0, exceptions=(MySQLError,))
    def load(self, data: Tuple[pd.DataFrame, pd.DataFrame]) -> int:
        """Load valid refunds to database and invalid to CSV.

        Args:
            data: Tuple of (valid_refunds, invalid_refunds) DataFrames

        Returns:
            Total records processed
        """
        valid_refunds, invalid_refunds = data
        total_processed = 0

        # Load valid refunds to database
        if not valid_refunds.empty:
            records = [
                (
                    row["ticket_id"],
                    row["transaction_id"],
                    row["user_id"],
                    int(row["price"]),
                    row["ticket_raise_time"]
                )
                for _, row in valid_refunds.iterrows()
            ]

            query = """
                INSERT INTO valid_refund
                (ticket_id, transaction_id, user_id, price, ticket_raise_time)
                VALUES (%s, %s, %s, %s, %s)
            """
            self.db.execute_many(query, records)
            total_processed += len(records)
            self.logger.info(f"Loaded {len(records)} valid refunds to database")

        # Load invalid refunds to CSV
        if not invalid_refunds.empty:
            csv_path = Path(self._invalid_refund_path)
            csv_path.parent.mkdir(parents=True, exist_ok=True)

            # Load existing data and append
            if csv_path.exists():
                existing = pd.read_csv(csv_path)
                combined = pd.concat([existing, invalid_refunds], ignore_index=True)
                combined.to_csv(csv_path, index=False)
            else:
                invalid_refunds.to_csv(csv_path, index=False)

            total_processed += len(invalid_refunds)
            self.logger.info(f"Saved {len(invalid_refunds)} invalid refunds to CSV")

        return total_processed

    def run(self, time_range_minutes: int = 30) -> dict:
        """Run the refund validation pipeline.

        Note: time_range_minutes is used for refund window, transaction window is always 48 hours.
        """
        return super().run(time_range_minutes)
