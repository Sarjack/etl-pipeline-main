"""Refund validation ETL pipeline."""
from datetime import datetime, timedelta
from typing import List, Optional, Tuple, Any
import pandas as pd
from pathlib import Path
from mysql.connector import Error as MySQLError
from src.pipeline.base import BasePipeline
from src.utils.retry import retry
from src.config.settings import INVALID_REFUND_CSV

# A refund may only be requested within this long after the purchase
REFUND_WINDOW = timedelta(hours=48)
# Max IDs per "IN (...)" query
_ID_CHUNK = 500

TICKET_COLUMNS = ["ticket_id", "user_name", "transaction_id", "transaction_amount", "ticket_raise_time"]
TRANSACTION_COLUMNS = ["transaction_id", "user_id", "transaction_time", "price"]

REASON_INVALID = "Invalid Transaction ID or Transaction ID expired"
REASON_ALREADY_PROCESSED = "Refund Already Processed"
REASON_DUPLICATE = "Duplicate Refund Request"


class RefundPipeline(BasePipeline):
    """Pipeline for validating and processing refund requests.

    Runs incrementally on ticket_raise_time: each run picks up the tickets raised
    since the previous run. Tickets already decided (accepted in valid_refund or
    rejected in the CSV) are skipped, so re-running is safe.
    """

    def __init__(self, db=None, invalid_refund_path: str = None):
        super().__init__("refund_validation", db)
        self._invalid_refund_path = invalid_refund_path or INVALID_REFUND_CSV
        self._latest_ticket_time: Optional[datetime] = None

    def earliest_event_time(self) -> Optional[datetime]:
        row = self.db.execute_query(
            "SELECT MIN(ticket_raise_time) AS earliest FROM refund_detail",
            fetch=True,
            fetch_all=False
        )
        return row["earliest"] if row else None

    def next_watermark(self, start_time: datetime, end_time: datetime, transformed: Any) -> Optional[datetime]:
        # Tickets raised in the same second as the watermark are read again
        # next run (">=") and then skipped as already processed
        return self._latest_ticket_time

    def _query_by_ids(self, query_template: str, ids: List[str]) -> list:
        """Run `query_template` (with one {placeholders} slot) for ids in chunks."""
        rows = []
        for i in range(0, len(ids), _ID_CHUNK):
            chunk = ids[i:i + _ID_CHUNK]
            query = query_template.format(placeholders=", ".join(["%s"] * len(chunk)))
            rows.extend(self.db.execute_query(query, params=tuple(chunk), fetch=True, fetch_all=True) or [])
        return rows

    @retry(max_attempts=3, delay=1.0, exceptions=(MySQLError,))
    def extract(self, start_time: datetime, end_time: datetime) -> dict:
        """Extract new refund tickets and the data needed to validate them.

        - Tickets raised in [start_time, end_time]
        - The transactions those tickets refer to
        - Earlier accepted refunds for those transactions
        - Ticket IDs already accepted or rejected by earlier runs
        """
        tickets = self.db.execute_query(
            """
            SELECT ticket_id, user_name, transaction_id, transaction_amount, ticket_raise_time
            FROM refund_detail
            WHERE ticket_raise_time >= %s AND ticket_raise_time <= %s
            """,
            params=(start_time, end_time),
            fetch=True,
            fetch_all=True
        ) or []
        refund_df = pd.DataFrame(tickets, columns=TICKET_COLUMNS)
        self._latest_ticket_time = (
            pd.to_datetime(refund_df["ticket_raise_time"]).max().to_pydatetime() if tickets else None
        )

        transaction_ids = sorted({str(t) for t in refund_df["transaction_id"].dropna()})

        transactions = self._query_by_ids(
            """
            SELECT transaction_id, user_id, transaction_time, price
            FROM transaction
            WHERE transaction_id IN ({placeholders})
            """,
            transaction_ids
        )
        transaction_df = pd.DataFrame(transactions, columns=TRANSACTION_COLUMNS)

        valid_refunds = self._query_by_ids(
            """
            SELECT ticket_id, transaction_id
            FROM valid_refund
            WHERE transaction_id IN ({placeholders})
            """,
            transaction_ids
        )
        valid_refund_ids = [r["transaction_id"] for r in valid_refunds]

        # Tickets decided by an earlier run (accepted or rejected) are skipped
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
        """Validate refund requests and split them into accepted and rejected.

        A ticket is rejected when:
        - its transaction does not exist, or the ticket was raised more than
          48 hours after the purchase (or before it)
        - the transaction was already refunded by an earlier run
        - another ticket in this run already claims the same transaction

        Returns:
            Tuple of (valid_refunds, invalid_refunds) DataFrames
        """
        transactions = data["transactions"]
        refunds = data["refunds"]
        valid_refund_ids = set(data["valid_refund_ids"])
        processed_ticket_ids = data.get("processed_ticket_ids", set())

        # Skip tickets an earlier run already accepted or rejected
        if not refunds.empty and processed_ticket_ids:
            refunds = refunds[~refunds["ticket_id"].astype(str).isin(processed_ticket_ids)]

        if refunds.empty:
            return pd.DataFrame(), pd.DataFrame()

        reject_columns = list(refunds.columns) + ["refund_reject_reason"]

        checked = refunds.merge(
            transactions[["transaction_id", "user_id", "transaction_time", "price"]],
            on="transaction_id",
            how="left"
        )

        # Transaction must exist and the ticket must be within 48h of the purchase
        age = pd.to_datetime(checked["ticket_raise_time"]) - pd.to_datetime(checked["transaction_time"])
        in_window = checked["transaction_time"].notna() & (age >= timedelta(0)) & (age <= REFUND_WINDOW)

        invalid_tid = checked[~in_window].copy()
        invalid_tid["refund_reject_reason"] = REASON_INVALID
        candidates = checked[in_window]

        # Transaction already refunded by an earlier run
        is_refunded = candidates["transaction_id"].isin(valid_refund_ids)
        already_processed = candidates[is_refunded].copy()
        already_processed["refund_reject_reason"] = REASON_ALREADY_PROCESSED
        candidates = candidates[~is_refunded]

        # Several tickets in this run for one transaction: accept the earliest
        candidates = candidates.sort_values("ticket_raise_time", kind="stable")
        is_duplicate = candidates.duplicated(subset="transaction_id", keep="first")
        duplicate_in_batch = candidates[is_duplicate].copy()
        duplicate_in_batch["refund_reject_reason"] = REASON_DUPLICATE
        valid_new_refunds = candidates[~is_duplicate].copy()

        rejected = [
            frame[reject_columns]
            for frame in (invalid_tid, already_processed, duplicate_in_batch)
            if not frame.empty
        ]
        invalid_refunds = pd.concat(rejected, ignore_index=True) if rejected else pd.DataFrame()

        return valid_new_refunds.reset_index(drop=True), invalid_refunds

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

        # Load valid refunds; the unique keys on ticket_id and transaction_id
        # make a repeated insert a no-op instead of a second refund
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
                ON DUPLICATE KEY UPDATE ticket_id = ticket_id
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
