"""Sales metrics ETL pipeline."""
from datetime import datetime
import pandas as pd
from pathlib import Path
from mysql.connector import Error as MySQLError
from src.pipeline.base import BucketedPipeline
from src.utils.retry import retry
from src.config.settings import PRODUCTS_CSV

METRIC_COLUMNS = ["bucket_start", "bucket_end", "dimension", "dimension_value", "units", "revenue"]


class TransactionPipeline(BucketedPipeline):
    """Summarises units sold and revenue per time bucket, by category and by brand."""

    source_table = "transaction"
    time_column = "transaction_time"

    def __init__(self, db=None, products_table_path: str = None, bucket_minutes: int = None):
        super().__init__("transaction", db, bucket_minutes)
        self._products_table: pd.DataFrame = None
        self._products_table_path = products_table_path or PRODUCTS_CSV

    @property
    def products_table(self) -> pd.DataFrame:
        """Load and cache products table."""
        if self._products_table is None:
            path = Path(self._products_table_path)
            if path.exists():
                self._products_table = pd.read_csv(path)
            else:
                self.logger.warning(f"Products table not found at {path}")
                self._products_table = pd.DataFrame(
                    columns=["product_id", "product_name", "product_category", "product_price"]
                )
        return self._products_table

    @retry(max_attempts=3, delay=1.0, exceptions=(MySQLError,))
    def extract(self, start_time: datetime, end_time: datetime) -> pd.DataFrame:
        """Extract transactions made in [start_time, end_time]."""
        query = """
            SELECT transaction_id, user_id, product_id, transaction_time, price
            FROM transaction
            WHERE transaction_time >= %s AND transaction_time <= %s
        """
        results = self.db.execute_query(
            query,
            params=(start_time, end_time),
            fetch=True,
            fetch_all=True
        )

        if not results:
            return pd.DataFrame(
                columns=["transaction_id", "user_id", "product_id", "transaction_time", "price"]
            )

        return pd.DataFrame(results)

    def transform(self, data: pd.DataFrame, start_time: datetime, end_time: datetime) -> pd.DataFrame:
        """Units sold and revenue per bucket, for each category and each brand.

        Returns:
            Long-format rows: (bucket_start, bucket_end, dimension, dimension_value,
            units, revenue) where dimension is "category" or "brand". A new
            category or brand is simply a new row, no schema change needed.
        """
        if data.empty:
            return pd.DataFrame(columns=METRIC_COLUMNS)

        data = self.add_buckets(data)
        merged = data.merge(
            self.products_table[["product_id", "product_name", "product_category"]],
            on="product_id",
            how="left"
        )

        # Brand is the first word of the product name; unknown products are kept
        merged["category"] = merged["product_category"].fillna("Unknown")
        merged["brand"] = merged["product_name"].fillna("").str.split().str[0].fillna("Unknown")
        merged["price"] = pd.to_numeric(merged["price"]).fillna(0)

        frames = []
        for dimension in ("category", "brand"):
            grouped = (
                merged.groupby(["bucket_start", "bucket_end", dimension])
                .agg(units=("transaction_id", "count"), revenue=("price", "sum"))
                .reset_index()
                .rename(columns={dimension: "dimension_value"})
            )
            grouped["dimension"] = dimension
            frames.append(grouped)

        return pd.concat(frames, ignore_index=True)[METRIC_COLUMNS]

    @retry(max_attempts=3, delay=1.0, exceptions=(MySQLError,))
    def load(self, data: pd.DataFrame) -> int:
        """Upsert sales metrics; re-running a bucket overwrites its values."""
        if data.empty:
            self.logger.info("No transactions to load")
            return 0

        records = [
            (
                row.bucket_start.to_pydatetime(),
                row.bucket_end.to_pydatetime(),
                row.dimension,
                row.dimension_value,
                int(row.units),
                int(row.revenue),
            )
            for row in data.itertuples(index=False)
        ]
        query = """
            INSERT INTO sales_metrics
                (bucket_start, bucket_end, dimension, dimension_value, units, revenue)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON DUPLICATE KEY UPDATE
                bucket_end = VALUES(bucket_end),
                units = VALUES(units),
                revenue = VALUES(revenue)
        """
        self.db.execute_many(query, records)
        self.logger.info(f"Upserted {len(records)} sales metric rows")
        return len(records)
