"""Transaction summary ETL pipeline."""
from datetime import datetime
from typing import Dict, Any
import pandas as pd
from pathlib import Path
from mysql.connector import Error as MySQLError
from src.pipeline.base import BasePipeline
from src.utils.retry import retry


class TransactionPipeline(BasePipeline):
    """Pipeline for processing transaction data."""

    def __init__(self, db=None, products_table_path: str = None):
        super().__init__("transaction", db)
        self._products_table: pd.DataFrame = None
        self._products_table_path = products_table_path or "dataset/product_table.csv"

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
        """Extract transaction data from database.

        Args:
            start_time: Start of time range
            end_time: End of time range

        Returns:
            DataFrame with transaction data
        """
        query = """
            SELECT transaction_id, user_id, product_id, transaction_time, price
            FROM transaction
            WHERE transaction_time BETWEEN %s AND %s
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

    def transform(self, data: pd.DataFrame, start_time: datetime, end_time: datetime) -> Dict[str, Any]:
        """Transform transaction data into summary format.

        Args:
            data: Raw transaction data
            start_time: Start of time range
            end_time: End of time range

        Returns:
            Dictionary with summary data
        """
        if data.empty:
            return {
                "start_time": str(start_time),
                "end_time": str(end_time)
            }

        # Merge with products table
        merged = data.merge(self.products_table, on="product_id", how="left")

        # Extract company from product name
        merged["product_company"] = merged["product_name"].fillna("").apply(
            lambda x: x.split()[0] if x else "Unknown"
        )

        result = {}

        # Units sold by category
        category_counts = merged.groupby("product_category")["transaction_id"].count()
        for cat, count in category_counts.items():
            result[cat] = int(count)

        # Units sold by company
        company_counts = merged.groupby("product_company")["transaction_id"].count()
        for company, count in company_counts.items():
            result[company] = int(count)

        # Sales by category
        sales_by_category = merged.groupby("product_category")["price"].sum()
        for cat, sales in sales_by_category.items():
            result[f"sales_from_{cat}"] = float(sales)

        # Sales by company
        sales_by_company = merged.groupby("product_company")["price"].sum()
        for company, sales in sales_by_company.items():
            result[f"sales_from_{company}"] = float(sales)

        result["start_time"] = str(start_time)
        result["end_time"] = str(end_time)

        return result

    @retry(max_attempts=3, delay=1.0, exceptions=(MySQLError,))
    def load(self, data: Dict[str, Any]) -> int:
        """Load transaction summary to database.

        Args:
            data: Summary dictionary

        Returns:
            Number of records loaded
        """
        if not data or len(data) <= 2:  # Only start_time and end_time
            self.logger.info("No transaction data to load")
            return 0

        # Build dynamic insert query
        columns = list(data.keys())
        # Escape column names with backticks for MySQL
        escaped_columns = [f"`{col}`" if " " in col else col for col in columns]
        placeholders = ["%s"] * len(columns)

        query = f"""
            INSERT INTO transaction_summary ({', '.join(escaped_columns)})
            VALUES ({', '.join(placeholders)})
        """

        values = tuple(data.values())
        self.db.execute_query(query, params=values, fetch=False)
        self.logger.info("Transaction summary loaded to database")
        return 1
