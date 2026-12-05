"""Data generators for simulating e-commerce data."""
import uuid
import random
import time
from datetime import datetime, timedelta
from typing import Tuple, List, Optional
import pandas as pd
from mysql.connector import Error as MySQLError
from src.utils.database import DatabaseConnection
from src.utils.logger import setup_logger
from src.utils.retry import retry
from src.config.settings import PRODUCTS_CSV

logger = setup_logger("data_generator")


class UserDataGenerator:
    """Generates realistic user signup data."""

    SOURCES = ["LinkedIn", "Email", "Instagram", "Facebook", "Organic", "Not Available"]

    def __init__(self, db: DatabaseConnection = None):
        self.db = db or DatabaseConnection()

    @staticmethod
    def generate_user() -> Tuple[str, str, str, str, int, str]:
        """Generate a single user record.

        Returns:
            Tuple of (user_id, email, name, source, is_prime, signup_time)
        """
        user_id = str(uuid.uuid4())
        email = ''.join(random.choices('abcdefghijklmnopqrstuvwxyz', k=5)) + str(random.randint(1000, 99999)) + "@gmail.com"
        name = random.choice('ABCDEFGHIJKLMNOPQRSTUVWXYZ') + ''.join(random.choices('abcdefghijklmnopqrstuvwxyz', k=4))
        source = random.choice(UserDataGenerator.SOURCES)
        is_prime = random.choice([1, 1, 0, 0, 0, 0, 0])  # ~28% prime users
        signup_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        return user_id, email, name, source, is_prime, signup_time

    @retry(max_attempts=3, delay=0.5, exceptions=(MySQLError,))
    def insert_user(self) -> bool:
        """Insert a single user into database."""
        user_data = self.generate_user()
        query = """
            INSERT INTO users (user_id, user_email, user_name, source, is_prime, signup_time)
            VALUES (%s, %s, %s, %s, %s, %s)
        """
        self.db.execute_query(query, params=user_data, fetch=False)
        return True

    def generate_batch(self, count: int = 10) -> int:
        """Generate multiple users in batch.

        Args:
            count: Number of users to generate

        Returns:
            Number of users inserted
        """
        inserted = 0
        for _ in range(count):
            try:
                if self.insert_user():
                    inserted += 1
                time.sleep(random.random() * 0.5)  # Random delay 0-0.5s
            except Exception as e:
                logger.error(f"Failed to insert user: {e}")
        logger.info(f"Generated {inserted} users")
        return inserted


class TransactionDataGenerator:
    """Generates realistic transaction data."""

    def __init__(self, db: DatabaseConnection = None, products_table_path: str = PRODUCTS_CSV):
        self.db = db or DatabaseConnection()
        self._products: pd.DataFrame = None
        self._products_path = products_table_path
        self._users_cache: List[str] = []
        self._cache_refresh_count = 0

    @property
    def products(self) -> pd.DataFrame:
        """Load and cache products table."""
        if self._products is None:
            try:
                self._products = pd.read_csv(self._products_path)
            except FileNotFoundError:
                logger.warning(f"Products table not found at {self._products_path}")
                self._products = pd.DataFrame()
        return self._products

    def _refresh_users_cache(self) -> List[str]:
        """Refresh the users cache from database."""
        query = "SELECT user_id FROM users"
        results = self.db.execute_query(query, fetch=True, fetch_all=True)
        self._users_cache = [r["user_id"] for r in results] if results else []
        self._cache_refresh_count = 0
        return self._users_cache

    def generate_transaction(self) -> Optional[Tuple[str, str, str, str, int]]:
        """Generate a single transaction record.

        Returns:
            Tuple of (transaction_id, user_id, product_id, transaction_time, price)
        """
        if self.products.empty:
            logger.warning("No products available for transaction generation")
            return None

        # Refresh users cache every 25 transactions
        if self._cache_refresh_count >= 25 or not self._users_cache:
            self._refresh_users_cache()

        if not self._users_cache:
            logger.warning("No users available for transaction generation")
            return None

        transaction_id = "TI-" + str(uuid.uuid4())
        user_id = random.choice(self._users_cache)

        # Select random product
        product_idx = random.randint(0, len(self.products) - 1)
        product_id = self.products.iloc[product_idx]["product_id"]
        price = int(self.products.iloc[product_idx]["product_price"])

        transaction_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        self._cache_refresh_count += 1

        return transaction_id, user_id, product_id, transaction_time, price

    @retry(max_attempts=3, delay=0.5, exceptions=(MySQLError,))
    def insert_transaction(self) -> bool:
        """Insert a single transaction into database."""
        transaction_data = self.generate_transaction()
        if not transaction_data:
            return False

        query = """
            INSERT INTO transaction (transaction_id, user_id, product_id, transaction_time, price)
            VALUES (%s, %s, %s, %s, %s)
        """
        self.db.execute_query(query, params=transaction_data, fetch=False)
        return True

    def generate_batch(self, count: int = 25) -> int:
        """Generate multiple transactions in batch."""
        inserted = 0
        for _ in range(count):
            try:
                if self.insert_transaction():
                    inserted += 1
                time.sleep(random.randint(0, 4))
            except Exception as e:
                logger.error(f"Failed to insert transaction: {e}")
        logger.info(f"Generated {inserted} transactions")
        return inserted


class RefundDataGenerator:
    """Generates realistic refund request data."""

    def __init__(self, db: DatabaseConnection = None):
        self.db = db or DatabaseConnection()
        self._transactions_cache: List[Tuple[str, int]] = []
        self._cache_refresh_count = 0

    def _refresh_transactions_cache(self) -> List[Tuple[str, int]]:
        """Refresh transactions cache from database.

        Prefers purchases from the last 2 days, which are still inside the
        48-hour refund window; falls back to all purchases if there are none.
        """
        recent = datetime.now() - timedelta(days=2)
        results = self.db.execute_query(
            "SELECT transaction_id, price FROM transaction WHERE transaction_time >= %s",
            params=(recent,), fetch=True, fetch_all=True
        )
        if not results:
            results = self.db.execute_query(
                "SELECT transaction_id, price FROM transaction", fetch=True, fetch_all=True
            )
        self._transactions_cache = [(r["transaction_id"], r["price"]) for r in results] if results else []
        self._cache_refresh_count = 0
        return self._transactions_cache

    def generate_refund(self) -> Optional[Tuple[str, str, str, int, str]]:
        """Generate a single refund request.

        Returns:
            Tuple of (ticket_id, user_name, transaction_id, transaction_amount, ticket_raise_time)
        """
        # Refresh cache every 10 refunds
        if self._cache_refresh_count >= 10 or not self._transactions_cache:
            self._refresh_transactions_cache()

        if not self._transactions_cache:
            logger.warning("No transactions available for refund generation")
            return None

        ticket_id = "TICKET-" + str(uuid.uuid4())
        user_name = random.choice('ABCDEFGHIJKLMNOPQRSTUVWXYZ') + ''.join(random.choices('abcdefghijklmnopqrstuvwxyz', k=4))

        # Select random transaction
        transaction_id, amount = random.choice(self._transactions_cache)

        # Introduce errors in 20% of refunds
        if random.choice([1, 1, 1, 1, 0]) == 0:
            if random.choice([0, 1, 0, 0, 0]) == 0:
                # Invalid transaction ID
                transaction_id = transaction_id.replace('0', 's')
            else:
                # Wrong amount
                amount = amount + 100

        ticket_raise_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        self._cache_refresh_count += 1

        return ticket_id, user_name, transaction_id, amount, ticket_raise_time

    @retry(max_attempts=3, delay=0.5, exceptions=(MySQLError,))
    def insert_refund(self) -> bool:
        """Insert a single refund request into database."""
        refund_data = self.generate_refund()
        if not refund_data:
            return False

        query = """
            INSERT INTO refund_detail (ticket_id, user_name, transaction_id, transaction_amount, ticket_raise_time)
            VALUES (%s, %s, %s, %s, %s)
        """
        self.db.execute_query(query, params=refund_data, fetch=False)
        return True

    def generate_batch(self, count: int = 10) -> int:
        """Generate multiple refund requests in batch."""
        inserted = 0
        for _ in range(count):
            try:
                if self.insert_refund():
                    inserted += 1
                time.sleep(random.randint(10, 20))
            except Exception as e:
                logger.error(f"Failed to insert refund: {e}")
        logger.info(f"Generated {inserted} refund requests")
        return inserted


def run_data_generators(user_count: int = 100, transaction_count: int = 25, refund_count: int = 10):
    """Run all data generators with specified counts."""
    from concurrent.futures import ThreadPoolExecutor

    logger.info("Starting data generation")

    user_gen = UserDataGenerator()
    trans_gen = TransactionDataGenerator()
    refund_gen = RefundDataGenerator()

    with ThreadPoolExecutor(max_workers=3) as executor:
        user_future = executor.submit(user_gen.generate_batch, user_count)
        trans_future = executor.submit(trans_gen.generate_batch, transaction_count)
        refund_future = executor.submit(refund_gen.generate_batch, refund_count)

        users_created = user_future.result()
        trans_created = trans_future.result()
        refunds_created = refund_future.result()

    logger.info(f"Data generation complete: {users_created} users, {trans_created} transactions, {refunds_created} refunds")
    return {
        "users": users_created,
        "transactions": trans_created,
        "refunds": refunds_created
    }
