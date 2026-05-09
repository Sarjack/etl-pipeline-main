"""Database connection and operations module."""
from mysql.connector import pooling, Error as MySQLError
from typing import Optional, List, Any
from contextlib import contextmanager
from src.config.settings import config
from src.utils.logger import setup_logger

logger = setup_logger("database")


class DatabaseConnection:
    """Database connection manager with connection pooling."""

    _pool: Optional[pooling.MySQLConnectionPool] = None
    _pool_reset_count = 0

    @classmethod
    def initialize_pool(cls):
        """Initialize connection pool."""
        if cls._pool is None:
            try:
                cls._pool = pooling.MySQLConnectionPool(
                    pool_name=config.db.pool_name,
                    pool_size=config.db.pool_size,
                    host=config.db.host,
                    port=config.db.port,
                    user=config.db.user,
                    password=config.db.password,
                    database=config.db.database,
                    autocommit=True
                )
                logger.info(f"Connection pool initialized with {config.db.pool_size} connections")
            except MySQLError as e:
                logger.error(f"Failed to initialize connection pool: {e}")
                raise

    @classmethod
    def reset_pool(cls):
        """Reset the connection pool."""
        cls._pool = None
        cls._pool_reset_count += 1
        logger.info(f"Connection pool reset (reset #{cls._pool_reset_count})")

    @classmethod
    def get_connection(cls, retry_count: int = 2):
        """Get a connection from the pool with retry logic."""
        for attempt in range(retry_count + 1):
            try:
                if cls._pool is None:
                    cls.initialize_pool()
                conn = cls._pool.get_connection()
                return conn
            except MySQLError as e:
                if "pool exhausted" in str(e).lower() or "Failed getting connection" in str(e):
                    logger.warning(f"Pool exhausted, resetting pool (attempt {attempt + 1})")
                    cls.reset_pool()
                    if attempt < retry_count:
                        continue
                raise

    @classmethod
    @contextmanager
    def connection(cls):
        """Context manager for database connections."""
        conn = None
        try:
            conn = cls.get_connection()
            yield conn
        except MySQLError as e:
            logger.error(f"Database connection error: {e}")
            raise
        finally:
            if conn:
                conn.close()

    @classmethod
    def execute_query(
        cls,
        query: str,
        params: Optional[tuple] = None,
        fetch: bool = False,
        fetch_all: bool = True
    ) -> Optional[List[Any]]:
        """Execute a query with optional parameter binding.

        Args:
            query: SQL query with placeholders
            params: Query parameters tuple
            fetch: Whether to fetch results
            fetch_all: Fetch all rows or single row

        Returns:
            Query results if fetch=True
        """
        with cls.connection() as conn:
            cursor = conn.cursor(dictionary=True)
            try:
                if params:
                    cursor.execute(query, params)
                else:
                    cursor.execute(query)

                if fetch:
                    if fetch_all:
                        result = cursor.fetchall()
                    else:
                        result = cursor.fetchone()
                    return result
                return None
            except MySQLError as e:
                logger.error(f"Query execution error: {e}\nQuery: {query}")
                raise
            finally:
                cursor.close()

    @classmethod
    def execute_many(cls, query: str, params_list: List[tuple]) -> int:
        """Execute a query with multiple parameter sets.

        Args:
            query: SQL query with placeholders
            params_list: List of parameter tuples

        Returns:
            Number of rows affected
        """
        with cls.connection() as conn:
            cursor = conn.cursor()
            try:
                cursor.executemany(query, params_list)
                return cursor.rowcount
            except MySQLError as e:
                logger.error(f"Batch execution error: {e}\nQuery: {query}")
                raise
            finally:
                cursor.close()

    @classmethod
    def test_connection(cls) -> bool:
        """Test database connection."""
        try:
            # Direct connection test without pool
            import mysql.connector
            conn = mysql.connector.connect(
                host=config.db.host,
                port=config.db.port,
                user=config.db.user,
                password=config.db.password,
                database=config.db.database
            )
            cursor = conn.cursor()
            cursor.execute("SELECT 1")
            cursor.fetchone()  # Consume the result
            cursor.close()
            conn.close()
            logger.info("Database connection test successful")
            return True
        except Exception as e:
            logger.error(f"Database connection test failed: {e}")
            return False


def get_database() -> DatabaseConnection:
    """Get database connection instance."""
    return DatabaseConnection()
