"""Pipeline-owned tables, watermarks and time-bucket helpers.

The source tables (users, transaction, refund_detail) come from website_dump.sql.
Every table the pipelines write to is created here, so an existing database is
upgraded automatically the first time a pipeline runs.
"""
from datetime import datetime, timedelta
from threading import Lock
from typing import Optional

# Bucket boundaries are counted from this fixed point, so any bucket size works
BUCKET_EPOCH = datetime(2000, 1, 1)

PIPELINE_TABLES = [
    """
    CREATE TABLE IF NOT EXISTS refund_risk_score (
        ticket_id VARCHAR(50) NOT NULL PRIMARY KEY,
        transaction_id VARCHAR(50) NOT NULL,
        user_id VARCHAR(50) NOT NULL,
        raised_at DATETIME NOT NULL,
        claimed_amount BIGINT NULL,
        price BIGINT NULL,
        risk_score DOUBLE NOT NULL,
        risk_level VARCHAR(10) NOT NULL,
        reasons TEXT NOT NULL,
        rule_decision VARCHAR(20) NOT NULL,
        model_version VARCHAR(30) NOT NULL,
        scored_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
        KEY idx_refund_risk_raised (raised_at)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS pipeline_watermark (
        pipeline_name VARCHAR(50) NOT NULL PRIMARY KEY,
        last_processed_at DATETIME NOT NULL,
        updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS signup_metrics (
        bucket_start DATETIME NOT NULL,
        bucket_end DATETIME NOT NULL,
        source VARCHAR(50) NOT NULL,
        signups INT NOT NULL,
        prime_signups INT NOT NULL,
        updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
        PRIMARY KEY (bucket_start, source)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS sales_metrics (
        bucket_start DATETIME NOT NULL,
        bucket_end DATETIME NOT NULL,
        dimension VARCHAR(20) NOT NULL,
        dimension_value VARCHAR(100) NOT NULL,
        units INT NOT NULL,
        revenue BIGINT NOT NULL,
        updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
        PRIMARY KEY (bucket_start, dimension, dimension_value)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS valid_refund (
        ticket_id VARCHAR(50) NOT NULL,
        transaction_id VARCHAR(50) NOT NULL,
        user_id VARCHAR(50) DEFAULT NULL,
        price INT DEFAULT NULL,
        ticket_raise_time DATETIME DEFAULT NULL,
        UNIQUE KEY uq_valid_refund_ticket (ticket_id),
        UNIQUE KEY uq_valid_refund_transaction (transaction_id)
    )
    """,
]

# Unique keys added to a valid_refund table created by an older version
_VALID_REFUND_KEYS = {
    "uq_valid_refund_ticket": "ticket_id",
    "uq_valid_refund_transaction": "transaction_id",
}

_schema_lock = Lock()
_schema_ready = False


def ensure_schema(db) -> None:
    """Create pipeline tables and keys if missing. Runs once per process."""
    global _schema_ready
    with _schema_lock:
        if _schema_ready:
            return
        for ddl in PIPELINE_TABLES:
            db.execute_query(ddl, fetch=False)

        existing = db.execute_query(
            """
            SELECT DISTINCT INDEX_NAME AS index_name
            FROM information_schema.STATISTICS
            WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'valid_refund'
            """,
            fetch=True,
            fetch_all=True,
        ) or []
        existing_names = {row["index_name"] for row in existing}
        for key_name, column in _VALID_REFUND_KEYS.items():
            if key_name not in existing_names:
                db.execute_query(
                    f"ALTER TABLE valid_refund ADD UNIQUE KEY {key_name} ({column})",
                    fetch=False,
                )
        _schema_ready = True


def get_watermark(db, pipeline_name: str) -> Optional[datetime]:
    """Return how far a pipeline has processed, or None if it never ran."""
    row = db.execute_query(
        "SELECT last_processed_at FROM pipeline_watermark WHERE pipeline_name = %s",
        params=(pipeline_name,),
        fetch=True,
        fetch_all=False,
    )
    return row["last_processed_at"] if row else None


def set_watermark(db, pipeline_name: str, value: datetime) -> None:
    """Store how far a pipeline has processed."""
    db.execute_query(
        """
        INSERT INTO pipeline_watermark (pipeline_name, last_processed_at)
        VALUES (%s, %s)
        ON DUPLICATE KEY UPDATE last_processed_at = VALUES(last_processed_at)
        """,
        params=(pipeline_name, value),
        fetch=False,
    )


def floor_to_bucket(value: datetime, bucket_minutes: int) -> datetime:
    """Start of the fixed-size time bucket that contains `value`."""
    size = timedelta(minutes=bucket_minutes)
    return BUCKET_EPOCH + ((value - BUCKET_EPOCH) // size) * size
