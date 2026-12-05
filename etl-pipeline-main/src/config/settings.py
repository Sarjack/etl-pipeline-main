"""Configuration management using environment variables."""
import os
from pathlib import Path
from dataclasses import dataclass
from typing import Optional
from dotenv import load_dotenv

# Load .env file
env_path = Path(__file__).parent.parent.parent / ".env"
load_dotenv(env_path)


@dataclass
class DatabaseConfig:
    """Database connection configuration."""
    host: str = os.getenv("DB_HOST", "localhost")
    port: int = int(os.getenv("DB_PORT", "3306"))
    user: str = os.getenv("DB_USER", "root")
    password: str = os.getenv("DB_PASSWORD", "")
    database: str = os.getenv("DB_NAME", "website")
    pool_name: str = "etl_pool"
    pool_size: int = 5

    def get_connection_params(self) -> dict:
        """Get connection parameters for mysql.connector."""
        return {
            "host": self.host,
            "port": self.port,
            "user": self.user,
            "password": self.password,
            "database": self.database,
            "pool_name": self.pool_name,
            "pool_size": self.pool_size,
        }


@dataclass
class APIConfig:
    """API server configuration."""
    host: str = os.getenv("API_HOST", "0.0.0.0")
    port: int = int(os.getenv("API_PORT", "8000"))
    debug: bool = os.getenv("API_DEBUG", "false").lower() == "true"


@dataclass
class PipelineConfig:
    """Pipeline scheduling configuration."""
    user_interval_seconds: int = int(os.getenv("PIPELINE_USER_INTERVAL_SECONDS", "30"))
    transaction_interval_seconds: int = int(os.getenv("PIPELINE_TRANSACTION_INTERVAL_SECONDS", "60"))
    refund_interval_seconds: int = int(os.getenv("PIPELINE_REFUND_INTERVAL_SECONDS", "90"))
    # Size of the time buckets signup and sales metrics are summarised into
    bucket_minutes: int = int(os.getenv("PIPELINE_BUCKET_MINUTES", "15"))


@dataclass
class WarehouseConfig:
    """DuckDB analytics warehouse configuration."""
    path: str = str(
        (Path(__file__).resolve().parents[2] / os.getenv("WAREHOUSE_PATH", "warehouse/analytics.duckdb")).resolve()
    )


@dataclass
class LoggingConfig:
    """Logging configuration."""
    level: str = os.getenv("LOG_LEVEL", "INFO")
    format: str = os.getenv("LOG_FORMAT", "json")


@dataclass
class Config:
    """Main configuration class."""
    db: DatabaseConfig = None
    api: APIConfig = None
    pipeline: PipelineConfig = None
    logging: LoggingConfig = None
    warehouse: WarehouseConfig = None

    def __post_init__(self):
        self.db = DatabaseConfig()
        self.api = APIConfig()
        self.pipeline = PipelineConfig()
        self.logging = LoggingConfig()
        self.warehouse = WarehouseConfig()


# Global config instance
config = Config()
