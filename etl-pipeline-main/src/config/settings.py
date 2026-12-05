"""Configuration management using environment variables."""
import os
from pathlib import Path
from dataclasses import dataclass
from typing import Optional
from dotenv import load_dotenv

# Project root: paths below are absolute so code works from any working
# directory (e.g. Dagster runs each step in its own process)
PROJECT_ROOT = Path(__file__).resolve().parents[2]

# Load .env first: it can set the paths below. Real environment variables win
# (load_dotenv does not override them), which is how Docker configures the app.
env_path = PROJECT_ROOT / ".env"
load_dotenv(env_path)

PRODUCTS_CSV = str(PROJECT_ROOT / "dataset" / "product_table.csv")
# Everything the app writes (warehouse, model, rejected refunds, manifest) goes
# under DATA_DIR: the project folder by default, a volume in Docker
DATA_DIR = (PROJECT_ROOT / os.getenv("DATA_DIR", ".")).resolve()
INVALID_REFUND_CSV = str(DATA_DIR / "invalid_refund_request" / "invalid_refund_data.csv")
BACKFILL_MANIFEST = str(DATA_DIR / "generated" / "backfill_manifest.json")


@dataclass
class DatabaseConfig:
    """Database connection configuration. Defaults: the Docker database
    (docker compose up -d mysql)."""
    host: str = os.getenv("DB_HOST", "localhost")
    port: int = int(os.getenv("DB_PORT", "3307"))
    user: str = os.getenv("DB_USER", "root")
    password: str = os.getenv("DB_PASSWORD", "etl-demo")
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
class AIConfig:
    """Local LLM (Ollama) used to answer questions about the data."""
    ollama_url: str = os.getenv("OLLAMA_URL", "http://127.0.0.1:11434").rstrip("/")
    model: str = os.getenv("OLLAMA_MODEL", "qwen2.5-coder:3b")
    # The first request after a restart loads the model, which can take a minute or more
    timeout_seconds: int = int(os.getenv("OLLAMA_TIMEOUT_SECONDS", "180"))


@dataclass
class WarehouseConfig:
    """DuckDB analytics warehouse configuration."""
    path: str = str(
        (DATA_DIR / os.getenv("WAREHOUSE_PATH", "warehouse/analytics.duckdb")).resolve()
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
    ai: AIConfig = None

    def __post_init__(self):
        self.db = DatabaseConfig()
        self.api = APIConfig()
        self.pipeline = PipelineConfig()
        self.logging = LoggingConfig()
        self.warehouse = WarehouseConfig()
        self.ai = AIConfig()


# Global config instance
config = Config()
