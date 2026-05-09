# ETL Pipeline — E-commerce Data Processing

> Production-ready ETL pipeline for processing e-commerce data with FastAPI backend, structured logging, and Docker deployment.

---

## Features

- **3 ETL Pipelines:** User Signup, Transaction, Refund Validation
- **FastAPI Backend:** RESTful API with `/run-pipeline`, `/status`, `/metrics` endpoints
- **Connection Pooling:** Efficient MySQL database connections
- **Retry Mechanism:** Resilient operations with exponential backoff
- **Structured Logging:** JSON-formatted logs for production
- **Parallel Processing:** ThreadPoolExecutor for concurrent pipeline execution
- **Docker Ready:** Complete containerization with docker-compose
- **Dashboard:** Real-time monitoring UI

---

## Project Structure

```
etlpipeline-main/
├── src/
│   ├── api/                        # FastAPI application
│   │   ├── main.py                 # API endpoints
│   │   ├── schemas.py              # Pydantic models
│   │   └── pipeline_manager.py    # Pipeline orchestration
│   ├── pipeline/                   # ETL pipelines
│   │   ├── base.py                 # Abstract base pipeline
│   │   ├── user_pipeline.py        # User signup summary
│   │   ├── transaction_pipeline.py # Transaction summary
│   │   └── refund_pipeline.py      # Refund validation
│   ├── utils/                      # Utilities
│   │   ├── database.py             # Connection pooling
│   │   ├── logger.py               # Structured logging
│   │   └── retry.py                # Retry decorator
│   └── config/                     # Configuration
│       └── settings.py             # Environment config
├── data_generator/                 # Test data generators
├── dashboard/
│   └── index.html                  # Monitoring dashboard
├── dataset/
│   └── product_table.csv           # Product catalog
├── config.yaml                     # YAML configuration
├── .env.example                    # Environment template
├── requirements.txt                # Python dependencies
├── Dockerfile                      # Container definition
├── docker-compose.yml              # Multi-container setup
├── main.py                         # CLI entry point
└── website_dump.sql                # Database schema
```

---

## Quick Start

### 1. Prerequisites

- Python 3.11+
- MySQL 8.0+
- Docker *(optional)*

### 2. Local Setup

```bash
cd etlpipeline-main

# Create virtual environment
python -m venv venv
source venv/bin/activate        # Linux/Mac
# venv\Scripts\activate         # Windows

# Install dependencies
pip install -r requirements.txt

# Copy and configure environment
cp .env.example .env
# Edit .env with your database credentials
```

### 3. Database Setup

```bash
mysql -u root -p -e "CREATE DATABASE IF NOT EXISTS website;"
mysql -u root -p website < website_dump.sql
```

### 4. Run the Application

```bash
# Start API server
python main.py api

# Run specific pipeline
python main.py run user
python main.py run transaction
python main.py run refund
python main.py run all

# Generate test data
python main.py generate --users 100 --transactions 25 --refunds 10
```

### 5. Access the Application

| Service       | URL                          |
|---------------|------------------------------|
| API           | http://localhost:8000        |
| Dashboard     | http://localhost:8000/dashboard |
| Swagger Docs  | http://localhost:8000/docs   |
| ReDoc         | http://localhost:8000/redoc  |

---

## Docker Deployment

```bash
# Build and start all services
docker-compose up -d --build

# View logs
docker-compose logs -f etl-api

# Stop services
docker-compose down
```

---

## Environment Variables

| Variable      | Default     | Description         |
|---------------|-------------|---------------------|
| `DB_HOST`     | `localhost` | MySQL host          |
| `DB_PORT`     | `3306`      | MySQL port          |
| `DB_USER`     | `root`      | MySQL user          |
| `DB_PASSWORD` | —           | MySQL password      |
| `DB_NAME`     | `website`   | Database name       |
| `API_HOST`    | `0.0.0.0`   | API host            |
| `API_PORT`    | `8000`      | API port            |
| `LOG_LEVEL`   | `INFO`      | Logging level       |

---

## API Endpoints

| Method | Endpoint                   | Description         |
|--------|----------------------------|---------------------|
| GET    | `/`                        | API info            |
| GET    | `/health`                  | Health check        |
| POST   | `/run-pipeline`            | Execute pipeline(s) |
| GET    | `/status`                  | Pipeline status     |
| GET    | `/metrics`                 | Execution metrics   |
| GET    | `/pipeline/{name}/history` | Pipeline history    |
| GET    | `/dashboard`               | Monitoring UI       |

### Example API Calls

```bash
# Run all pipelines
curl -X POST http://localhost:8000/run-pipeline \
  -H "Content-Type: application/json" \
  -d '{"pipeline": "all", "time_range_minutes": 5}'

# Run specific pipeline
curl -X POST http://localhost:8000/run-pipeline \
  -H "Content-Type: application/json" \
  -d '{"pipeline": "user"}'

# Get status
curl http://localhost:8000/status

# Get metrics
curl http://localhost:8000/metrics
```

---

## ETL Pipelines

### Pipeline 1: User Signup Summary
- **Extract:** Users from last N minutes
- **Transform:** Aggregate by source (Email, Facebook, Instagram, LinkedIn, Organic)
- **Load:** Insert summary to `signup_summary` table

### Pipeline 2: Transaction Summary
- **Extract:** Transactions from last N minutes
- **Transform:** Aggregate by category and company
- **Load:** Insert summary to `transaction_summary` table

### Pipeline 3: Refund Validation
- **Extract:** Refund requests + transactions (48h window)
- **Transform:** Validate transaction ID, check duplicates
- **Load:** Valid refunds to `valid_refund`, invalid to CSV

---

## Database Schema

```sql
-- Core tables
users (user_id, user_email, user_name, source, is_prime, signup_time)
transaction (transaction_id, user_id, product_id, transaction_time, price)
refund_detail (ticket_id, user_name, transaction_id, transaction_amount, ticket_raise_time)

-- Summary tables
signup_summary (start_time, end_time, Email, Facebook, Instagram, LinkedIn, Organic, prime_from_*)
transaction_summary (start_time, end_time, Air Conditioner, Microwave, ..., sales_from_*)
valid_refund (ticket_id, transaction_id, user_id, price, ticket_raise_time)
```

---

## Configuration

Edit `config.yaml` or use environment variables:

```yaml
database:
  host: localhost
  port: 3306
  pool_size: 5

pipeline:
  user:
    interval_seconds: 30
    time_range_minutes: 5
  transaction:
    interval_seconds: 60
    time_range_minutes: 10
  refund:
    interval_seconds: 90
    time_range_minutes: 30

logging:
  level: INFO
  format: json
```

---

## Testing

```bash
# Run tests
pytest tests/ -v

# With coverage
pytest tests/ --cov=src --cov-report=html
```

---

## Production Checklist

- [ ] Update `.env` with production credentials
- [ ] Set `LOG_LEVEL=WARNING` for production
- [ ] Configure MySQL with proper user permissions
- [ ] Set up SSL/TLS for API
- [ ] Configure backup for MySQL data
- [ ] Set up monitoring/alerting
- [ ] Review and adjust pool sizes

---

## License

MIT License