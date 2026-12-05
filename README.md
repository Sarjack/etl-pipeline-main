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
│   │   ├── user_pipeline.py        # User signup metrics
│   │   ├── transaction_pipeline.py # Sales metrics
│   │   └── refund_pipeline.py      # Refund validation
│   ├── utils/                      # Utilities
│   │   ├── database.py             # Connection pooling
│   │   ├── logger.py               # Structured logging
│   │   └── retry.py                # Retry decorator
│   └── config/                     # Configuration
│       └── settings.py             # Environment config
├── data_generator/                 # Test data generators
├── analytics/                      # dbt project (DuckDB warehouse models + tests)
├── dagster_home/                   # Dagster instance config (run history is stored here)
├── dashboard/
│   └── index.html                  # Monitoring dashboard
├── dataset/
│   └── product_table.csv           # Product catalog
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

- For the demo: Docker (see Local Demo), nothing else
- For development: Python 3.12+, and Docker for the database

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
# The defaults use the Docker database (see step 3)
```

### 3. Database Setup

The database runs in Docker, also when you run the Python code directly:

```bash
docker compose up -d mysql   # MariaDB on localhost:3307; creates the source tables on first start
```

The defaults in `.env.example` point at it (port `3307`, user `root`, password `etl-demo`).

### 4. Run the Application

```bash
# Start API server
python main.py api

# Run specific pipeline
python main.py run user
python main.py run transaction
python main.py run refund
python main.py run all
python main.py run all --full-refresh   # reprocess all data
python main.py run user -t 60           # reprocess the last 60 minutes

# Generate test data
python main.py generate --users 100 --transactions 25 --refunds 10

# Load 90 days of history with planted patterns (see Local Demo)
python main.py demo-reset --yes

# Build the analytics warehouse (DuckDB + dbt, see Analytics Warehouse)
python main.py warehouse

# Train the refund risk model and score tickets (see Refund Risk Model)
python main.py refund-risk

# Ask questions in plain English (needs Ollama, see Ask Your Data)
python main.py ask "Which channel brings the most Prime members?"
```

### 5. Access the Application

| Service       | URL                          |
|---------------|------------------------------|
| API           | http://localhost:8000        |
| Dashboard     | http://localhost:8000/dashboard |
| Swagger Docs  | http://localhost:8000/docs   |
| ReDoc         | http://localhost:8000/redoc  |

---

## Local Demo

The whole demo runs in Docker, the same way on Windows, macOS and Linux. You need [Docker Desktop](https://www.docker.com/products/docker-desktop/) (or Docker Engine with Compose on Linux).

```bash
docker compose up -d --build   # first start: builds the image, loads 90 days of history (~2 min)
docker compose ps              # status of each service
docker compose logs -f api     # follow a service's log
docker compose down            # stop (data is kept)
docker compose down -v         # stop and delete all data (next start loads fresh history)
```

| Service | URL | What it is |
|---------|-----|------------|
| Dashboard | http://localhost:8000/dashboard | pipelines, refunds to review, "Ask your data" |
| API docs | http://localhost:8000/docs | |
| Dagster | http://localhost:3000 | schedules, asset graph, run history |
| MySQL | `localhost:3307`, user `root`, password `etl-demo` | MariaDB 11.4 (3307 so it does not clash with a local MySQL) |

What starts (`docker-compose.yml`, one image for all app services):

- **mysql**: the shop database. `website_dump.sql` creates the source tables on first start.
- **seed**: runs once. On an empty database it loads the demo history (`demo-reset`), runs the pipelines, builds the warehouse and trains the refund risk model, then exits. On later starts it sees the data and does nothing.
- **api**: the API and dashboard.
- **dagster**: schedules the pipelines and the warehouse build.

App data (warehouse, model, rejected refunds, Dagster history) lives in the `appdata` volume, and the database in the `mysql` volume. "Ask your data" uses Ollama installed on your machine, not in Docker (see Ask Your Data).

Commands run inside a container:

```bash
docker compose exec api python main.py demo-reset --yes                      # back to the known starting point
docker compose exec api python main.py generate --users 20 --transactions 10 --refunds 3
docker compose exec api python main.py run all
docker compose exec api python main.py ask "Which brand sold the most units?"
```

Ports and the password can be changed with `API_HOST_PORT`, `DAGSTER_HOST_PORT`, `MYSQL_HOST_PORT` and `DB_PASSWORD` (environment variables or a `.env` file next to `docker-compose.yml`).

**Running the Python code directly** (development): start only the database with `docker compose up -d mysql`, then run commands with your local Python, e.g. `python main.py demo-reset --yes` and `python main.py api` (Quick Start). Both ways use the same database. Stop the `api` and `dagster` containers first (`docker compose stop api dagster`) so the ports are free.

### Generated history

`backfill` writes about 90 days of shop history in a few seconds, from a fixed seed, so every reset gives the same data and patterns (totals vary by a few percent with the date, because the history ends at the current minute and weekends fall on different days; the planted patterns are the same). Patterns planted on purpose, for analytics and ML to find:

- **Growth:** signups grow from about 40 to 70 a day; purchases grow with the customer base
- **Weekly and daily rhythm:** more signups (x1.25) and purchases (x1.5) at weekends; evening peak
- **Channel quality:** Instagram brings the most signups but few Prime members; Email brings few signups but many Prime members
- **Promotion:** one week where Samsung is 15% cheaper and sells about 4x more
- **Tracking outage:** two days where Facebook signups have no source recorded (they show up as Organic)
- **Refund abuse:** about 2.5% of users refund most purchases, within hours, sometimes claiming more than they paid or filing duplicate tickets
- **Ticket noise:** some tickets are late (over 48 hours) or reference a mistyped transaction ID

`generated/backfill_manifest.json` records the exact dates, rates and the IDs of the refund abusers, so results can be checked against what was planted.

For live activity during a demo, add data and process it:

```bash
python main.py generate --users 20 --transactions 10 --refunds 3
python main.py run all
```

---

## Analytics Warehouse

The shop database is built for running the shop, not for analysis. `python main.py warehouse` copies it, along with the product catalogue and the refund decisions, into a [DuckDB](https://duckdb.org) file (`warehouse/analytics.duckdb`) and builds tested [dbt](https://www.getdbt.com) models on top.

```bash
python main.py warehouse          # load DuckDB + dbt build (models and tests)
python main.py warehouse --docs   # ...and generate the documentation site
python main.py warehouse-docs     # browse the docs and lineage graph at http://localhost:8080
```

`demo-reset` builds the warehouse too. The dbt project is in `analytics/`:

| Layer | Models | Purpose |
|-------|--------|---------|
| staging | `stg_users`, `stg_transactions`, `stg_products`, `stg_refund_tickets`, `stg_refund_decisions` | One cleaned, renamed view per source |
| intermediate | `int_transactions_enriched`, `int_refund_tickets_enriched` | Purchases and tickets joined with product, customer and decision |
| marts | `fct_daily_sales`, `fct_daily_signups`, `dim_customers` | Reporting tables |
| marts | `ml_refund_features` | One row per refund ticket: training table for a refund risk model |

`ml_refund_features` is point-in-time: customer history columns (`prior_*`) only count events before the ticket was raised, so a model never learns from information it would not have had when deciding.

The dbt tests (38) check keys, relationships and allowed values. Some are specific to this project:

- dbt's sales and signup totals match the pipeline's own `sales_metrics` and `signup_metrics` for every finished time bucket (two independent calculations must agree)
- every ticket the refund pipeline has processed has a decision
- `ml_refund_features` has no look-ahead (a customer's first ticket has no earlier tickets, prior counts never exceed lifetime totals)

To query the warehouse directly, open the file with the DuckDB CLI or Python while no dbt run is in progress (DuckDB allows one writer at a time):

```python
import duckdb
con = duckdb.connect("warehouse/analytics.duckdb", read_only=True)
con.sql("select * from marts.fct_daily_signups order by signup_date desc limit 10").show()
```

---

## Refund Risk Model

The refund pipeline's rule (48-hour window, no duplicates) cannot see abuse: a customer who refunds most purchases within hours, or claims more than they paid, gets approved. The refund risk model scores every refund ticket from 0 to 1 and says why.

```bash
python main.py refund-risk               # train, evaluate, score every ticket
python main.py refund-risk --no-retrain  # score with the saved model
```

`demo-reset` and Dagster's `warehouse_job` run it after the dbt build. Scores go to the MySQL table `refund_risk_score`. The dashboard's **Refunds to review** panel (API: `GET /refund-risk?days=7&limit=10`) lists the approved refunds the model rates riskiest, for example:

| Risk | Why |
|------|-----|
| 100% | claims 122% of the price paid; refund asked 1.4 h after purchase; 3 earlier refund requests on 3 purchases |

**How it works**

- **Features:** `marts.ml_refund_features` (see Analytics Warehouse), counted only up to the moment the ticket was raised. Features: time from purchase, claim vs price, repeat ticket, and customer history (purchases, earlier refund requests and their timing, inflated and duplicate claims, tenure, Prime). The rule's decision and the customer's identity are not features.
- **Model:** logistic regression (scikit-learn). Gradient boosting scored the same, and a linear model makes every score split into per-feature contributions, which become the reasons.
- **Labels:** a real shop learns which refunds were abuse later, from investigations and chargebacks. Here, the backfill manifest's list of planted refund abusers stands in: a ticket is labelled abusive if its customer is one of them. Without a manifest, the last saved model is reused.
- **Evaluation**, on tickets the model did not train on:

| Test | Model | Current rule |
|------|-------|--------------|
| Newest 25% of tickets (train on older) | AUC 0.99, precision 94%, recall 87% | precision 69%, recall 21% |
| 25% of customers held out entirely | AUC 0.98, recall 92% | |

Of the 42 abusive tickets in the newer set that the rule approved, the model flags 35. Risk levels: high from 0.7, medium from 0.4.

**Caveat:** these numbers come from synthetic data with patterns planted on purpose (abusers refund within 6 hours, normal customers after 1 to 44), so they are far better than a real shop would see. The method (point-in-time features, time-based and unseen-customer evaluation, comparison with the rule) is what carries over. The model, its coefficients and the evaluation are saved in `warehouse/models/` (`refund_risk.json` is readable).

---

## Ask Your Data (local LLM)

The dashboard's **Ask your data** box answers questions in plain English, such as "Which signup channel has the highest share of Prime members?". A small LLM running on your own machine writes the SQL; the app checks and runs it, and shows the answer together with the SQL so it can be verified. Nothing leaves the machine.

**Setup (once):**

Install Ollama from https://ollama.com/download (Windows: `winget install --id Ollama.Ollama -e`, macOS: `brew install ollama`, Linux: the install script on that page). It runs as a background service on port 11434. Then:

```bash
ollama pull qwen2.5-coder:3b   # ~2 GB; fits a 4 GB GPU, also runs on CPU (slower)
```

Ollama runs on your machine rather than in Docker, so it can use your GPU (Docker cannot use a Mac's GPU, and needs extra setup for NVIDIA). The containers reach it at `host.docker.internal:11434`. On Linux, make Ollama listen beyond localhost so containers can reach it: set `OLLAMA_HOST=0.0.0.0` for the Ollama service.

The API loads the model in the background when it starts, so the first question is fast. Without Ollama the box says how to start it, and the rest of the demo works.

```bash
python main.py ask "On which day were the most Samsung units sold?"
python main.py ask-eval     # score the model on questions with known answers
```

API: `POST /ask` with `{"question": "..."}`, and `GET /ask/status`. Change the model with `OLLAMA_MODEL` in `.env`.

**How it works**

1. The prompt describes the four marts: columns, types, the descriptions from the dbt docs, and the values of short text columns (channels, categories, decisions).
2. The model replies with one SQL query.
3. Guardrails check it before it runs:
   - exactly one statement, and a `SELECT`;
   - every table it reads must be a mart. DuckDB resolves views to their tables, so a staging view over raw data is caught too. The marts hold no names or emails;
   - it runs on a read-only connection with file and network access switched off, returns at most 200 rows and is cancelled after 10 seconds.
4. If the SQL fails a check or errors, the error goes back to the model for one more try.

**How good is it?** `ask-eval` asks 15 questions with hand-written reference queries, most about the patterns planted in the demo data. An answer passes when it has the right rows and values. With `qwen2.5-coder:3b` on a GTX 1650: **14 of 15 correct, about 1.4 seconds per question** (the first question after a restart loads the model, a few seconds more).

The miss is typical of small models: asked for the average revenue per day, it averaged the rows of `fct_daily_sales`, which has one row per day and brand, instead of daily totals. Answers come with their SQL for exactly this reason. The prompt carries one general rule about this, but it was not tuned until every test passed, since that would only teach it the test.

---

## Orchestration (Dagster)

[Dagster](https://dagster.io) runs the pipelines and the warehouse build on a schedule and keeps a history of every run.

In Docker it is the `dagster` service: http://localhost:3000. To run it with your local Python instead (stop the container first), from the project folder:

```bash
export DAGSTER_HOME="$PWD/dagster_home"     # Windows PowerShell: $env:DAGSTER_HOME = "$PWD\dagster_home"
dagster dev -m src.orchestration.definitions
```

Everything is one graph of assets, from the shop's MySQL tables to the dbt marts:

```
shop tables ──> pipelines (signup_metrics, sales_metrics, refund_decisions)
     │                │
     └────────────────┴──> raw tables in DuckDB ──> dbt staging ──> intermediate ──> marts
```

| Job | Runs | Schedule |
|-----|------|----------|
| `pipelines_job` | The three ETL pipelines, incrementally | Every 5 minutes |
| `warehouse_job` | DuckDB load, dbt build and tests, then retrain and score the refund risk model | :02 and :32 past each hour |
| `refresh_all_job` | Both, in dependency order | On demand ("Materialize all" in the UI) |

- Each pipeline run records its records processed, time window and watermark on the asset.
- The dbt tests appear as checks on the models they test, so a failed reconciliation shows on the asset that failed.
- Run history and schedule state are stored in `dagster_home/`, so they survive restarts. `dagster_home/dagster.yaml` allows only one run at a time per tag: runs that write to DuckDB (`duckdb=writer`) and runs of the pipelines (`etl=pipelines`) wait in the queue rather than overlap.
- Schedules start switched on. Turn them off in the UI (Automation) to drive everything by hand.

The dashboard's "Run" buttons and `python main.py run` still work alongside Dagster: runs are idempotent, so running the same pipeline twice does no harm.

---

## Docker Deployment

`docker-compose.yml` runs the full stack: MySQL (MariaDB), the API and dashboard, Dagster, and a one-off seed job. See Local Demo for the commands. It is set up for local demos (default password, `dagster dev`); for a real deployment, set `DB_PASSWORD`, put the API behind a proxy and run Dagster's webserver and daemon as separate services.

---

## Environment Variables

| Variable      | Default     | Description         |
|---------------|-------------|---------------------|
| `DB_HOST`     | `localhost` | MySQL host          |
| `DB_PORT`     | `3307`      | MySQL port          |
| `DB_USER`     | `root`      | MySQL user          |
| `DB_PASSWORD` | `etl-demo`  | MySQL password      |
| `DB_NAME`     | `website`   | Database name       |
| `API_HOST`    | `0.0.0.0`   | API host            |
| `API_PORT`    | `8000`      | API port            |
| `LOG_LEVEL`   | `INFO`      | Logging level       |
| `PIPELINE_BUCKET_MINUTES` | `15` | Time bucket size for metrics |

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
# Run all pipelines (continues from the last run)
curl -X POST http://localhost:8000/run-pipeline \
  -H "Content-Type: application/json" \
  -d '{"pipeline": "all"}'

# Reprocess everything
curl -X POST http://localhost:8000/run-pipeline \
  -H "Content-Type: application/json" \
  -d '{"pipeline": "all", "full_refresh": true}'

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

### How runs work
Runs are incremental: each pipeline stores how far it has processed in the `pipeline_watermark` table, and the next run continues from there. The first run processes all existing data. Loads overwrite (upsert) instead of inserting duplicates, so re-running is always safe.

- Reprocess everything: `python main.py run all --full-refresh` or `{"full_refresh": true}`
- Reprocess the last N minutes: `python main.py run all -t 60` or `{"time_range_minutes": 60}`

### Pipeline 1: User Signup Metrics
- **Extract:** Users who signed up since the last run
- **Transform:** Count signups and Prime signups per time bucket (15 minutes by default, set with `PIPELINE_BUCKET_MINUTES`) and source; a missing source counts as Organic
- **Load:** Upsert one row per (bucket, source) into `signup_metrics`

### Pipeline 2: Sales Metrics
- **Extract:** Transactions since the last run
- **Transform:** Units sold and revenue per time bucket, by category and by brand (first word of the product name); products missing from the catalogue count as Unknown
- **Load:** Upsert one row per (bucket, category or brand) into `sales_metrics`, so a new brand is just a new row

### Pipeline 3: Refund Validation
- **Extract:** Refund tickets raised since the last run, and the transactions they refer to
- **Transform:** Reject a ticket if its transaction does not exist or the ticket was raised more than 48 hours after the purchase, if the transaction was already refunded, or if another ticket in the same run claims it; tickets decided by an earlier run are skipped
- **Load:** Accepted refunds to `valid_refund` (unique per ticket and per transaction), rejected ones appended to `invalid_refund_request/invalid_refund_data.csv`

---

## Database Schema

```sql
-- Core tables
users (user_id, user_email, user_name, source, is_prime, signup_time)
transaction (transaction_id, user_id, product_id, transaction_time, price)
refund_detail (ticket_id, user_name, transaction_id, transaction_amount, ticket_raise_time)

-- Pipeline tables (created automatically on first run, see src/pipeline/state.py)
signup_metrics (bucket_start, bucket_end, source, signups, prime_signups)
sales_metrics (bucket_start, bucket_end, dimension, dimension_value, units, revenue)
valid_refund (ticket_id, transaction_id, user_id, price, ticket_raise_time)
pipeline_watermark (pipeline_name, last_processed_at)
```

---

## Configuration

All settings come from environment variables or a `.env` file in the project folder (see `.env.example` and Environment Variables). The pipeline schedule and bucket size are in `src/config/settings.py`.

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