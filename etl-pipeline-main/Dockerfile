# One image for every service: the API and dashboard, Dagster, and one-off
# commands (python main.py ...). See docker-compose.yml.
FROM python:3.12-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    # Everything the app writes lives here (a volume in docker-compose.yml)
    DATA_DIR=/app/var \
    DAGSTER_HOME=/app/var/dagster

# Time zone data, so TZ (DEMO_TZ in docker-compose.yml) can be any zone name
RUN apt-get update && apt-get install -y --no-install-recommends tzdata \
    && rm -rf /var/lib/apt/lists/*

# Dependencies first, so code changes do not reinstall them
COPY requirements.txt .
RUN pip install -r requirements.txt

COPY . .

# Parse the dbt project once at build time (Dagster loads its manifest), and
# create the data folder owned by the app user so the volume inherits it
RUN useradd --create-home --shell /bin/bash appuser \
    && DUCKDB_PATH=/tmp/parse.duckdb python -c "from src.warehouse.dbt_runner import run_dbt; import sys; sys.exit(0 if run_dbt(['parse'], '/tmp/parse.duckdb') else 1)" \
    && rm -f /tmp/parse.duckdb \
    && mkdir -p /app/var/dagster \
    && cp dagster_home/dagster.yaml /app/var/dagster/dagster.yaml \
    && chown -R appuser:appuser /app

USER appuser

EXPOSE 8000 3000

# Health checks are per service in docker-compose.yml
CMD ["python", "main.py", "api"]
