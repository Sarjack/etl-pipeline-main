ETL Pipeline - E-commerce Data Processing

Production-ready ETL pipeline for processing e-commerce data with FastAPI backend, structured logging, and Docker deployment.



Features

3 ETL Pipelines: User Signup, Transaction, Refund Validation

FastAPI Backend: RESTful API with /run-pipeline, /status, /metrics endpoints

Connection Pooling: Efficient MySQL database connections

Retry Mechanism: Resilient operations with exponential backoff

Structured Logging: JSON-formatted logs for production

Parallel Processing: ThreadPoolExecutor for concurrent pipeline execution

Docker Ready: Complete containerization with docker-compose

Dashboard: Real-time monitoring UI

Project Structure

etlpipeline-main/

|-- src/

|   |-- api/                 # FastAPI application

|   |   |-- main.py          # API endpoints

|   |   |-- schemas.py       # Pydantic models

|   |   |-- pipeline\_manager.py  # Pipeline orchestration

|   |-- pipeline/            # ETL pipelines

|   |   |-- base.py          # Abstract base pipeline

|   |   |-- user\_pipeline.py     # User signup summary

|   |   |-- transaction\_pipeline.py  # Transaction summary

|   |   |-- refund\_pipeline.py    # Refund validation

|   |-- utils/               # Utilities

|   |   |-- database.py      # Connection pooling

|   |   |-- logger.py        # Structured logging

|   |   |-- retry.py         # Retry decorator

|   |-- config/              # Configuration

|   |   |-- settings.py      # Environment config

|   |-- data\_generator/      # Test data generators

|-- dashboard/

|   |-- index.html           # Monitoring dashboard

|-- dataset/

|   |-- product\_table.csv    # Product catalog

|-- config.yaml              # YAML configuration

|-- .env.example             # Environment template

|-- requirements.txt         # Python dependencies

|-- Dockerfile               # Container definition

|-- docker-compose.yml       # Multi-container setup

|-- main.py                  # CLI entry point

|-- website\_dump.sql         # Database schema

Quick Start

1\. Prerequisites

Python 3.11+

MySQL 8.0+

Docker (optional)

2\. Local Setup

\# Clone and setup

cd etlpipeline-main



\# Create virtual environment

python -m venv venv

source venv/bin/activate  # Linux/Mac

\# venv\\Scripts\\activate  # Windows



\# Install dependencies

pip install -r requirements.txt



\# Copy environment file

cp .env.example .env

\# Edit .env with your database credentials

3\. Database Setup

\# Create database and import schema

mysql -u root -p -e "CREATE DATABASE IF NOT EXISTS website;"

mysql -u root -p website < website\_dump.sql

4\. Run the Application

\# Start API server

python main.py api



\# Or run specific pipeline

python main.py run user

python main.py run transaction

python main.py run refund

python main.py run all



\# Generate test data

python main.py generate --users 100 --transactions 25 --refunds 10

5\. Access the Application

API: http://localhost:8000

Dashboard: http://localhost:8000/dashboard

Swagger Docs: http://localhost:8000/docs

ReDoc: http://localhost:8000/redoc

Docker Deployment

Build and Run

\# Build and start all services

docker-compose up -d --build



\# View logs

docker-compose logs -f etl-api



\# Stop services

docker-compose down

Environment Variables

Variable	Default	Description

DB\_HOST	localhost	MySQL host

DB\_PORT	3306	MySQL port

DB\_USER	root	MySQL user

DB\_PASSWORD	-	MySQL password

DB\_NAME	website	Database name

API\_HOST	0.0.0.0	API host

API\_PORT	8000	API port

LOG\_LEVEL	INFO	Logging level

API Endpoints

Method	Endpoint	Description

GET	/	API info

GET	/health	Health check

POST	/run-pipeline	Execute pipeline(s)

GET	/status	Pipeline status

GET	/metrics	Execution metrics

GET	/pipeline/{name}/history	Pipeline history

GET	/dashboard	Monitoring UI

Example API Calls

\# Run all pipelines

curl -X POST http://localhost:8000/run-pipeline \\

&#x20; -H "Content-Type: application/json" \\

&#x20; -d '{"pipeline": "all", "time\_range\_minutes": 5}'



\# Run specific pipeline

curl -X POST http://localhost:8000/run-pipeline \\

&#x20; -H "Content-Type: application/json" \\

&#x20; -d '{"pipeline": "user"}'



\# Get status

curl http://localhost:8000/status



\# Get metrics

curl http://localhost:8000/metrics

ETL Pipelines

Pipeline 1: User Signup Summary

Extract: Users from last N minutes

Transform: Aggregate by source (Email, Facebook, Instagram, LinkedIn, Organic)

Load: Insert summary to signup\_summary table

Pipeline 2: Transaction Summary

Extract: Transactions from last N minutes

Transform: Aggregate by category and company

Load: Insert summary to transaction\_summary table

Pipeline 3: Refund Validation

Extract: Refund requests + transactions (48h window)

Transform: Validate transaction ID, check duplicates

Load: Valid refunds to valid\_refund, invalid to CSV

Database Schema

\-- Core tables

users (user\_id, user\_email, user\_name, source, is\_prime, signup\_time)

transaction (transaction\_id, user\_id, product\_id, transaction\_time, price)

refund\_detail (ticket\_id, user\_name, transaction\_id, transaction\_amount, ticket\_raise\_time)



\-- Summary tables

signup\_summary (start\_time, end\_time, Email, Facebook, Instagram, LinkedIn, Organic, prime\_from\_\*)

transaction\_summary (start\_time, end\_time, Air Conditioner, Microwave, ..., sales\_from\_\*)

valid\_refund (ticket\_id, transaction\_id, user\_id, price, ticket\_raise\_time)

Configuration

Edit config.yaml or use environment variables:



database:

&#x20; host: localhost

&#x20; port: 3306

&#x20; pool\_size: 5



pipeline:

&#x20; user:

&#x20;   interval\_seconds: 30

&#x20;   time\_range\_minutes: 5

&#x20; transaction:

&#x20;   interval\_seconds: 60

&#x20;   time\_range\_minutes: 10

&#x20; refund:

&#x20;   interval\_seconds: 90

&#x20;   time\_range\_minutes: 30



logging:

&#x20; level: INFO

&#x20; format: json

Testing

\# Run tests

pytest tests/ -v



\# With coverage

pytest tests/ --cov=src --cov-report=html

Production Checklist

&#x20;Update .env with production credentials

&#x20;Set LOG\_LEVEL=WARNING for production

&#x20;Configure MySQL with proper user permissions

&#x20;Set up SSL/TLS for API

&#x20;Configure backup for MySQL data

&#x20;Set up monitoring/alerting

&#x20;Review and adjust pool sizes

License

MIT License

