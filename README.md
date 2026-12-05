# E-commerce Data Platform

[![CI](https://github.com/Sarjack/etl-pipeline-main/actions/workflows/ci.yml/badge.svg)](https://github.com/Sarjack/etl-pipeline-main/actions/workflows/ci.yml)

A small but complete data platform for an online shop, from raw tables to answers:

- **Incremental ETL pipelines** turn the shop's MySQL tables into signup, sales and refund metrics.
- **An analytics warehouse** (DuckDB + dbt) with tested models.
- **Dagster** schedules everything and keeps the run history.
- **A refund risk model** catches refund abuse the business rule lets through, and says why.
- **"Ask your data"**: questions in plain English, answered by a local LLM that writes SQL behind guardrails.
- **A dashboard and an API** (FastAPI) on top.

Everything runs locally in Docker, on Windows, macOS or Linux.

```
shop database ──> ETL pipelines ──> metrics ──┐
  (MySQL)                                     ├──> DuckDB + dbt ──> refund risk model ──> dashboard + API
     └────────────────────────────────────────┘    (tested marts)    "Ask your data" (LLM)

                    all scheduled and tracked by Dagster
```

**Contents:** [Run the demo](#run-the-demo) · [Demo tour](#demo-tour) · [How it works](#how-it-works) · [Development](#development) · [Reference](#reference)

---

## Run the demo

You need [Docker Desktop](https://www.docker.com/products/docker-desktop/) (on Linux, Docker Engine with Compose). For "Ask your data" you also need Ollama; see [below](#ask-your-data-local-llm). Everything else works without it.

```bash
git clone https://github.com/Sarjack/etl-pipeline-main.git
cd etl-pipeline-main/etl-pipeline-main      # the project folder; run all commands from here

docker compose up -d --build   # first start: builds the image, loads 90 days of history (a few minutes)
docker compose ps              # wait until api, dagster and mysql are "healthy"
```

| Open | What it is |
|------|------------|
| http://localhost:8000/dashboard | Dashboard: pipelines, refunds to review, "Ask your data" |
| http://localhost:3000 | Dagster: asset graph, schedules, run history |
| http://localhost:8000/docs | API, can be tried from the browser |
| `localhost:3307`, user `root`, password `etl-demo` | The shop database (MariaDB), for any SQL client |

```bash
docker compose exec api python main.py demo-reset --yes   # back to the clean 90-day starting point
docker compose logs -f api                                # follow a service's log
docker compose down                                       # stop (data is kept)
docker compose down -v                                    # stop and delete all data
```

To change the ports or the password, set `API_HOST_PORT`, `DAGSTER_HOST_PORT`, `MYSQL_HOST_PORT` or `DB_PASSWORD` in a `.env` file in the project folder. Times are stored as local times and containers cannot detect your time zone, so also set `DEMO_TZ` there, e.g. `DEMO_TZ=Europe/Berlin` (default UTC).

**What starts** (`docker-compose.yml`, one image for all app services):

| Service | Role |
|---------|------|
| `mysql` | The shop database. `website_dump.sql` creates its tables on first start |
| `seed` | Runs once on an empty database: loads the demo history, runs the pipelines, builds the warehouse, trains the refund model, then exits. Does nothing on later starts |
| `api` | API and dashboard |
| `dagster` | Runs the pipelines every 5 minutes and the warehouse build twice an hour |

The database is kept in the `mysql` volume; the warehouse, model, rejected refunds and Dagster history in the `appdata` volume.

## Demo tour

About five minutes, in this order:

1. **Dashboard** (http://localhost:8000/dashboard): pipeline runs and metrics over the 90-day history. **Refunds to review** lists refunds the 48-hour rule approved but the model rates risky, each with its reasons, e.g. *"claims 118% of the price paid; 3 earlier refund requests on 3 purchases"*.
2. **Live data:** add some activity and process it, then refresh the dashboard. (Dagster also runs the pipelines every 5 minutes on its own.)
   ```bash
   docker compose exec api python main.py generate --users 20 --transactions 10 --refunds 3
   docker compose exec api python main.py run all
   ```
3. **Ask your data:** click a suggested question or type one, e.g. *"Which signup channel has the highest share of Prime members?"*. The answer comes with the SQL that produced it.
4. **Dagster** (http://localhost:3000): **Assets → View lineage** shows the whole flow as one graph. **Jobs → `refresh_all_job` → Materialize all** runs everything end to end (about 40 s); the run shows each step, its logs and the dbt tests passing.

---

## How it works

### Demo data

`demo-reset` empties the shop and writes about 90 days of history in seconds, from a fixed seed, so every reset gives the same patterns. Totals vary by a few percent with the date, because the history ends at the current minute and weekends fall on different days. Patterns planted on purpose, for the analytics and the model to find:

- **Growth:** signups grow from about 40 to 70 a day; purchases grow with the customer base
- **Weekly and daily rhythm:** more signups (×1.25) and purchases (×1.5) at weekends; evening peak
- **Channel quality:** Instagram brings the most signups but few Prime members; Email brings few signups but many Prime members
- **Promotion:** one week where Samsung is 15% cheaper and sells about 4× more
- **Tracking outage:** two days where Facebook signups have no source recorded (they show up as Organic)
- **Refund abuse:** about 2.5% of users refund most purchases, within hours, sometimes claiming more than they paid or filing duplicate tickets
- **Ticket noise:** some tickets are late (over 48 hours) or reference a mistyped transaction ID

`generated/backfill_manifest.json` records the exact dates, rates and refund abusers, so results can be checked against what was planted.

### ETL pipelines

Three pipelines read the shop's tables and write metrics tables to the same database:

| Pipeline | Reads | Writes |
|----------|-------|--------|
| User signups | `users` | `signup_metrics`: signups and Prime signups per 15-minute bucket and source (missing source counts as Organic) |
| Sales | `transaction` + product catalogue | `sales_metrics`: units and revenue per bucket, by category and by brand (unknown products count as Unknown) |
| Refund validation | `refund_detail` + `transaction` | `valid_refund` for accepted tickets; rejected ones go to `invalid_refund_request/invalid_refund_data.csv`. A ticket is rejected if its transaction does not exist, it was raised more than 48 hours after the purchase, or the transaction was already refunded |

Runs are **incremental**: each pipeline stores how far it got in `pipeline_watermark` and continues from there. Loads are **upserts**, so running a pipeline twice does no harm.

```bash
python main.py run all                  # continue from the last run
python main.py run all --full-refresh   # reprocess everything
python main.py run user -t 60           # reprocess the last 60 minutes (user, transaction, refund or all)
```

### Analytics warehouse (DuckDB + dbt)

The shop database is built for running the shop, not for analysis. The warehouse build copies the shop tables, the metrics, the product catalogue and the refund decisions into a [DuckDB](https://duckdb.org) file, then builds [dbt](https://www.getdbt.com) models on top (project in `analytics/`):

| Layer | Models | Purpose |
|-------|--------|---------|
| staging | `stg_users`, `stg_transactions`, `stg_products`, `stg_refund_tickets`, `stg_refund_decisions` | One cleaned view per source |
| intermediate | `int_transactions_enriched`, `int_refund_tickets_enriched` | Purchases and tickets joined with product, customer and decision |
| marts | `fct_daily_sales`, `fct_daily_signups`, `dim_customers` | Reporting tables |
| marts | `ml_refund_features` | One row per refund ticket: the refund model's training table |

38 dbt tests check keys, relationships and allowed values, plus checks specific to this project:

- dbt's sales and signup totals match the pipelines' own metrics for every finished time bucket (two independent calculations must agree)
- every ticket the refund pipeline processed has a decision
- `ml_refund_features` is point-in-time: customer history columns only count events before the ticket was raised, so the model never learns from the future

```bash
python main.py warehouse          # load DuckDB, build the models and run the tests
python main.py warehouse --docs   # ...and generate the dbt docs site
python main.py warehouse-docs     # browse the docs and lineage graph at http://localhost:8080
```

### Orchestration (Dagster)

[Dagster](https://dagster.io) sees everything as one graph of assets, from the shop's tables to the dbt models and the refund model, and runs it on a schedule:

| Job | Runs | Schedule |
|-----|------|----------|
| `pipelines_job` | The three ETL pipelines | Every 5 minutes |
| `warehouse_job` | DuckDB load, dbt build and tests, refund model training and scoring | :02 and :32 past each hour |
| `refresh_all_job` | Both, in order | On demand |

- Each pipeline run records its records processed, time window and watermark on the asset.
- dbt tests show up as checks on the models they test, so a failed check is visible on the failing asset.
- Runs that write to DuckDB, and runs of the pipelines, never overlap: they wait in a queue (`dagster_home/dagster.yaml`).
- Schedules start switched on; turn them off under **Automation** to drive everything by hand.

### Refund risk model

The refund rule (48-hour window, no duplicates) cannot see abuse: a customer who refunds most purchases within hours, or claims more than they paid, gets approved. The model scores every ticket from 0 to 1 and explains the score.

- **Features** (from `ml_refund_features`, counted up to the moment the ticket was raised): time from purchase, claim vs price, repeat ticket, and the customer's history: purchases, earlier refunds and their timing, inflated and duplicate claims, tenure, Prime. The rule's decision and the customer's identity are not features.
- **Model:** logistic regression (scikit-learn). Gradient boosting scored the same; a linear model splits every score into per-feature contributions, which become the reasons.
- **Labels:** a real shop learns which refunds were abuse later, from investigations and chargebacks. Here the planted abusers from the backfill manifest stand in.
- **Results** on tickets it did not train on (exact numbers vary a little with the date):

| Test | Model | The current rule |
|------|-------|------------------|
| Newest 25% of tickets, trained on older ones | AUC 0.99, precision ~93%, recall ~88% | precision ~65%, recall ~20% |
| 25% of customers held out entirely | AUC 0.99, recall ~92% | |

Risk levels: high from 0.7, medium from 0.4. Scores go to the MySQL table `refund_risk_score` and the dashboard; the model, its coefficients and its evaluation are saved in `warehouse/models/` (`refund_risk.json` is readable).

**Caveat:** the data is synthetic with patterns planted on purpose, so these numbers are far better than a real shop would see. The method carries over: point-in-time features, evaluation on newer tickets and unseen customers, comparison with the rule.

```bash
python main.py refund-risk               # train, evaluate, score every ticket
python main.py refund-risk --no-retrain  # score with the saved model
```

### Ask your data (local LLM)

A small LLM running on your own machine turns a question into SQL; the app checks and runs it, and shows the answer with the SQL so it can be verified. Nothing leaves the machine.

**Setup (once):** install [Ollama](https://ollama.com/download) (Windows: `winget install --id Ollama.Ollama -e`, macOS: `brew install ollama`, Linux: the install script on that page). It runs as a background service. Then:

```bash
ollama pull qwen2.5-coder:3b   # ~2 GB; fits a 4 GB GPU, also runs on CPU (slower)
```

Ollama runs on your machine rather than in Docker so it can use your GPU; the containers reach it at `host.docker.internal:11434`. On Linux, set `OLLAMA_HOST=0.0.0.0` for the Ollama service so containers can reach it. The API loads the model when it starts, so the first question is fast.

**How it works:**

1. The prompt describes the four marts: columns, types, descriptions from the dbt docs, and the values of short text columns.
2. The model replies with one SQL query.
3. Guardrails check it before it runs: exactly one `SELECT`; every table it reads, including the tables behind views, must be a mart (the marts hold no names or emails); read-only connection with file and network access off; at most 200 rows; cancelled after 10 seconds.
4. If the SQL fails a check or errors, the error goes back to the model for one more try.

**How good is it?** `python main.py ask-eval` asks 15 questions with known answers. With `qwen2.5-coder:3b` on a GTX 1650: **14 of 15 correct, about 1.4 seconds per question.** The miss is typical of small models: asked for average revenue per day, it averaged rows of a table with one row per day *and brand*. That is why every answer shows its SQL. The prompt was not tuned until every test passed, since that would only teach it the test.

```bash
python main.py ask "On which day were the most Samsung units sold?"
```

---

## Development

Run the Python code on your machine, with only the database in Docker. You need Python 3.12+ and Docker.

```bash
python -m venv venv
source venv/bin/activate          # Windows: venv\Scripts\activate
pip install -r requirements.txt
cp .env.example .env              # the defaults point at the Docker database

docker compose up -d mysql        # only the database (localhost:3307)
python main.py demo-reset --yes   # load the demo history
python main.py api                # API and dashboard on http://localhost:8000
```

If the full Docker stack is running, stop its app containers first so the ports are free: `docker compose stop api dagster`. Both ways use the same database.

Dagster with your local Python:

```bash
export DAGSTER_HOME="$PWD/dagster_home"   # Windows PowerShell: $env:DAGSTER_HOME = "$PWD\dagster_home"
dagster dev -m src.orchestration.definitions
```

### Tests and CI

```bash
pip install -r requirements-dev.txt
ruff check .                     # lint (real errors only, see ruff.toml)
pytest tests/                    # 78 tests, no database needed; includes a dbt build with all data tests
python scripts/smoke_test.py     # against the running Docker stack: API, dashboard, model, a full Dagster run
```

GitHub Actions (`.github/workflows/ci.yml`) runs all three on every pull request and push to `main`: lint and tests in one job; in the other, it builds the image, starts the whole stack with `docker compose up` exactly as above, and runs the smoke test.

---

## Reference

### Commands

All commands are `python main.py <command>`; in Docker, prefix them with `docker compose exec api`.

| Command | What it does |
|---------|--------------|
| `api` | Start the API and dashboard |
| `run {user,transaction,refund,all}` | Run pipelines (`--full-refresh`, `-t MINUTES`) |
| `generate` | Add random shop activity (`--users`, `--transactions`, `--refunds`) |
| `demo-reset --yes` | Empty everything, load the 90-day history, run the pipelines, build the warehouse, train the model (`--days`, `--seed`, `--if-empty`) |
| `backfill` | Only write the history (tables must be empty) |
| `reset --yes` | Empty all shop and pipeline tables |
| `warehouse` | Load DuckDB and build the dbt models (`--skip-dbt`, `--docs`) |
| `warehouse-docs` | Serve the dbt docs site (`--port`, default 8080) |
| `refund-risk` | Train the refund model and score tickets (`--no-retrain`) |
| `ask "..."` | Ask a question in plain English |
| `ask-eval` | Score the LLM on questions with known answers |

### API

Interactive docs at http://localhost:8000/docs.

| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/health` | Health check, including the database |
| POST | `/run-pipeline` | Run pipelines: `{"pipeline": "all"}`, optional `full_refresh`, `time_range_minutes` |
| GET | `/status` | Status of each pipeline |
| GET | `/metrics` | Run counts and records processed |
| GET | `/pipeline/{name}/history` | Recent runs of one pipeline |
| GET | `/refund-risk?days=7&limit=10` | Approved refunds the model rates riskiest |
| POST | `/ask` | `{"question": "..."}`: answer, SQL and rows |
| GET | `/ask/status` | Whether Ollama and the model are available |
| GET | `/dashboard` | The dashboard |

### Settings

Environment variables, or a `.env` file in the project folder (see `.env.example`). Docker Compose sets the database and Ollama ones itself.

| Variable | Default | Description |
|----------|---------|-------------|
| `DB_HOST`, `DB_PORT` | `localhost`, `3307` | Shop database (the Docker one by default) |
| `DB_USER`, `DB_PASSWORD`, `DB_NAME` | `root`, `etl-demo`, `website` | |
| `API_HOST`, `API_PORT` | `0.0.0.0`, `8000` | API server |
| `PIPELINE_BUCKET_MINUTES` | `15` | Time bucket size for the metrics |
| `WAREHOUSE_PATH` | `warehouse/analytics.duckdb` | DuckDB file |
| `DATA_DIR` | project folder | Where the app writes its files (warehouse, model, rejected refunds) |
| `OLLAMA_URL`, `OLLAMA_MODEL` | `http://127.0.0.1:11434`, `qwen2.5-coder:3b` | Local LLM |
| `LOG_LEVEL`, `LOG_FORMAT` | `INFO`, `json` | Logging |

### Database tables

```sql
-- Shop (source) tables, created by website_dump.sql
users (user_id, user_email, user_name, source, is_prime, signup_time)
transaction (transaction_id, user_id, product_id, transaction_time, price)
refund_detail (ticket_id, user_name, transaction_id, transaction_amount, ticket_raise_time)

-- Written by the app (created automatically, see src/pipeline/state.py)
signup_metrics (bucket_start, bucket_end, source, signups, prime_signups)
sales_metrics (bucket_start, bucket_end, dimension, dimension_value, units, revenue)
valid_refund (ticket_id, transaction_id, user_id, price, ticket_raise_time)
pipeline_watermark (pipeline_name, last_processed_at)
refund_risk_score (ticket_id, transaction_id, user_id, raised_at, claimed_amount, price,
                   risk_score, risk_level, reasons, rule_decision, model_version, scored_at)
```

### Project structure

```
etl-pipeline-main/
├── main.py                  # command line (see Commands)
├── src/
│   ├── pipeline/            # the three ETL pipelines and their tables
│   ├── data_generator/      # demo history, random activity, reset
│   ├── warehouse/           # DuckDB load and dbt runner
│   ├── ml/                  # refund risk model
│   ├── ai/                  # "Ask your data" and its evaluation
│   ├── orchestration/       # Dagster assets, jobs and schedules
│   ├── api/                 # FastAPI app
│   ├── config/              # settings from environment variables
│   └── utils/               # database pool, logging, retries
├── analytics/               # dbt project: models and tests
├── dashboard/index.html     # the dashboard
├── dagster_home/            # Dagster instance config
├── dataset/                 # product catalogue
├── tests/                   # pytest suite
├── scripts/smoke_test.py    # checks the running Docker stack
├── website_dump.sql         # shop database schema
├── Dockerfile
└── docker-compose.yml
```

---

## License

MIT License
