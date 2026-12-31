set dotenv-load

export AIRFLOW_HOME := justfile_directory() / ".airflow"
export AIRFLOW__CORE__DAGS_FOLDER := justfile_directory() / "dags"
export AIRFLOW__CORE__LOAD_EXAMPLES := "False"
export AIRFLOW__CORE__EXECUTOR := "LocalExecutor"
export AIRFLOW__API__PORT := env("AIRFLOW_API_PORT", "27080")
export AIRFLOW__CORE__EXECUTION_API_SERVER_URL := "http://localhost:" + env("AIRFLOW_API_PORT", "27080") + "/execution/"

pg := env("POSTGRES_USER", "") + ":" + env("POSTGRES_PASSWORD", "") + "@127.0.0.1:" + env("POSTGRES_PORT", "27432")
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN := "postgresql+psycopg2://" + pg + "/airflow"
export AIRFLOW_CONN_SOURCE_PG := "postgresql://" + pg + "/source"
export AIRFLOW_CONN_TARGET_PG := "postgresql://" + pg + "/target"
export AIRFLOW_CONN_AIRFLOW_DB := "postgresql://" + pg + "/airflow"

export S3_ENDPOINT_URL := "http://127.0.0.1:" + env("S3_PORT", "27900")
export AIRFLOW_CONN_LOCAL_S3 := '{"conn_type": "aws", "login": "' + env("S3_ACCESS_KEY", "") + '", "password": "' + env("S3_SECRET_KEY", "") + '", "extra": {"endpoint_url": "' + S3_ENDPOINT_URL + '", "region_name": "us-east-1"}}'
export AIRFLOW_CONN_DEMO_API := "http://127.0.0.1:" + env("DEMO_API_PORT", "27910")

# Forked task processes crash on macOS without these.
export no_proxy := "*"
export OBJC_DISABLE_INITIALIZE_FORK_SAFETY := "YES"

default:
    @just --list

# Install the locked environment
sync:
    uv sync --locked

# Start the local services and prepare the Airflow database
up: sync
    docker compose up -d --wait
    uv run airflow db migrate

# Stop the local services and delete their data
down:
    docker compose down -v

lint:
    uv run ruff check .
    uv run ruff format --check .

# Unit tests, no services needed
test: sync
    uv run pytest tests/unit

# One real Dag run per transfer, checked against the target
e2e: up
    uv run pytest tests/e2e

# Fill the source database
seed rows="10000":
    uv run python scripts/seed.py {{ rows }}

# Start Airflow locally (scheduler, API server, Dag processor)
airflow: up
    uv run airflow standalone

# Seed demo data and start Airflow (Browse → Ingestion at http://localhost:27080)
demo rows="10000": up
    uv run python scripts/seed.py {{ rows }}
    @echo "Open http://localhost:$AIRFLOW__API__PORT as admin; password is in .airflow/simple_auth_manager_passwords.json.generated"
    @echo "Then Browse → Ingestion. Trigger a Dag after the scheduler picks it up."
    uv run airflow standalone

# Overhead benchmark: stock vs wrapped operators, stats off and on. Quiet the machine first.
bench *args: up
    uv run python scripts/bench.py run {{ args }}
