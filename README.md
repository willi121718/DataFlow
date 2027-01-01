# DataFlow

[![DataFlow checks](https://github.com/willi121718/DataFlow/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/willi121718/DataFlow/actions/workflows/ci.yml?query=branch%3Amain+event%3Apush)

DataFlow is a local-first sales data processing platform. It ingests synthetic sales records from CSV, Excel, or an operator-configured REST source, validates each row, and turns a successful ETL run into analytics and downloadable reports.

Sales feeds can disagree about the same transaction, contain malformed fields, or arrive in different formats. DataFlow keeps source lineage and separates processed, duplicate, conflicting, and rejected records so an operator can reconcile each run.

![DataFlow dashboard overview with revenue, product quantities, and rankings for a synthetic dataset](docs/images/overview.png)

## Features

- CSV, XLSX, and configured REST ingestion with per-row validation and rejection details.
- Transactional ETL with canonical records, duplicate and conflict detection, and data quality metrics.
- Manual and scheduled jobs with persisted attempts, bounded retry, and restart recovery.
- Per-execution analytics and CSV and XLSX exports.
- A Streamlit interface for ingestion, quality, automation, and reports. It calls FastAPI through HTTPX.

## Architecture

```mermaid
flowchart LR
    UI[Streamlit dashboard] -->|HTTPX on loopback| API[FastAPI]
    Files[CSV and XLSX] --> Ingest[Ingestion service]
    REST[Configured REST source] --> Ingest
    API --> Ingest
    API --> ETL[ETL service]
    API --> Analytics[Analytics and exports]
    API --> Jobs[Automation service]
    Scheduler[APScheduler process] --> Jobs
    Jobs --> Ingest
    Jobs --> ETL
    Ingest --> DB[(PostgreSQL)]
    ETL --> DB
    Jobs --> DB
    DB --> Analytics
```

The stack uses Python 3.12, FastAPI, Uvicorn, PostgreSQL, SQLAlchemy, psycopg, Alembic, Pydantic, APScheduler, Streamlit, HTTPX, Pandas, and OpenPyXL. Tests use Pytest and unittest. Ruff checks lint and formatting, and coverage.py measures application lines.

| Path | Purpose |
| --- | --- |
| `dataflow/` | API, ingestion, ETL, automation, analytics, and database settings |
| `dashboard/` | Streamlit views and the loopback HTTP client |
| `migrations/` | Alembic revisions |
| `samples/` | Synthetic CSV, XLSX, and JSON sales datasets |
| `learning/mini_etl/` | [Standalone Python learning project](learning/mini_etl/README.md) |
| `tests/` | Unit and isolated PostgreSQL integration tests |
| `docs/images/` | Dashboard screenshots from the synthetic demo |
| `.github/workflows/ci.yml` | Linux verification with native PostgreSQL |

## Local setup on Windows

Install Python **3.12.10** x64 and PostgreSQL with the `psql` client. FastAPI defaults to port 8000, Streamlit to 8501, and the instructions use local PostgreSQL on 5432. The optional REST demo uses port 9000.

From the repository root, create a virtual environment and install the locked wheels. Run the commands with the interpreter directly in PowerShell.

```powershell
python --version
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install --only-binary=:all: --require-hashes -r requirements.lock
.\.venv\Scripts\python.exe -m pip check
if (-not (Test-Path -LiteralPath '.env')) { Copy-Item .env.example .env }
```

Copy `.env.example` when setting up a new checkout. Keep an existing `.env` if it already contains your local settings. The lock includes hashes for Windows x64 and Ubuntu 24.04 x64 on CPython 3.12. [pip hash-checking documentation](https://pip.pypa.io/en/stable/topics/secure-installs/)

### PostgreSQL

Use a dedicated database named `dataflow_dev` and a login role named `dataflow_app`. If both already exist and are reserved for DataFlow, use them as provisioned. For a fresh install, connect with your local PostgreSQL administrator account using `psql` or the installer?s SQL Shell. Run these commands in the PostgreSQL session.

```sql
CREATE ROLE dataflow_app LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS;
```

Set the role?s password at the hidden `psql` prompt.

```text
\password dataflow_app
```

```sql
CREATE DATABASE dataflow_dev OWNER dataflow_app;
REVOKE ALL ON DATABASE dataflow_dev FROM PUBLIC;
```

Keep the password in a user-only libpq passfile outside the repository. On Windows, the default location is `%APPDATA%\postgresql\pgpass.conf`. You can instead set `PGPASSFILE` in each terminal to the path of a dedicated passfile. Add a single entry for the DataFlow database and role. Replace the placeholder inside the passfile itself.

```text
127.0.0.1:5432:dataflow_dev:dataflow_app:<local password>
```

In a passfile, escape literal colons and backslashes in the password with a backslash. On Linux, restrict the passfile with `chmod 600`. [PostgreSQL passfile documentation](https://www.postgresql.org/docs/current/libpq-pgpass.html)

Set the following in the local `.env`. Process environment variables take precedence. Keep the URL password-free.

```dotenv
DATABASE_URL=postgresql+psycopg://dataflow_app@127.0.0.1:5432/dataflow_dev
```

### Database migrations

```powershell
.\.venv\Scripts\python.exe -m alembic upgrade head
.\.venv\Scripts\python.exe -m alembic current --check-heads
.\.venv\Scripts\python.exe -m alembic check
```

The revision chain is `wp02_0001`, `wp03_0001`, and `wp04_0001`. Use the PostgreSQL integration tests to verify downgrades in isolated schemas.

### FastAPI and Streamlit

Start FastAPI from the repository root.

```powershell
.\.venv\Scripts\python.exe -m uvicorn dataflow.main:create_app --factory --host 127.0.0.1 --port 8000
```

Open [Swagger UI](http://127.0.0.1:8000/docs) or [ReDoc](http://127.0.0.1:8000/redoc). `GET /health/live` checks the app, `GET /health/ready` checks database access, and `GET /api/v1/info` reports app metadata.

Start Streamlit from the repository root in another terminal.

```powershell
$env:DATAFLOW_DASHBOARD_BACKEND_URL = 'http://127.0.0.1:8000'
.\.venv\Scripts\python.exe -m streamlit run dashboard/app.py --server.address 127.0.0.1 --server.port 8501
```

Open [DataFlow on Streamlit](http://127.0.0.1:8501). The dashboard currently uses Indonesian labels, including `Jalankan ingestion` and `Jalankan ETL`. Use `Ctrl+C` in each terminal to stop the dashboard, scheduler, API, and optional demo REST server. The scheduler drains active attempts during shutdown.

### Scheduler

Start one dedicated scheduler process when scheduled jobs are required. FastAPI does not start a scheduler. PostgreSQL advisory locks guard scheduler leadership and per-job execution. Enabled definitions are restored on startup and incomplete attempts resume from the last recorded stage.

```powershell
$env:AUTOMATION_SCHEDULER_ENABLED = 'true'
.\.venv\Scripts\python.exe -m dataflow.automation.scheduler
```

| Setting | Default |
| --- | --- |
| `AUTOMATION_SCHEDULER_ENABLED` | `false` |
| `AUTOMATION_MIN_INTERVAL_SECONDS` | `60` |
| `AUTOMATION_SCHEDULER_REFRESH_SECONDS` | `5` |
| `AUTOMATION_MAX_ATTEMPTS` | `3`, including the initial attempt |
| `AUTOMATION_RETRY_BASE_SECONDS` | `1` |
| `AUTOMATION_RETRY_MAX_SECONDS` | `30` |

Intervals use UTC with coalescing and one active instance per job. Missed runs during downtime are not replayed. Retry uses bounded exponential backoff for transient errors and reuses completed stages. To disable scheduling, stop the dedicated process or launch it with `AUTOMATION_SCHEDULER_ENABLED=false`. Manual triggers work independently of the scheduler.

## Synthetic demonstration

1. Open **Data Ingestion**. Upload [sales.csv](samples/wp03/sales.csv), select **Jalankan ingestion**, then select **Jalankan ETL**. The result has seven input rows, six validated records, and one ingestion rejection.
2. Select the completed ETL run in **Overview** and **Data Quality**. It yields three processed transactions, one duplicate, two conflicts, quantity six, and revenue `37.40`. The average transaction value is `12.47`, rounded half-up to two decimal places.
3. In **Automation**, create an ETL job from the completed ingestion. Trigger it manually. To exercise a schedule, enable the job, start the scheduler, and wait for the next interval. Open the execution history and attempt detail.
4. In **Reports**, preview the canonical records and product totals. Select **Siapkan CSV** or **Siapkan XLSX**, then download the prepared file.
5. To try Excel, upload [sales.xlsx](samples/wp02/sales.xlsx) in **Data Ingestion**. The XLSX and CSV samples are separate synthetic fixtures.
6. To try REST, serve [the synthetic JSON](samples/wp02/sales.json) locally in a separate terminal.

```powershell
.\.venv\Scripts\python.exe -m http.server 9000 --bind 127.0.0.1 --directory samples/wp02
```

Add the following to your local `.env`, then restart FastAPI and any running scheduler. Select **REST** in Data Ingestion and enter `sales_local`. You can also use this alias to schedule the REST-to-ETL pipeline.

```dotenv
INGESTION_API_SOURCES={"sales_local":"http://127.0.0.1:9000/sales.json"}
INGESTION_ALLOW_LOOPBACK_SOURCES=true
```

[Data Ingestion](docs/images/ingestion.png) ? [Data Quality](docs/images/quality.png) ? [Automation](docs/images/automation.png) ? [Reports](docs/images/reports.png)

The Automation screenshot uses a one-second smoke-test interval. Local setup defaults to a 60-second minimum.

## API and data rules

| API | Operations |
| --- | --- |
| `/api/v1/ingestions` | Submit `/csv`, `/excel`, or `/api`. Browse runs, validated records, and errors. |
| `/api/v1/etl/runs` | Run ETL on a completed ingestion. Browse processed records, issues, and quality metrics. |
| `/api/v1/jobs` | Create, list, and update jobs. Trigger `/{job_id}/run` and browse `/{job_id}/executions`. |
| `/api/v1/job-executions/{execution_id}` | Inspect attempts and request `/retry` for eligible failures. |
| `/api/v1/analytics/{etl_run_id}` | Read `/summary`, `/products`, or `/quality`. Download `/export?format=csv` or `/export?format=xlsx`. |

Each transaction requires an ID, product, positive integer quantity, and positive decimal price with at most two significant fractional digits. Ingestion normalizes text whitespace and reports invalid rows with source positions. Deduplication is scoped to one ingestion run. Repeated normalized content becomes a duplicate, and a distinct record using an existing ID is recorded as a conflict. The first valid occurrence is canonical.

List endpoints support `offset` and `limit`. The default ingestion bounds are 10 MiB per upload or REST response, 10,000 records, 40 MiB expanded XLSX content, and a ten-second REST timeout. Operators can adjust these through the `INGESTION_*` environment settings.

Analytics uses one successful ETL execution at a time. Money is calculated with `Decimal`, and export preserves two decimal places. XLSX writes transaction IDs and monetary amounts as text to retain leading zeros and precision. CSV protects potentially executable text with an apostrophe. Spreadsheet programs may infer types when opening CSV, so import IDs as text or choose XLSX.

## Testing and troubleshooting

```powershell
.\.venv\Scripts\python.exe -m coverage run -m pytest -q -rs
.\.venv\Scripts\python.exe -m coverage report --show-missing
.\.venv\Scripts\python.exe -m unittest discover -s learning/mini_etl/tests -v
.\.venv\Scripts\python.exe -m ruff check .
.\.venv\Scripts\python.exe -m ruff format --check .
.\.venv\Scripts\python.exe -m pip check
```

PostgreSQL integration tests use the dedicated local DataFlow role and create isolated schemas that are rolled back. Configure `DATABASE_URL` and a working passfile before running the suite. Coverage includes `dataflow/` and `dashboard/`. The Mini ETL learning project has its own regression suite.

| Symptom | Check |
| --- | --- |
| `python` resolves to another installation | Check `python --version` before creating the venv, then use the venv executable. |
| `/health/ready` returns 503 | Confirm PostgreSQL is running, the database and role exist, and the passfile host, port, database, and role match the URL. |
| Alembic cannot connect | Run from the repository root and verify the local `.env` or process variables. Apply migrations only to the dedicated DataFlow database. |
| Dashboard cannot reach the backend | Check `/health/live` and set the dashboard backend URL to the API?s loopback IP and port. |
| A job does not run on schedule | Check that scheduling and the job are enabled, the scheduler process is running, and the next interval has elapsed. |
| A configured REST source is rejected | Check the named allowlist entry. Keep loopback source access off unless you control the local source. |

## Security and limitations

DataFlow is a local-first portfolio application intended for loopback use. Authentication and authorization are not implemented, so it is not intended for public internet deployment. Keep PostgreSQL credentials in a passfile and local environment files outside Git. The backend and dashboard bind to loopback by default, and the dashboard only accepts a loopback backend URL. REST jobs refer to operator-configured aliases. Public REST URLs must use HTTPS and an allowed IPv4 literal. The REST client rejects redirects and URLs with embedded credentials, queries, or fragments.

Analytics does not combine revenue across runs. The sales data has no transaction date for time-series analysis. The scheduler is a single-instance local process. The application does not provide distributed workers, global deduplication, or public access control. All bundled sales datasets are synthetic.

## License

DataFlow is licensed under the [MIT License](LICENSE). See the [changelog](CHANGELOG.md) for release notes.
