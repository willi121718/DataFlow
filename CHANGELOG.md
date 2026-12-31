# Changelog

## v1.0.0 ? Unreleased

### Added

- Reproducible Python 3.12 setup with hashed Windows x64 and Ubuntu x64 dependencies, plus a standalone Mini ETL learning module.
- FastAPI foundation with PostgreSQL connectivity, Alembic migrations, and health and app information endpoints.
- CSV, Excel, and configured REST ingestion with bounded input sizes, typed validation, row-level rejections, and source lineage.
- Transactional ETL with canonical records, per-ingestion deduplication, explicit conflicts, Decimal totals, and reconciled quality metrics.
- Manual and scheduled pipeline jobs with persisted execution attempts, bounded retry, interrupted-run recovery, and concurrent execution protection.
- Per-execution summaries and product rankings, plus CSV and XLSX exports with exact monetary values and spreadsheet formula safeguards.
- Streamlit views for overview, ingestion, quality, automation, and reports.
- Unit, PostgreSQL integration, and Mini ETL regression suites, application line coverage, a Linux GitHub Actions workflow, and a Windows setup and demonstration guide.

### Known limitations

- Local loopback use only. Authentication and authorization are not implemented.
- Deduplication is scoped to an ingestion run and analytics to a successful ETL execution.
- One local scheduler process with no distributed workers or catch-up replay.
- Linux runtime verification is pending an actual GitHub Actions run.
- Public publication and license selection await Project Owner approval.
