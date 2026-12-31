# WP-05 Local Release Preparation Plan

**Goal** Prepare and verify the DataFlow v1.0.0 local release candidate.

- [x] Retain the WP-04 package versions and verify the locked Windows and Linux wheels. Install from the lock in a separate Windows virtual environment and check imports.
- [x] Verify the full migration chain in a PostgreSQL test schema. Run the unit, integration, and Mini ETL suites and measure application line coverage.
- [x] Run an isolated FastAPI, PostgreSQL, scheduler, and Streamlit demo. Check the three ingestion sources, ETL, reconciliation, exports, scheduler restart and shutdown, and actual dashboard pages.
- [x] Configure GitHub Actions with PostgreSQL native to the Linux runner. Require a ready database and fail on any skipped test.
- [x] Write the English setup and demo guide and the undated v1.0.0 changelog. Review the actual screenshots and release files for private data before handing them to the Project Manager.

Windows installation and runtime verification passed. Linux wheel selection and dependency closure were checked against release metadata, and the GitHub Actions workflow was validated locally. Running the workflow on GitHub remains pending.
