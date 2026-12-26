# Changelog

All notable changes to this project will be documented in this file.
Format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and [Semantic Versioning](https://semver.org/).

## [2.0.0] - 2026-12-26

### Breaking Changes
- **Removed Streamlit UI** (`streamlit_app/app.py`, `dags/04_run_streamlit.py`, Compose `streamlit` service).
- **Removed root scripts** (`run_local_pipeline.py`, `include/`, `requirements.txt`); replaced with installable PEP 621 package (`src/healthcare_elt/`) and `healthcare-elt` CLI.
- **Moved raw HCAI dataset files** into `data/raw/hcai/` with automated MD5 verification against `datapackage.json`.
- **Fail-loud API ingestion default**: `ALLOW_MOCK_FALLBACK` now defaults to `false` instead of silently substituting fake rows on HTTP failure.

### Added
- **FastAPI REST serving layer** (`src/healthcare_elt/api/`) with OpenAPI docs, pagination, parameterized SQL, Vercel preview CORS regex, `Cache-Control`, `X-Request-ID`, optional `X-API-Key` auth, `/healthz`, `/readyz`, and `/api/v1/meta/pipeline`.
- **Static Gold JSON bundle exporter** (`data/exports/v1/*.json` + SHA-256 `manifest.json`) for zero-server Vercel/CDN hosting.
- **Medallion DuckDB warehouse** (`ops`, `bronze`, `silver`, `gold` schemas) with transactional explicit-column loads and atomic read-only snapshot publishing.
- **Blocking Data Quality gates** (`src/healthcare_elt/quality/checks.py`) including 6-marginal hospice reconciliation, PK uniqueness, CDC unit separation, and synthetic-data warnings.
- **Multi-stage non-root Docker packaging** (`docker/Dockerfile`: `pipeline`, `api`, `airflow` targets) and hardened `docker-compose.yml` (PostgreSQL + Airflow 2.10 `LocalExecutor`, pinned image versions, healthchecks, no hardcoded secrets).
- **Automated test suite & CI** (`tests/`, `.github/workflows/ci.yml`, `ruff`, `Makefile`).
- **Complete documentation** (`README.md`, `docs/audit-report.md`, `docs/architecture.md`, `docs/api-contract.md`, `docs/adr/0001-duckdb-snapshot-serving.md`, `LICENSE`).

### Fixed
- **6× Hospice Double-Counting Bug**: annual trends now use the canonical `AgeGroup` marginal (`316,339` total discharges instead of `1,898,034`).
- **2× County Annual Average Bug**: county averages now sum per `(county, year)` before dividing by distinct years.
- **Blank County Handling**: 4 blank `PatientCounty` rows (96 encounters) are preserved in Bronze and explicitly flagged `is_unknown_subgroup = true` in Silver.
- **openFDA Reaction Truncation**: all reported reactions and drugs are preserved and unnested into `silver.fda_event_reactions`.
- **CDC Unit Mixing**: topic summaries now partition strictly by `(topic, data_value_unit, data_value_type)`.
- **Surveillance Incidence**: computes daily new cases/deaths using SQL window `LAG()`.
- **Airflow Dataset Outlets**: moved `outlets=[...]` from `DAG(...)` onto producing `PythonOperator` tasks.
