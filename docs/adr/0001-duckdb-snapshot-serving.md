# ADR 0001: Immutable DuckDB Snapshot Serving + FastAPI (Replacing Streamlit)

- **Status:** Accepted (`v2.0.0`)
- **Date:** 2026-12-26

## Context
In `v1.x`, both the Airflow pipeline (writer) and the Streamlit UI (reader) accessed the same `healthcare_analytics.duckdb` file directly. DuckDB enforces a single-writer lock across OS processes, causing runtime lock contention whenever an ingestion or transformation job overlaps with UI reads. Additionally, the target frontend deployment platform is **Vercel**, which requires a clean HTTP/JSON backend contract rather than a coupled Python UI server.

## Decision
1. Remove Streamlit (`streamlit_app/`, `dags/04_run_streamlit.py`, and the Compose service).
2. Separate the **write warehouse** (`data/warehouse/healthcare.duckdb`) from the **read-only serving snapshot** (`data/snapshots/healthcare_serving.duckdb`).
3. Only after blocking data quality gates pass, DAG `04_publish_serving_layer` (or `healthcare-elt export`) clones the warehouse to a temp file and performs an atomic `os.replace()` onto the snapshot path, plus exports static SHA-256-hashed JSON files to `data/exports/v1/`.
4. Serve the snapshot exclusively read-only via a stateless FastAPI container (`docker/Dockerfile` target `api`) mounted `:ro`.

## Consequences
- **Positive:** Zero writer/reader lock errors, zero half-written data visible to API consumers, instant rollback capability, clean decoupling from Vercel frontends, and static CDN fallback.
- **Trade-off:** Requires ~2× disk space for the small analytical DuckDB file (tens of MB), which is negligible compared to reliability and concurrency guarantees.
