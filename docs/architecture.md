# Architecture Guide

## Medallion Layers

1. **Bronze (`data/bronze/` + MinIO `bronze/` + DuckDB `bronze.*`)**
   - Immutable, Hive-partitioned Snappy Parquet (`{source}/dt=YYYY-MM-DD/run_id={run_id}/data.parquet`).
   - Preserves raw fields (such as HCAI `subgroup_raw`) and stamps lineage metadata (`_run_id`, `_ingested_at`, `_is_synthetic`, `_source_md5`).
   - Each run writes `manifest_<run_id>.json` and updates `latest_manifest.json`.

2. **Silver (`silver.*` in DuckDB)**
   - Transactional load (`BEGIN`/`COMMIT`) using explicit typed column lists—never `SELECT *`.
   - Natural-key deduplication (`QUALIFY ROW_NUMBER()`).
   - ISO date parsing, boolean normalization, age range sanity checks (`0–130`), and explicit unknown-geography flagging (`is_unknown_subgroup`).
   - Unnests full openFDA reaction arrays into `silver.fda_event_reactions`.

3. **Gold (`gold.*` in DuckDB)**
   - `gold.fct_hospice_discharges`: explicit marginal-cut grain fact table.
   - `gold.agg_hospice_annual_trends`: canonical annual totals from a single marginal (`AgeGroup`) with share % and YoY %.
   - `gold.agg_hospice_demographics`: yearly demographic distributions with intra-category share %.
   - `gold.agg_hospice_county_utilization`: aggregates `(county, year)` first before averaging over distinct years.
   - `gold.audit_hospice_marginal_reconciliation`: proves all 6 marginals agree per `(year, hospice_type)`.
   - `gold.agg_fda_reactions`: exploded reaction metrics across all reported reactions per FAERS report.
   - `gold.agg_fda_recalls_by_class`: recall counts, ongoing count, and unique recalling firms.
   - `gold.agg_cdc_topic_summary`: strictly partitioned by `(topic, data_value_unit, data_value_type)`.
   - `gold.agg_surveillance_daily`: `LAG()`-derived daily new cases and deaths.

4. **Ops / Governance (`ops.*` in DuckDB)**
   - `ops.pipeline_runs`: run ID, status, start/completion timestamps, synthetic-data flag, source counts, DQ pass/fail.
   - `ops.quality_checks`: check-by-check audit trail exposed through `/api/v1/meta/pipeline`.

---

## Vercel Frontend Integration Patterns

Vercel is optimized for **frontends and lightweight serverless BFF routes**—not stateful Airflow schedulers, MinIO clusters, or DuckDB write workloads. This repo supports two clean deployment topologies:

### Pattern A: Containerized FastAPI Backend + Vercel Next.js Frontend (Recommended for Dynamic Queries)
- Host the `api` Docker target on Cloud Run, Fly.io, Railway, Render, ECS, or a VPS.
- Mount the snapshot volume read-only (`:ro`).
- Configure `CORS_ORIGINS=https://your-app.vercel.app` and `CORS_ORIGIN_REGEX=^https://.*\.vercel\.app$`.
- Optionally protect private deployments with `API_KEY`, consumed from Vercel **server-side** Route Handlers / Server Components (`X-API-Key` header).

### Pattern B: Static Gold JSON Bundle + Vercel CDN (Zero Always-On API Cost)
- Run `healthcare-elt export` (or DAG `04_publish_serving_layer`) on a schedule (e.g., Airflow or GitHub Actions).
- Upload `data/exports/v1/*.json` + `manifest.json` to Vercel Blob, Cloudflare R2, or S3.
- Your Vercel frontend fetches versioned, SHA-256-verified JSON straight from edge storage.
