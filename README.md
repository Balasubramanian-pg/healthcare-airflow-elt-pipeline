# Healthcare ELT Analytics Platform (`v2.0.0`)

A production-structured, multi-source US healthcare **medallion ELT pipeline** (`Bronze → Silver → Gold`) with **blocking data quality gates**, **Apache Airflow 2.10** orchestration, **MinIO/S3** Parquet storage, **DuckDB** analytical warehousing, and a **read-only FastAPI REST serving layer** built specifically to power frontends hosted on **Vercel** (Next.js / React / TypeScript).

> **Why v2.0.0?** The initial repository (`v1.x`) bundled a prototype Streamlit app, an empty README, hardcoded credentials, silent mock fallbacks, and several severe analytical bugs—including a **6× double-counting error** that reported `1,898,034` California hospice discharges instead of the true `316,339`. See the full [20-Point Forensic Audit Report](docs/audit-report.md) for every flaw uncovered and how `v2.0.0` resolves it.

---

## Architecture

```text
Upstream Sources                Bronze (Immutable)             Silver (Typed & Deduped)        Gold (Curated Marts)         Serving Layer (Vercel-Ready)
────────────────────            ──────────────────             ────────────────────────        ────────────────────         ────────────────────────────
CA HCAI Hospice XLSX ──MD5──►  data/bronze/{source}/          silver.hospice_demographics     gold.fct_hospice_discharges   Atomic DuckDB Read-Only
  (+ datapackage.json)          dt=YYYY-MM-DD/run_id=.../  ──► silver.fda_adverse_events   ──► gold.agg_hospice_annual_trends  Snapshot
                                  data.parquet                 silver.fda_event_reactions      gold.agg_hospice_demographics      │
openFDA FAERS Events ──retry─►    _metadata.json               silver.fda_recalls              gold.agg_hospice_county_util...    ├──► FastAPI REST API (:8000)
openFDA Drug Recalls ──page──►  + MinIO/S3 Parquet mirror      silver.cdc_chronic_disease      gold.audit_hospice_reconciliation  │      CORS for *.vercel.app
CDC Chronic Disease  ──unit──►  + manifest_<run_id>.json       silver.surveillance_timeseries  gold.agg_fda_reactions             │      OpenAPI /docs, ETag/Cache
disease.sh Timeline  ──ISO───►                                                                 gold.agg_fda_recalls_by_class      │
                                                                                               gold.agg_cdc_topic_summary         └──► Static JSON Bundle
                                                                                               gold.agg_surveillance_daily             data/exports/v1/*.json
                                                                                                        │                              (+ manifest.json w/ SHA-256)
                                                                                               [Blocking DQ Gate]
                                                                                               ops.pipeline_runs
                                                                                               ops.quality_checks
```

### Key Design Decisions
- **No Streamlit UI.** Replaced completely with a headless, contract-typed **FastAPI** backend (`/api/v1/*`) and static JSON export bundle (`data/exports/v1/`).
- **Decoupled Vercel Integration.** Vercel hosts your frontend/BFF (Next.js App Router, RSC, Edge caching); this repository supplies the data backend via either:
  1. **Dynamic API mode:** Deploy the `healthcare-elt-api` Docker container and point Vercel at `NEXT_PUBLIC_API_BASE_URL` (CORS regex pre-configured for `https://*.vercel.app`).
  2. **Zero-server static mode:** Upload the `manifest.json` + JSON marts produced by `healthcare-elt export` to Vercel Blob / S3 / R2 for instant global CDN reads with zero always-on container cost.
- **No DuckDB Lock Contention.** Airflow/CLI writes to `data/warehouse/healthcare.duckdb`, runs blocking quality gates, then atomically swaps a snapshot file (`os.replace`) into `data/snapshots/healthcare_serving.duckdb`, which FastAPI mounts **read-only**. See [ADR 0001](docs/adr/0001-duckdb-snapshot-serving.md).
- **Fail Loud, Never Fake.** Upstream API failures raise by default. Offline synthetic fallback requires explicit `ALLOW_MOCK_FALLBACK=true`, marks every row `_is_synthetic = true`, logs a quality-gate warning, and surfaces `has_synthetic_data: true` on `/api/v1/meta/pipeline`.

---

## Repository Structure

```text
healthcare-airflow-elt-pipeline/
├── .github/workflows/ci.yml        # Ruff lint/format, pytest matrix (3.11/3.12), DAG check, Docker builds
├── dags/
│   ├── 01_ingest_bronze.py         # Parallel extraction -> partitioned Parquet + MinIO + task-level Dataset outlet
│   ├── 02_promote_silver.py        # Dataset-triggered transactional Bronze -> Silver promotion
│   ├── 03_build_gold_marts.py      # Dataset-triggered Gold marts + blocking DQ reconciliation gate
│   └── 04_publish_serving_layer.py # Atomic read-only snapshot + static JSON bundle export
├── data/raw/hcai/                  # Tracked source XLSX dataset, data dictionary, and datapackage.json (MD5 verified)
├── docker/
│   ├── Dockerfile                  # Multi-stage non-root build: pipeline, api, airflow targets
│   └── entrypoint.sh               # Clean exec signal handler
├── docs/
│   ├── audit-report.md             # Full 20-point forensic audit of v1.x vs v2.0.0 fixes
│   ├── architecture.md             # Detailed medallion design, concurrency, and Vercel deployment patterns
│   ├── api-contract.md             # Endpoint catalog + Next.js/Vercel TypeScript client examples
│   └── adr/0001-duckdb-snapshot-serving.md
├── src/healthcare_elt/             # Installable PEP 621 Python package (`healthcare-elt` CLI)
│   ├── config.py                   # Pydantic BaseSettings (env-driven absolute paths, zero hardcoded secrets)
│   ├── contracts.py                # Pydantic v2 schemas, enums, and DQ/run metadata models
│   ├── logging_config.py           # Structured JSON / console logging
│   ├── cli.py                      # `healthcare-elt {run,ingest,transform,validate,export,serve}`
│   ├── ingestion/                  # Pooled HTTP retries, MD5 verification, pagination, connectors
│   ├── storage/                    # DuckDB warehouse manager, MinIO Parquet client, snapshot/JSON exporter
│   ├── transforms/sql_models.py    # Silver normalization & statistically corrected Gold SQL models
│   ├── quality/checks.py           # Hard SQL invariants (6-marginal reconciliation, PK uniqueness, unit safety)
│   └── api/                        # FastAPI factory, CORS, optional X-API-Key auth, versioned routers
├── tests/                          # Unit, data-integrity, negative DQ-gate, connector, and FastAPI contract tests
├── docker-compose.yml              # Postgres + Airflow LocalExecutor + MinIO + FastAPI (read-only snapshot)
├── Makefile                        # Developer task shortcuts
└── pyproject.toml                  # Single source of truth for packaging, extras, ruff, and pytest
```

---

## Verified Data Sources

| Source | Method | Key Engineering Guarantees |
| --- | --- | --- |
| **CA HCAI Hospice Utilization (2018–2023)** | Local XLSX (`data/raw/hcai/`) | MD5 hash verified against `datapackage.json`; all 6 demographic marginals reconciled to **316,339** discharges; 4 blank county rows (96 encounters) preserved raw & flagged `is_unknown_subgroup = true` |
| **openFDA FAERS Drug Adverse Events** | REST API (`limit`/`skip` pagination) | Preserves **all** reactions & drugs per report (exploded in `silver.fda_event_reactions`), ISO date normalization, pooled retries |
| **openFDA Drug Enforcement Recalls** | REST API (`limit`/`skip` pagination) | Deduplicated by `recall_number`, no silent description truncation |
| **CDC Chronic Disease Indicators** | Socrata API (`$limit`/`$offset`) | Preserves `data_value_unit`, `data_value_type`, and stratifications; Gold mart never averages incompatible units |
| **disease.sh Historical Surveillance** | REST API (US 90-day series) | ISO date parsing, window `LAG()` daily incident cases/deaths |

---

## Quickstart

### 1. Local Package Installation (no Docker)

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[all]"

# Run live end-to-end ELT pipeline -> DQ gates -> snapshot + JSON exports
healthcare-elt run

# Or run air-gapped / offline with explicit synthetic API fallback
ALLOW_MOCK_FALLBACK=true healthcare-elt run

# Serve the FastAPI backend (Swagger UI at http://127.0.0.1:8000/docs)
healthcare-elt serve --reload
```

### 2. Full Enterprise Docker Stack

```bash
cp .env.example .env
# Edit .env and replace all `change-me-*` passwords and keys

docker compose up -d --build
```

Services started:
| Service | Port | Purpose |
| --- | --- | --- |
| `api` | `8000` | FastAPI read-only analytics backend (`/docs`, `/healthz`, `/readyz`, `/api/v1/*`) |
| `airflow-webserver` | `8080` | Airflow 2.10 UI (backed by PostgreSQL + `LocalExecutor`) |
| `minio` | `9000` / `9001` | S3-compatible Bronze lakehouse API & console |
| `postgres` | internal | Airflow metadata database |

### 3. Build Individual Docker Targets

```bash
# Lightweight pipeline CLI image
docker build -f docker/Dockerfile --target pipeline -t healthcare-elt-pipeline:2.0.0 .

# Production FastAPI serving image (non-root, healthchecked)
docker build -f docker/Dockerfile --target api -t healthcare-elt-api:2.0.0 .

# Apache Airflow 2.10 image with pre-baked package (no runtime pip install)
docker build -f docker/Dockerfile --target airflow -t healthcare-elt-airflow:2.0.0 .
```

### 4. Integrate with a Vercel Frontend (Next.js)

Set `NEXT_PUBLIC_HEALTHCARE_API_URL` (or server-only `HEALTHCARE_API_URL` + `HEALTHCARE_API_KEY`) in your Vercel project settings:

```ts
// app/lib/healthcareApi.ts
const BASE_URL = process.env.HEALTHCARE_API_URL ?? process.env.NEXT_PUBLIC_HEALTHCARE_API_URL;

export async function getHospiceTrends() {
  const res = await fetch(`${BASE_URL}/api/v1/hospice/trends`, {
    headers: process.env.HEALTHCARE_API_KEY
      ? { "X-API-Key": process.env.HEALTHCARE_API_KEY }
      : undefined,
    next: { revalidate: 300 }, // Matches API Cache-Control max-age=300
  });
  if (!res.ok) throw new Error(`API error: ${res.status}`);
  return res.json();
}
```

Full endpoint documentation and response envelopes: [docs/api-contract.md](docs/api-contract.md).

---

## Development & Verification

```bash
make lint      # ruff check + ruff format --check
make test      # pytest (integrity, transforms, negative DQ gates, connector retries, FastAPI contracts)
make pipeline  # full local run
make export    # refresh read-only snapshot + Vercel JSON bundle
```

---

## License

MIT License — see [LICENSE](LICENSE).