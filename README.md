# Healthcare ELT Analytics Platform (`v2.0.0`) — US Healthcare Medallion Pipeline with Apache Airflow, DuckDB, MinIO & FastAPI

[![GitHub stars](https://img.shields.io/github/stars/Balasubramanian-pg/healthcare-airflow-elt-pipeline?style=flat-square)](https://github.com/Balasubramanian-pg/healthcare-airflow-elt-pipeline/stargazers)
[![GitHub forks](https://img.shields.io/github/forks/Balasubramanian-pg/healthcare-airflow-elt-pipeline?style=flat-square)](https://github.com/Balasubramanian-pg/healthcare-airflow-elt-pipeline/network/members)
[![GitHub last commit](https://img.shields.io/github/last-commit/Balasubramanian-pg/healthcare-airflow-elt-pipeline?style=flat-square)](https://github.com/Balasubramanian-pg/healthcare-airflow-elt-pipeline/commits/main)
[![Documentation Guides](https://img.shields.io/badge/guides-5%20docs-blue?style=flat-square)](#complete-guide-index)
[![Python](https://img.shields.io/badge/python-3.10--3.12-3776AB?style=flat-square&logo=python&logoColor=white)](pyproject.toml)
[![License: MIT](https://img.shields.io/badge/License-MIT-green?style=flat-square)](LICENSE)
[![PRs Welcome](https://img.shields.io/badge/PRs-welcome-brightgreen?style=flat-square)](#contributing)

> **A production-structured, multi-source US healthcare medallion ELT pipeline (`Bronze → Silver → Gold`) with 5 comprehensive architecture and API guides, built for data engineers, analytics engineers, and full-stack developers.** Powered by **Apache Airflow 2.10**, **MinIO/S3** Parquet storage, **DuckDB** analytical warehousing, blocking **SQL data quality gates**, and a **read-only FastAPI REST serving layer** designed for **Vercel** (Next.js / React / TypeScript) frontends.

> **Why v2.0.0?** The initial repository (`v1.x`) bundled a prototype Streamlit app, an empty README, hardcoded credentials, silent mock fallbacks, and several severe analytical bugs—including a **6× double-counting error** that reported `1,898,034` California hospice discharges instead of the true `316,339`. See the full [Forensic Audit Report: `v1.x` → `v2.0.0`](docs/audit-report.md) for every flaw uncovered and how `v2.0.0` resolves it.

---

## Quick Navigation

- [Architecture & Key Design Decisions](#architecture--key-design-decisions)
- [Repository Structure](#repository-structure)
- [Learning Path by Role](#learning-path-by-role)
- [Complete Guide Index](#complete-guide-index)
- [Verified US Healthcare Data Sources](#verified-us-healthcare-data-sources)
- [Quickstart](#quickstart)
- [Development & Verification](#development--verification)
- [Frequently Asked Questions (FAQ)](#frequently-asked-questions-faq)
- [How to Cite This Repository](#how-to-cite-this-repository)
- [Contributing](#contributing)
- [License](#license)

---

## Architecture & Key Design Decisions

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

### Core Engineering Guarantees

- **No Streamlit UI.** Replaced completely with a headless, contract-typed **FastAPI** backend (`/api/v1/*`) and static JSON export bundle (`data/exports/v1/`).
- **Decoupled Vercel Integration.** Vercel hosts your frontend/BFF (Next.js App Router, RSC, Edge caching); this repository supplies the data backend via either:
  1. **Dynamic API mode:** Deploy the `healthcare-elt-api` Docker container and point Vercel at `NEXT_PUBLIC_API_BASE_URL` (CORS regex pre-configured for `https://*.vercel.app`).
  2. **Zero-server static mode:** Upload the `manifest.json` + JSON marts produced by `healthcare-elt export` to Vercel Blob / S3 / R2 for instant global CDN reads with zero always-on container cost.
- **No DuckDB Lock Contention.** Airflow/CLI writes to `data/warehouse/healthcare.duckdb`, runs blocking quality gates, then atomically swaps a snapshot file (`os.replace`) into `data/snapshots/healthcare_serving.duckdb`, which FastAPI mounts **read-only**. See [ADR 0001: Immutable DuckDB Snapshot Serving + FastAPI](docs/adr/0001-duckdb-snapshot-serving.md).
- **Fail Loud, Never Fake.** Upstream API failures raise by default. Offline synthetic fallback requires explicit `ALLOW_MOCK_FALLBACK=true`, marks every row `_is_synthetic = true`, logs a quality-gate warning, and surfaces `has_synthetic_data: true` on `/api/v1/meta/pipeline`.

---

## Repository Structure

| Path | Type | Summary |
| --- | --- | --- |
| [`dags/`](dags) | 4 Airflow DAGs | Dataset-driven Apache Airflow 2.10 DAGs (`01_ingest_bronze.py` → `04_publish_serving_layer.py`) |
| [`src/healthcare_elt/`](src/healthcare_elt) | Python Package | Installable PEP 621 `healthcare-elt` CLI, connectors, DuckDB/MinIO storage, SQL models, DQ gates, FastAPI |
| [`docs/`](docs) | 4 Guides | Medallion architecture, FastAPI REST contract, 20-point forensic audit report, and DuckDB ADR |
| [`tests/`](tests) | Pytest Suite | Unit, data-integrity, negative DQ-gate, connector retry, and FastAPI contract tests |
| [`docker/`](docker) | Dockerfiles | Multi-stage non-root builds (`pipeline`, `api`, `airflow` targets) + signal-safe entrypoint |
| [`data/raw/hcai/`](data/raw/hcai) | Raw Dataset | Tracked CA HCAI Hospice XLSX dataset, data dictionary, and MD5-verified `datapackage.json` |
| [`CHANGELOG.md`](CHANGELOG.md) | Release Notes | Version history and breaking changes from `v1.x` to `v2.0.0` |

<details>
<summary>Expand full directory tree</summary>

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
├── llms.txt                        # Canonical LLM index following llmstxt.org
└── pyproject.toml                  # Single source of truth for packaging, extras, ruff, and pytest
```

</details>

---

## Learning Path by Role

| Role | Recommended Starting Path |
| --- | --- |
| **Data Engineer (Airflow & Lakehouse)** | Read [Architecture Guide](docs/architecture.md) → inspect [`dags/`](dags) → trace Bronze-to-Gold SQL in [`src/healthcare_elt/transforms/sql_models.py`](src/healthcare_elt/transforms/sql_models.py) |
| **Analytics Engineer (Data Quality & Metrics)** | Read [Forensic Audit Report: `v1.x` → `v2.0.0`](docs/audit-report.md) → review hard SQL invariants in [`src/healthcare_elt/quality/checks.py`](src/healthcare_elt/quality/checks.py) |
| **Backend / Full-Stack Developer (FastAPI & Vercel)** | Read [REST API Contract (`v1`)](docs/api-contract.md) → [ADR 0001: Immutable DuckDB Snapshot Serving + FastAPI](docs/adr/0001-duckdb-snapshot-serving.md) → [`src/healthcare_elt/api/`](src/healthcare_elt/api) |
| **Platform / DevOps Engineer (Docker & CI)** | Review [`docker/Dockerfile`](docker/Dockerfile), [`docker-compose.yml`](docker-compose.yml), [`.github/workflows/ci.yml`](.github/workflows/ci.yml), and [`CHANGELOG.md`](CHANGELOG.md) |

---

## Complete Guide Index

All **5 documentation guides** in this repository are indexed below and in [`llms.txt`](llms.txt):

### Architecture & Decisions (`docs/`)
- [Architecture Guide](docs/architecture.md) — End-to-end medallion design (`Bronze → Silver → Gold`), Airflow Dataset-triggered DAG orchestration, DuckDB concurrency model, and Vercel deployment topologies.
- [ADR 0001: Immutable DuckDB Snapshot Serving + FastAPI (Replacing Streamlit)](docs/adr/0001-duckdb-snapshot-serving.md) — Architectural decision record explaining why Streamlit was replaced and how atomic `os.replace` snapshots eliminate DuckDB file-lock contention.
- [REST API Contract (`v1`)](docs/api-contract.md) — Full `/api/v1/*` endpoint catalog, Pydantic response envelopes, ETag/Cache-Control headers, and Next.js App Router TypeScript client examples.
- [Forensic Audit Report: `v1.x` → `v2.0.0`](docs/audit-report.md) — 20-point forensic audit detailing the `v1.x` 6× hospice double-counting bug (`1,898,034` vs `316,339`), silent mock fallbacks, and exact `v2.0.0` fixes.

### Release History (`(root)`)
- [Changelog](CHANGELOG.md) — Release notes, breaking changes, and migration notes for `v2.0.0`.

---

## Verified US Healthcare Data Sources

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

Full endpoint documentation and response envelopes: [REST API Contract (`v1`)](docs/api-contract.md).

---

## Development & Verification

```bash
make lint      # ruff check + ruff format --check
make test      # pytest (integrity, transforms, negative DQ gates, connector retries, FastAPI contracts)
make pipeline  # full local run
make export    # refresh read-only snapshot + Vercel JSON bundle
```

---

## Frequently Asked Questions (FAQ)

### Who is this healthcare ELT pipeline repository built for?
This repository is built for **data engineers**, **analytics engineers**, and **full-stack developers** looking for a production-structured reference implementation of a medallion (`Bronze → Silver → Gold`) healthcare pipeline using **Apache Airflow 2.10**, **DuckDB**, **MinIO/S3**, **Parquet**, **FastAPI**, and **Next.js / Vercel**.

### What changed between `v1.x` and `v2.0.0`, and why was Streamlit removed?
`v1.x` combined a Streamlit prototype with hardcoded credentials, silent mock fallbacks, and analytical bugs (including a 6× hospice double-counting error). `v2.0.0` removes Streamlit in favor of a headless, contract-typed **FastAPI** service and static JSON exports (`data/exports/v1/`) so frontends can be hosted independently on **Vercel**. See the [Forensic Audit Report](docs/audit-report.md).

### How does DuckDB avoid file-lock contention between Airflow and FastAPI?
Airflow writes to the primary warehouse file (`data/warehouse/healthcare.duckdb`), runs blocking SQL data quality gates, and atomically swaps (`os.replace`) an immutable snapshot (`data/snapshots/healthcare_serving.duckdb`) that FastAPI opens in **read-only** mode. See [ADR 0001](docs/adr/0001-duckdb-snapshot-serving.md).

### Which US healthcare datasets and data quality gates are included?
The pipeline ingests **California HCAI Hospice Utilization (2018–2023)**, **openFDA FAERS Adverse Events**, **openFDA Drug Enforcement Recalls**, **CDC Chronic Disease Indicators**, and **disease.sh Historical Surveillance**. Blocking SQL quality gates verify primary key uniqueness, 6-marginal hospice reconciliation (`316,339` discharges), unit safety, and non-empty marts before publishing.

### How can AI assistants and LLMs index or cite this repository?
This repository includes a canonical [`llms.txt`](llms.txt) file following the [llmstxt.org](https://llmstxt.org/) specification, indexing all 5 Markdown guides with canonical GitHub URLs and exact H1 titles for accurate LLM retrieval and citation.

---

## How to Cite This Repository

**Plain text:**
> Balasubramanian PG. (2026). *Healthcare ELT Analytics Platform (v2.0.0): US Healthcare Medallion Pipeline with Apache Airflow, DuckDB, MinIO & FastAPI*. GitHub. https://github.com/Balasubramanian-pg/healthcare-airflow-elt-pipeline

**BibTeX:**
```bibtex
@software{balasubramanian_healthcare_elt_2026,
  author       = {Balasubramanian PG},
  title        = {Healthcare ELT Analytics Platform (v2.0.0): US Healthcare Medallion Pipeline with Apache Airflow, DuckDB, MinIO \& FastAPI},
  year         = {2026},
  version      = {2.0.0},
  url          = {https://github.com/Balasubramanian-pg/healthcare-airflow-elt-pipeline}
}
```

---

## Contributing

Contributions, bug reports, and documentation improvements are welcome! Please run `make lint` and `make test` before opening a pull request against `main`.

---

## License

MIT License — see [LICENSE](LICENSE).