# syntax=docker/dockerfile:1.7
# =============================================================================
# Multi-stage Dockerfile for Healthcare ELT Platform v2.0.0
# Targets:
#   - pipeline : CLI runner (ingestion, medallion transforms, DQ gates, exports)
#   - api      : FastAPI read-only serving layer for Vercel frontends
#   - airflow  : Apache Airflow 2.10 with pre-installed healthcare-elt package
# =============================================================================

ARG PYTHON_VERSION=3.12-slim

# -----------------------------------------------------------------------------
# Stage 1: Wheel builder (compiles/packages once, keeps runtime images lean)
# -----------------------------------------------------------------------------
FROM python:${PYTHON_VERSION} AS builder

ENV PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /build
RUN pip install --upgrade pip build

COPY pyproject.toml README.md LICENSE ./
COPY src ./src

RUN python -m build --wheel --outdir /build/dist

# -----------------------------------------------------------------------------
# Stage 2: Pipeline CLI runtime (non-root)
# -----------------------------------------------------------------------------
FROM python:${PYTHON_VERSION} AS pipeline

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    HEALTHCARE_RAW_DIR=/app/data/raw/hcai \
    HEALTHCARE_BRONZE_DIR=/app/data/bronze \
    HEALTHCARE_WAREHOUSE_PATH=/app/data/warehouse/healthcare.duckdb \
    HEALTHCARE_SNAPSHOT_PATH=/app/data/snapshots/healthcare_serving.duckdb \
    HEALTHCARE_EXPORT_DIR=/app/data/exports/v1

RUN groupadd --gid 10001 appgroup \
    && useradd --uid 10001 --gid appgroup --create-home --shell /bin/sh appuser \
    && mkdir -p /app/data/bronze /app/data/warehouse /app/data/snapshots /app/data/exports/v1 \
    && chown -R appuser:appgroup /app

WORKDIR /app

COPY --from=builder /build/dist/*.whl /tmp/
RUN pip install "/tmp/"*.whl "minio>=7.2.7,<8.0.0" && rm -rf /tmp/*.whl

COPY --chown=appuser:appgroup data/raw/hcai ./data/raw/hcai
COPY --chown=appuser:appgroup docker/entrypoint.sh /usr/local/bin/entrypoint.sh
RUN chmod +x /usr/local/bin/entrypoint.sh

USER appuser
ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
CMD ["run"]

# -----------------------------------------------------------------------------
# Stage 3: FastAPI serving layer runtime (non-root, healthchecked)
# -----------------------------------------------------------------------------
FROM python:${PYTHON_VERSION} AS api

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    API_HOST=0.0.0.0 \
    API_PORT=8000 \
    HEALTHCARE_SNAPSHOT_PATH=/app/data/snapshots/healthcare_serving.duckdb

RUN groupadd --gid 10001 appgroup \
    && useradd --uid 10001 --gid appgroup --create-home --shell /bin/sh appuser \
    && mkdir -p /app/data/snapshots \
    && chown -R appuser:appgroup /app

WORKDIR /app

COPY --from=builder /build/dist/*.whl /tmp/
RUN WHEEL="$(ls /tmp/*.whl)" && pip install "${WHEEL}[api]" && rm -rf /tmp/*.whl

EXPOSE 8000

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=3)"

USER appuser
CMD ["uvicorn", "healthcare_elt.api.app:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "2"]

# -----------------------------------------------------------------------------
# Stage 4: Apache Airflow image with baked-in package (zero runtime pip install)
# -----------------------------------------------------------------------------
FROM apache/airflow:2.10.3-python3.12 AS airflow

USER root
COPY --from=builder /build/dist/*.whl /tmp/
RUN chmod 644 /tmp/*.whl

USER airflow
RUN WHEEL="$(ls /tmp/*.whl)" && pip install --no-cache-dir "${WHEEL}" "minio>=7.2.7,<8.0.0"

USER root
RUN rm -rf /tmp/*.whl

USER airflow

COPY --chown=airflow:root dags /opt/airflow/dags
COPY --chown=airflow:root data/raw/hcai /app/data/raw/hcai

ENV HEALTHCARE_RAW_DIR=/app/data/raw/hcai \
    HEALTHCARE_BRONZE_DIR=/app/data/bronze \
    HEALTHCARE_WAREHOUSE_PATH=/app/data/warehouse/healthcare.duckdb \
    HEALTHCARE_SNAPSHOT_PATH=/app/data/snapshots/healthcare_serving.duckdb \
    HEALTHCARE_EXPORT_DIR=/app/data/exports/v1
