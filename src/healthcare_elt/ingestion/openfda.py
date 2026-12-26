"""openFDA FAERS adverse event and drug enforcement recall extractors."""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from typing import Any

import pandas as pd
import requests

from healthcare_elt.contracts import IngestionResult, SourceName
from healthcare_elt.ingestion.http_client import build_http_session, sha256_dataframe

logger = logging.getLogger(__name__)

OPENFDA_EVENTS_URL = "https://api.fda.gov/drug/event.json"
OPENFDA_RECALLS_URL = "https://api.fda.gov/drug/enforcement.json"
OPENFDA_MAX_PAGE = 100

_SEX_MAP = {"1": "Male", "2": "Female"}


def _parse_openfda_pages(
    session: requests.Session,
    url: str,
    limit: int,
    timeout: int,
    api_key: str | None = None,
) -> list[dict[str, Any]]:
    """Fetch up to `limit` records from openFDA using limit/skip pagination."""
    results: list[dict[str, Any]] = []
    skip = 0
    while len(results) < limit:
        page_size = min(OPENFDA_MAX_PAGE, limit - len(results))
        params: dict[str, Any] = {"limit": page_size, "skip": skip}
        if api_key:
            params["api_key"] = api_key
        response = session.get(url, params=params, timeout=timeout)
        response.raise_for_status()
        payload = response.json()
        page_items = payload.get("results", [])
        if not page_items:
            break
        results.extend(page_items)
        skip += len(page_items)
        if len(page_items) < page_size:
            break
    return results


def _normalize_date(raw: str | None) -> str | None:
    if not raw:
        return None
    raw_str = str(raw).strip()
    if len(raw_str) == 8 and raw_str.isdigit():
        return f"{raw_str[:4]}-{raw_str[4:6]}-{raw_str[6:8]}"
    return raw_str


def extract_openfda_events(
    run_id: str,
    limit: int = 250,
    api_key: str | None = None,
    timeout: int = 20,
    max_retries: int = 3,
    allow_mock_fallback: bool = False,
    session: requests.Session | None = None,
) -> tuple[pd.DataFrame, IngestionResult]:
    """Extract FAERS adverse event reports preserving ALL reactions and drugs (no truncation)."""
    fetched_at = datetime.now(timezone.utc)
    own_session = session is None
    http = session or build_http_session(max_retries=max_retries)
    is_synthetic = False
    try:
        raw_items = _parse_openfda_pages(http, OPENFDA_EVENTS_URL, limit, timeout, api_key=api_key)
    except Exception as exc:
        if not allow_mock_fallback:
            raise RuntimeError(f"openFDA adverse events ingestion failed: {exc}") from exc
        logger.warning(
            "openFDA events API unreachable; using explicit synthetic fallback",
            extra={"error": str(exc), "run_id": run_id},
        )
        is_synthetic = True
        raw_items = [
            {
                "safetyreportid": "SYNTH-FAERS-001",
                "receivedate": "20240115",
                "serious": "1",
                "seriousnessdeath": "0",
                "seriousnesshospitalization": "1",
                "seriousnesslifethreatening": "0",
                "patient": {
                    "patientsex": "2",
                    "patientonsetage": 67,
                    "reaction": [
                        {"reactionmeddrapt": "Dyspnoea"},
                        {"reactionmeddrapt": "Dizziness"},
                    ],
                    "drug": [{"medicinalproduct": "LISINOPRIL"}],
                },
            },
            {
                "safetyreportid": "SYNTH-FAERS-002",
                "receivedate": "20240203",
                "serious": "1",
                "seriousnessdeath": "0",
                "seriousnesshospitalization": "0",
                "seriousnesslifethreatening": "1",
                "patient": {
                    "patientsex": "1",
                    "patientonsetage": 72,
                    "reaction": [{"reactionmeddrapt": "Fatigue"}],
                    "drug": [{"medicinalproduct": "ATORVASTATIN"}],
                },
            },
        ]
    finally:
        if own_session:
            http.close()

    rows: list[dict[str, Any]] = []
    for item in raw_items:
        patient = item.get("patient", {}) or {}
        reactions = sorted(
            {
                str(rx.get("reactionmeddrapt", "")).strip()
                for rx in patient.get("reaction", []) or []
                if str(rx.get("reactionmeddrapt", "")).strip()
            }
        )
        drugs = sorted(
            {
                str(d.get("medicinalproduct", "")).strip().upper()
                for d in patient.get("drug", []) or []
                if str(d.get("medicinalproduct", "")).strip()
            }
        )
        rows.append(
            {
                "safety_report_id": str(item.get("safetyreportid", "")).strip(),
                "receive_date": _normalize_date(item.get("receivedate")),
                "serious": str(item.get("serious")) == "1",
                "seriousness_death": str(item.get("seriousnessdeath")) == "1",
                "seriousness_hospitalization": str(item.get("seriousnesshospitalization")) == "1",
                "seriousness_life_threatening": str(item.get("seriousnesslifethreatening")) == "1",
                "patient_sex": _SEX_MAP.get(str(patient.get("patientsex")), "Unknown"),
                "patient_age": pd.to_numeric(patient.get("patientonsetage"), errors="coerce"),
                "primary_reaction": reactions[0] if reactions else "Unspecified",
                "all_reactions_json": json.dumps(reactions),
                "reaction_count": len(reactions),
                "primary_drug": drugs[0] if drugs else "UNSPECIFIED",
                "all_drugs_json": json.dumps(drugs),
                "drug_count": len(drugs),
                "_run_id": run_id,
                "_ingested_at": fetched_at.isoformat(),
                "_is_synthetic": is_synthetic,
            }
        )

    df = pd.DataFrame(rows)
    result = IngestionResult(
        source=SourceName.OPENFDA_EVENTS,
        run_id=run_id,
        row_count=len(df),
        sha256=sha256_dataframe(df),
        is_synthetic=is_synthetic,
        source_uri=OPENFDA_EVENTS_URL,
        fetched_at=fetched_at,
        metadata={"requested_limit": limit},
    )
    logger.info(
        "Extracted openFDA adverse events",
        extra={
            "source": result.source.value,
            "run_id": run_id,
            "row_count": len(df),
            "is_synthetic": is_synthetic,
        },
    )
    return df, result


def extract_openfda_recalls(
    run_id: str,
    limit: int = 100,
    api_key: str | None = None,
    timeout: int = 20,
    max_retries: int = 3,
    allow_mock_fallback: bool = False,
    session: requests.Session | None = None,
) -> tuple[pd.DataFrame, IngestionResult]:
    """Extract openFDA drug enforcement recall notices without silent truncation."""
    fetched_at = datetime.now(timezone.utc)
    own_session = session is None
    http = session or build_http_session(max_retries=max_retries)
    is_synthetic = False
    try:
        raw_items = _parse_openfda_pages(http, OPENFDA_RECALLS_URL, limit, timeout, api_key=api_key)
    except Exception as exc:
        if not allow_mock_fallback:
            raise RuntimeError(f"openFDA recalls ingestion failed: {exc}") from exc
        logger.warning(
            "openFDA recalls API unreachable; using explicit synthetic fallback",
            extra={"error": str(exc), "run_id": run_id},
        )
        is_synthetic = True
        raw_items = [
            {
                "recall_number": "SYNTH-D-001-2024",
                "status": "Ongoing",
                "classification": "Class I",
                "recalling_firm": "Synthetic Pharma LLC",
                "product_description": "Cardiovascular Oral Tablet (Synthetic Fixture)",
                "reason_for_recall": "Subpotency",
                "distribution_pattern": "Nationwide",
                "report_date": "20240110",
                "state": "CA",
            }
        ]
    finally:
        if own_session:
            http.close()

    rows = [
        {
            "recall_number": str(item.get("recall_number", "")).strip(),
            "status": str(item.get("status", "Unknown")).strip(),
            "classification": str(item.get("classification", "Unclassified")).strip(),
            "recalling_firm": str(item.get("recalling_firm", "Unspecified Firm")).strip(),
            "product_description": str(item.get("product_description", "")).strip(),
            "reason_for_recall": str(item.get("reason_for_recall", "")).strip(),
            "distribution_pattern": str(item.get("distribution_pattern", "Unspecified")).strip(),
            "state": str(item.get("state", "")).strip() or None,
            "report_date": _normalize_date(item.get("report_date")),
            "_run_id": run_id,
            "_ingested_at": fetched_at.isoformat(),
            "_is_synthetic": is_synthetic,
        }
        for item in raw_items
    ]
    df = pd.DataFrame(rows)
    result = IngestionResult(
        source=SourceName.OPENFDA_RECALLS,
        run_id=run_id,
        row_count=len(df),
        sha256=sha256_dataframe(df),
        is_synthetic=is_synthetic,
        source_uri=OPENFDA_RECALLS_URL,
        fetched_at=fetched_at,
        metadata={"requested_limit": limit},
    )
    logger.info(
        "Extracted openFDA recalls",
        extra={
            "source": result.source.value,
            "run_id": run_id,
            "row_count": len(df),
            "is_synthetic": is_synthetic,
        },
    )
    return df, result
