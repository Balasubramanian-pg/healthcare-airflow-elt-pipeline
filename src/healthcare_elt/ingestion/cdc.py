"""CDC Chronic Disease Indicators (Socrata Open Data API) extractor."""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any

import pandas as pd
import requests

from healthcare_elt.contracts import IngestionResult, SourceName
from healthcare_elt.ingestion.http_client import build_http_session, sha256_dataframe

logger = logging.getLogger(__name__)

# CDC Chronic Disease Indicators (Socrata dataset g4ie-h725)
CDC_CDI_URL = "https://data.cdc.gov/resource/g4ie-h725.json"
CDC_PAGE_SIZE = 500


def extract_cdc_chronic_disease(
    run_id: str,
    limit: int = 500,
    timeout: int = 20,
    max_retries: int = 3,
    allow_mock_fallback: bool = False,
    session: requests.Session | None = None,
) -> tuple[pd.DataFrame, IngestionResult]:
    """Extract CDC Chronic Disease Indicators preserving units and stratification metadata."""
    fetched_at = datetime.now(timezone.utc)
    own_session = session is None
    http = session or build_http_session(max_retries=max_retries)
    is_synthetic = False
    raw_items: list[dict[str, Any]] = []
    try:
        offset = 0
        while len(raw_items) < limit:
            page = min(CDC_PAGE_SIZE, limit - len(raw_items))
            params = {
                "$limit": page,
                "$offset": offset,
                "$order": ":id",
            }
            response = http.get(CDC_CDI_URL, params=params, timeout=timeout)
            response.raise_for_status()
            items = response.json()
            if not items:
                break
            raw_items.extend(items)
            offset += len(items)
            if len(items) < page:
                break
    except Exception as exc:
        if not allow_mock_fallback:
            raise RuntimeError(f"CDC chronic disease ingestion failed: {exc}") from exc
        logger.warning(
            "CDC API unreachable; using explicit synthetic fallback",
            extra={"error": str(exc), "run_id": run_id},
        )
        is_synthetic = True
        raw_items = [
            {
                "yearstart": "2021",
                "yearend": "2021",
                "locationabbr": "CA",
                "locationdesc": "California",
                "topic": "Cardiovascular Disease",
                "question": "Mortality from total cardiovascular diseases",
                "datavalue": "195.4",
                "datavalueunit": "cases per 100,000",
                "datavaluetype": "Age-adjusted Rate",
                "stratificationcategory1": "Overall",
                "stratification1": "Overall",
            },
            {
                "yearstart": "2021",
                "yearend": "2021",
                "locationabbr": "CA",
                "locationdesc": "California",
                "topic": "Diabetes",
                "question": "Prevalence of diagnosed diabetes among adults",
                "datavalue": "10.9",
                "datavalueunit": "%",
                "datavaluetype": "Age-adjusted Prevalence",
                "stratificationcategory1": "Overall",
                "stratification1": "Overall",
            },
        ]
    finally:
        if own_session:
            http.close()

    rows = [
        {
            "year_start": pd.to_numeric(item.get("yearstart"), errors="coerce"),
            "year_end": pd.to_numeric(item.get("yearend"), errors="coerce"),
            "location_abbr": str(item.get("locationabbr", "")).strip().upper(),
            "location_desc": str(item.get("locationdesc", "")).strip(),
            "topic": str(item.get("topic", "Unspecified")).strip(),
            "question": str(item.get("question", "")).strip(),
            "data_value": pd.to_numeric(item.get("datavalue"), errors="coerce"),
            "data_value_unit": str(item.get("datavalueunit", "unspecified")).strip()
            or "unspecified",
            "data_value_type": str(item.get("datavaluetype", "unspecified")).strip()
            or "unspecified",
            "stratification_category": str(item.get("stratificationcategory1", "Overall")).strip()
            or "Overall",
            "stratification": str(item.get("stratification1", "Overall")).strip() or "Overall",
            "_run_id": run_id,
            "_ingested_at": fetched_at.isoformat(),
            "_is_synthetic": is_synthetic,
        }
        for item in raw_items
    ]
    df = pd.DataFrame(rows)
    result = IngestionResult(
        source=SourceName.CDC_CHRONIC_DISEASE,
        run_id=run_id,
        row_count=len(df),
        sha256=sha256_dataframe(df),
        is_synthetic=is_synthetic,
        source_uri=CDC_CDI_URL,
        fetched_at=fetched_at,
        metadata={"requested_limit": limit},
    )
    logger.info(
        "Extracted CDC chronic disease indicators",
        extra={
            "source": result.source.value,
            "run_id": run_id,
            "row_count": len(df),
            "is_synthetic": is_synthetic,
        },
    )
    return df, result
