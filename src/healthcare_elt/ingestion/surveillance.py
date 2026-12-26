"""disease.sh US historical surveillance time-series extractor."""

from __future__ import annotations

import logging
from datetime import datetime, timezone

import pandas as pd
import requests

from healthcare_elt.contracts import IngestionResult, SourceName
from healthcare_elt.ingestion.http_client import build_http_session, sha256_dataframe

logger = logging.getLogger(__name__)

DISEASE_SH_URL = "https://disease.sh/v3/covid-19/historical/usa?lastdays=90"


def extract_surveillance_timeseries(
    run_id: str,
    timeout: int = 20,
    max_retries: int = 3,
    allow_mock_fallback: bool = False,
    session: requests.Session | None = None,
) -> tuple[pd.DataFrame, IngestionResult]:
    """Extract historical cumulative USA surveillance series from disease.sh."""
    fetched_at = datetime.now(timezone.utc)
    own_session = session is None
    http = session or build_http_session(max_retries=max_retries)
    is_synthetic = False
    try:
        response = http.get(DISEASE_SH_URL, timeout=timeout)
        response.raise_for_status()
        payload = response.json()
        timeline = payload.get("timeline", {}) or {}
        cases = timeline.get("cases", {}) or {}
        deaths = timeline.get("deaths", {}) or {}
        rows = []
        for date_str, case_count in cases.items():
            parsed = pd.to_datetime(date_str, format="mixed", errors="coerce")
            rows.append(
                {
                    "observation_date": parsed.date().isoformat() if pd.notna(parsed) else None,
                    "raw_date": str(date_str),
                    "cumulative_cases": int(case_count),
                    "cumulative_deaths": int(deaths.get(date_str, 0)),
                    "source_system": "disease.sh",
                    "_run_id": run_id,
                    "_ingested_at": fetched_at.isoformat(),
                    "_is_synthetic": False,
                }
            )
    except Exception as exc:
        if not allow_mock_fallback:
            raise RuntimeError(f"disease.sh surveillance ingestion failed: {exc}") from exc
        logger.warning(
            "disease.sh API unreachable; using explicit synthetic fallback",
            extra={"error": str(exc), "run_id": run_id},
        )
        is_synthetic = True
        rows = [
            {
                "observation_date": "2023-03-07",
                "raw_date": "3/7/23",
                "cumulative_cases": 103784916,
                "cumulative_deaths": 1123836,
                "source_system": "synthetic-fixture",
                "_run_id": run_id,
                "_ingested_at": fetched_at.isoformat(),
                "_is_synthetic": True,
            },
            {
                "observation_date": "2023-03-08",
                "raw_date": "3/8/23",
                "cumulative_cases": 103802702,
                "cumulative_deaths": 1123991,
                "source_system": "synthetic-fixture",
                "_run_id": run_id,
                "_ingested_at": fetched_at.isoformat(),
                "_is_synthetic": True,
            },
        ]
    finally:
        if own_session:
            http.close()

    df = pd.DataFrame(rows)
    result = IngestionResult(
        source=SourceName.DISEASE_SH_SURVEILLANCE,
        run_id=run_id,
        row_count=len(df),
        sha256=sha256_dataframe(df),
        is_synthetic=is_synthetic,
        source_uri=DISEASE_SH_URL,
        fetched_at=fetched_at,
    )
    logger.info(
        "Extracted disease.sh surveillance series",
        extra={
            "source": result.source.value,
            "run_id": run_id,
            "row_count": len(df),
            "is_synthetic": is_synthetic,
        },
    )
    return df, result
