"""California HCAI Hospice Utilization Excel loader with datapackage checksum verification."""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from healthcare_elt.contracts import IngestionResult, SourceName
from healthcare_elt.ingestion.http_client import md5_file, sha256_dataframe

logger = logging.getLogger(__name__)

EXPECTED_RAW_COLUMNS = {"Hospice_Type", "Demographics", "SubGroup", "Year", "COUNT"}


def verify_datapackage_checksum(raw_dir: Path, resource_name: str) -> dict[str, str]:
    """Verify a raw resource file against its declared MD5 hash in datapackage.json."""
    dp_path = raw_dir / "datapackage.json"
    if not dp_path.exists():
        raise FileNotFoundError(f"Missing datapackage metadata: {dp_path}")

    with dp_path.open("r", encoding="utf-8") as fh:
        datapackage = json.load(fh)

    for resource in datapackage.get("resources", []):
        if resource.get("name") == resource_name:
            rel_path = resource["path"]
            expected_md5 = resource.get("hash")
            file_path = raw_dir / rel_path
            if not file_path.exists():
                raise FileNotFoundError(f"Missing raw resource file: {file_path}")
            actual_md5 = md5_file(str(file_path))
            if expected_md5 and actual_md5 != expected_md5:
                raise ValueError(
                    f"MD5 mismatch for {rel_path}: expected {expected_md5}, got {actual_md5}"
                )
            return {
                "path": str(file_path),
                "md5": actual_md5,
                "datapackage_name": datapackage.get("name", ""),
                "citation": datapackage.get("citation", ""),
            }

    raise KeyError(f"Resource '{resource_name}' not found in {dp_path}")


def extract_hcai_hospice(
    raw_dir: Path,
    run_id: str,
    verify_checksum: bool = True,
) -> tuple[pd.DataFrame, IngestionResult]:
    """Extract CA HCAI Hospice Utilization dataset while preserving raw values for Silver audit."""
    fetched_at = datetime.now(timezone.utc)
    meta = verify_datapackage_checksum(raw_dir, "hospice-demographics-18-23-dataset")
    dataset_path = Path(meta["path"])

    # Also confirm data dictionary exists and matches checksum when enabled
    if verify_checksum:
        dict_meta = verify_datapackage_checksum(
            raw_dir, "data-dictionary-hospice-utilization-patient-demographics"
        )
        meta["data_dictionary_md5"] = dict_meta["md5"]

    df = pd.read_excel(dataset_path, dtype={"SubGroup": "object", "Year": "object"})
    missing_cols = EXPECTED_RAW_COLUMNS - set(df.columns)
    if missing_cols:
        raise ValueError(f"HCAI dataset missing required columns: {sorted(missing_cols)}")

    # Keep raw strings intact; strip only accidental surrounding whitespace
    out = pd.DataFrame(
        {
            "hospice_type": df["Hospice_Type"].astype(str).str.strip(),
            "demographics": df["Demographics"].astype(str).str.strip(),
            "subgroup_raw": df["SubGroup"].where(df["SubGroup"].notna(), None),
            "year": pd.to_numeric(df["Year"], errors="coerce").astype("Int64"),
            "count": pd.to_numeric(df["COUNT"], errors="coerce").astype("Int64"),
            "_source_file": dataset_path.name,
            "_source_md5": meta["md5"],
            "_run_id": run_id,
            "_ingested_at": fetched_at.isoformat(),
            "_is_synthetic": False,
        }
    )

    result = IngestionResult(
        source=SourceName.HCAI_HOSPICE,
        run_id=run_id,
        row_count=len(out),
        sha256=sha256_dataframe(out),
        is_synthetic=False,
        source_uri=str(dataset_path),
        fetched_at=fetched_at,
        metadata={"md5": meta["md5"], "citation": meta["citation"]},
    )
    logger.info(
        "Extracted CA HCAI hospice dataset",
        extra={"source": result.source.value, "run_id": run_id, "row_count": len(out)},
    )
    return out, result
