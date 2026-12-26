"""Tests verifying real California HCAI source checksums and mathematical properties."""

from __future__ import annotations

from pathlib import Path

import pytest

from healthcare_elt.ingestion.hcai import extract_hcai_hospice, verify_datapackage_checksum

RAW_HCAI_DIR = Path(__file__).resolve().parents[1] / "data" / "raw" / "hcai"


def test_datapackage_checksums_match() -> None:
    dataset = verify_datapackage_checksum(RAW_HCAI_DIR, "hospice-demographics-18-23-dataset")
    dictionary = verify_datapackage_checksum(
        RAW_HCAI_DIR, "data-dictionary-hospice-utilization-patient-demographics"
    )
    assert dataset["md5"] == "3b1c4bc4a6c3a688e4e2b0fc5c4eb538"
    assert dictionary["md5"] == "13420243f955f9cb9dd8ee2af78ab0e6"


def test_unknown_resource_raises() -> None:
    with pytest.raises(KeyError):
        verify_datapackage_checksum(RAW_HCAI_DIR, "does-not-exist")


def test_hcai_extract_preserves_blank_counties_and_exact_totals() -> None:
    df, res = extract_hcai_hospice(RAW_HCAI_DIR, run_id="unit-test")
    assert res.row_count == 1048
    assert res.is_synthetic is False

    # Every marginal category must independently sum to 316,339 (never 1,898,034!).
    by_category = df.groupby("demographics")["count"].sum().to_dict()
    assert len(by_category) == 6
    assert set(by_category.values()) == {316339}

    # The 4 blank county rows must stay raw (None/empty) in Bronze so Silver explicitly audits them.
    blank_county = df[
        (df["demographics"] == "PatientCounty")
        & (df["subgroup_raw"].isna() | (df["subgroup_raw"].astype(str).str.strip() == ""))
    ]
    assert len(blank_county) == 4
    assert int(blank_county["count"].sum()) == 96
