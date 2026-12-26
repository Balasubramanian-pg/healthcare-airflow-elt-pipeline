"""Pydantic v2 data contracts, enumerations, and quality-gate report models."""

from __future__ import annotations

from datetime import date, datetime
from enum import Enum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field


class SourceName(str, Enum):
    HCAI_HOSPICE = "hcai_hospice"
    OPENFDA_EVENTS = "openfda_events"
    OPENFDA_RECALLS = "openfda_recalls"
    CDC_CHRONIC_DISEASE = "cdc_chronic_disease"
    DISEASE_SH_SURVEILLANCE = "disease_sh_surveillance"


class HospiceType(str, Enum):
    HOME = "Home"
    FACILITY = "Facility"


class HospiceDemographicCategory(str, Enum):
    AGE_GROUP = "AgeGroup"
    PATIENT_COUNTY = "PatientCounty"
    PATIENT_SEX = "PatientSex"
    PAYER = "Payer"
    PRIMARY_DIAGNOSIS = "PrimaryDiagnosis"
    RACE_ETHNICITY_GROUP = "RaceEthnicityGroup"


class RecallClassification(str, Enum):
    CLASS_I = "Class I"
    CLASS_II = "Class II"
    CLASS_III = "Class III"
    UNCLASSIFIED = "Unclassified"


class IngestionResult(BaseModel):
    """Metadata envelope returned by every bronze ingestion connector."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    source: SourceName
    run_id: str
    row_count: int = Field(ge=0)
    sha256: str
    is_synthetic: bool = False
    source_uri: str
    fetched_at: datetime
    bronze_path: str | None = None
    object_key: str | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)


class QualityCheckResult(BaseModel):
    """Outcome of a single SQL or structural data quality assertion."""

    check_name: str
    table_name: str
    severity: str = Field(pattern="^(error|warning)$")
    passed: bool
    observed_value: Any = None
    expected: str
    message: str
    checked_at: datetime


class QualityReport(BaseModel):
    """Aggregated outcome of all quality gates executed for a pipeline run."""

    run_id: str
    passed: bool
    error_count: int
    warning_count: int
    checks: list[QualityCheckResult]


class PipelineRunSummary(BaseModel):
    """Summary written to ops.pipeline_runs and exposed via /api/v1/meta/pipeline."""

    run_id: str
    status: str
    started_at: datetime
    completed_at: datetime | None = None
    has_synthetic_data: bool = False
    source_counts: dict[str, int] = Field(default_factory=dict)
    quality_passed: bool = False
    notes: str | None = None


class HcaiHospiceRecord(BaseModel):
    """Schema contract for California HCAI Hospice Utilization rows."""

    hospice_type: HospiceType
    demographics: HospiceDemographicCategory
    subgroup: str | None = None
    year: int = Field(ge=2018, le=2030)
    count: int = Field(ge=0)


class FdaEventRecord(BaseModel):
    """Schema contract for normalized openFDA FAERS event rows."""

    safety_report_id: str = Field(min_length=1)
    receive_date: date | None = None
    serious: bool
    seriousness_death: bool
    seriousness_hospitalization: bool
    seriousness_life_threatening: bool
    patient_sex: str
    patient_age: float | None = Field(default=None, ge=0, le=130)
    primary_reaction: str
    all_reactions: list[str]
    reaction_count: int = Field(ge=0)
    primary_drug: str
    all_drugs: list[str]
    drug_count: int = Field(ge=0)


class FdaRecallRecord(BaseModel):
    """Schema contract for openFDA drug enforcement recall notices."""

    recall_number: str = Field(min_length=1)
    status: str
    classification: str
    recalling_firm: str
    product_description: str
    reason_for_recall: str
    distribution_pattern: str
    report_date: date | None = None
