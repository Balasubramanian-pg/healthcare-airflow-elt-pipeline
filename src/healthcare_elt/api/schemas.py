"""Strict Pydantic v2 response schemas for the Healthcare ELT REST API."""

from __future__ import annotations

from typing import Generic, TypeVar

from pydantic import BaseModel, Field

T = TypeVar("T")


class PageResponse(BaseModel, Generic[T]):
    items: list[T]
    total: int = Field(ge=0)
    limit: int = Field(ge=1)
    offset: int = Field(ge=0)


class QualityCheckOut(BaseModel):
    check_name: str
    table_name: str
    severity: str
    passed: bool
    observed_value: str | None = None
    expected: str
    message: str


class PipelineMetaResponse(BaseModel):
    run_id: str | None
    status: str
    completed_at: str | None
    has_synthetic_data: bool
    quality_passed: bool
    source_counts: dict[str, int]
    quality_checks: list[QualityCheckOut]
    canonical_total_hospice_discharges: int


class HospiceTrendOut(BaseModel):
    year: int
    hospice_type: str
    total_discharges: int
    year_total_discharges: int
    share_pct: float
    prev_year_discharges: int | None
    yoy_change_pct: float | None


class HospiceDemographicOut(BaseModel):
    year: int
    demographics: str
    subgroup: str
    is_unknown_subgroup: bool
    home_discharges: int
    facility_discharges: int
    total_discharges: int
    share_of_year_pct: float


class HospiceCountyOut(BaseModel):
    county_name: str
    is_unknown_geography: bool
    home_discharges: int
    facility_discharges: int
    total_discharges: int
    years_reported: int
    avg_annual_discharges: float
    home_share_pct: float
    statewide_share_pct: float


class HospiceReconciliationOut(BaseModel):
    year: int
    hospice_type: str
    min_category_total: int
    max_category_total: int
    spread: int
    marginal_count: int
    is_reconciled: bool


class FdaReactionOut(BaseModel):
    reaction_term: str
    report_count: int
    serious_count: int
    fatal_count: int
    hospitalization_count: int
    serious_rate_pct: float


class FdaEventOut(BaseModel):
    safety_report_id: str
    receive_date: str | None
    is_serious: bool
    is_fatal: bool
    is_hospitalized: bool
    is_life_threatening: bool
    patient_sex: str
    patient_age_years: float | None
    primary_reaction: str
    all_reactions: list[str]
    primary_drug: str
    all_drugs: list[str]
    is_synthetic: bool


class FdaRecallSummaryOut(BaseModel):
    classification: str
    total_recalls: int
    ongoing_recalls: int
    unique_manufacturers: int


class FdaRecallOut(BaseModel):
    recall_number: str
    status: str
    classification: str
    recalling_firm: str
    product_description: str
    reason_for_recall: str
    distribution_pattern: str
    state: str | None
    report_date: str | None
    is_synthetic: bool


class CdcTopicSummaryOut(BaseModel):
    topic: str
    data_value_unit: str
    data_value_type: str
    indicator_count: int
    state_count: int
    avg_value: float
    min_value: float
    max_value: float


class CdcIndicatorOut(BaseModel):
    year_start: int
    year_end: int | None
    location_abbr: str
    location_desc: str
    topic: str
    question: str
    data_value: float | None
    data_value_unit: str
    data_value_type: str
    stratification_category: str
    stratification: str
    is_synthetic: bool


class SurveillanceDailyOut(BaseModel):
    observation_date: str
    cumulative_cases: int
    cumulative_deaths: int
    daily_new_cases: int | None
    daily_new_deaths: int | None
    source_system: str
    is_synthetic: bool
