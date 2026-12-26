"""Medallion SQL transformations (Silver cleaning + Gold dimensional & analytical marts).

Key mathematical/statistical corrections over v1:
1. Hospice totals filter to a single canonical marginal category (default: AgeGroup)
   instead of summing across all 6 marginal cuts (which inflated 316,339 to 1,898,034).
2. County annual averages aggregate to (county_name, year) FIRST, then average over years,
   instead of averaging per (hospice_type, year) row (which halved true annual averages).
3. Blank PatientCounty subgroups (4 rows, 96 encounters) are explicitly mapped to
   'Unknown / Unspecified' with `is_unknown_geography = TRUE`.
4. openFDA adverse events explode ALL reactions/drugs into a bridge table (`gold.agg_fda_reactions`)
   instead of silently discarding every reaction after index 0.
5. CDC chronic disease summaries group by `(topic, data_value_unit, data_value_type)` so
   incompatible units (`%`, `cases per 100,000`, etc.) are never averaged together.
6. disease.sh surveillance computes daily incident deltas using SQL window `LAG()`.
"""

from __future__ import annotations

SILVER_SQL = [
    """
    CREATE OR REPLACE TABLE silver.hospice_demographics AS
    WITH cleaned AS (
        SELECT
            TRIM(hospice_type) AS hospice_type,
            TRIM(demographics) AS demographics,
            NULLIF(TRIM(COALESCE(subgroup_raw, '')), '') AS subgroup_clean,
            CAST(year AS INTEGER) AS year,
            CAST(count AS INTEGER) AS encounter_count,
            _source_file AS source_file,
            _source_md5 AS source_md5,
            _run_id AS run_id,
            _ingested_at AS ingested_at,
            CAST(_is_synthetic AS BOOLEAN) AS is_synthetic
        FROM bronze.hcai_hospice
        WHERE year IS NOT NULL AND count IS NOT NULL
    )
    SELECT
        md5(hospice_type || '|' || demographics || '|' || COALESCE(subgroup_clean, '__UNKNOWN__') || '|' || CAST(year AS VARCHAR)) AS record_key,
        hospice_type,
        demographics,
        COALESCE(subgroup_clean, 'Unknown / Unspecified') AS subgroup,
        subgroup_clean AS subgroup_raw,
        (subgroup_clean IS NULL) AS is_unknown_subgroup,
        year,
        encounter_count,
        source_file,
        source_md5,
        run_id,
        ingested_at,
        is_synthetic
    FROM cleaned
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY hospice_type, demographics, COALESCE(subgroup_clean, '__UNKNOWN__'), year
        ORDER BY ingested_at DESC
    ) = 1;
    """,
    """
    CREATE OR REPLACE TABLE silver.fda_adverse_events AS
    SELECT
        TRIM(safety_report_id) AS safety_report_id,
        TRY_CAST(receive_date AS DATE) AS receive_date,
        CAST(serious AS BOOLEAN) AS is_serious,
        CAST(seriousness_death AS BOOLEAN) AS is_fatal,
        CAST(seriousness_hospitalization AS BOOLEAN) AS is_hospitalized,
        CAST(seriousness_life_threatening AS BOOLEAN) AS is_life_threatening,
        COALESCE(NULLIF(TRIM(patient_sex), ''), 'Unknown') AS patient_sex,
        CASE
            WHEN patient_age >= 0 AND patient_age <= 130 THEN CAST(patient_age AS DOUBLE)
            ELSE NULL
        END AS patient_age_years,
        COALESCE(NULLIF(TRIM(primary_reaction), ''), 'Unspecified') AS primary_reaction,
        COALESCE(all_reactions_json, '[]') AS all_reactions_json,
        CAST(reaction_count AS INTEGER) AS reaction_count,
        COALESCE(NULLIF(TRIM(primary_drug), ''), 'UNSPECIFIED') AS primary_drug,
        COALESCE(all_drugs_json, '[]') AS all_drugs_json,
        CAST(drug_count AS INTEGER) AS drug_count,
        _run_id AS run_id,
        _ingested_at AS ingested_at,
        CAST(_is_synthetic AS BOOLEAN) AS is_synthetic
    FROM bronze.openfda_events
    WHERE NULLIF(TRIM(safety_report_id), '') IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY TRIM(safety_report_id)
        ORDER BY ingested_at DESC
    ) = 1;
    """,
    """
    CREATE OR REPLACE TABLE silver.fda_event_reactions AS
    SELECT DISTINCT
        e.safety_report_id,
        e.receive_date,
        e.is_serious,
        e.is_fatal,
        e.is_hospitalized,
        e.is_life_threatening,
        e.primary_drug,
        TRIM(rx.reaction_term) AS reaction_term,
        e.run_id,
        e.is_synthetic
    FROM silver.fda_adverse_events e,
         UNNEST(CAST(from_json(e.all_reactions_json, '["VARCHAR"]') AS VARCHAR[])) AS rx(reaction_term)
    WHERE NULLIF(TRIM(rx.reaction_term), '') IS NOT NULL;
    """,
    """
    CREATE OR REPLACE TABLE silver.fda_recalls AS
    SELECT
        TRIM(recall_number) AS recall_number,
        COALESCE(NULLIF(TRIM(status), ''), 'Unknown') AS status,
        COALESCE(NULLIF(TRIM(classification), ''), 'Unclassified') AS classification,
        COALESCE(NULLIF(TRIM(recalling_firm), ''), 'Unspecified Firm') AS recalling_firm,
        COALESCE(TRIM(product_description), '') AS product_description,
        COALESCE(TRIM(reason_for_recall), '') AS reason_for_recall,
        COALESCE(NULLIF(TRIM(distribution_pattern), ''), 'Unspecified') AS distribution_pattern,
        NULLIF(TRIM(COALESCE(state, '')), '') AS state,
        TRY_CAST(report_date AS DATE) AS report_date,
        _run_id AS run_id,
        _ingested_at AS ingested_at,
        CAST(_is_synthetic AS BOOLEAN) AS is_synthetic
    FROM bronze.openfda_recalls
    WHERE NULLIF(TRIM(recall_number), '') IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY TRIM(recall_number)
        ORDER BY ingested_at DESC
    ) = 1;
    """,
    """
    CREATE OR REPLACE TABLE silver.cdc_chronic_disease AS
    SELECT
        CAST(year_start AS INTEGER) AS year_start,
        CAST(year_end AS INTEGER) AS year_end,
        UPPER(TRIM(location_abbr)) AS location_abbr,
        TRIM(location_desc) AS location_desc,
        TRIM(topic) AS topic,
        TRIM(question) AS question,
        TRY_CAST(data_value AS DOUBLE) AS data_value,
        COALESCE(NULLIF(TRIM(data_value_unit), ''), 'unspecified') AS data_value_unit,
        COALESCE(NULLIF(TRIM(data_value_type), ''), 'unspecified') AS data_value_type,
        COALESCE(NULLIF(TRIM(stratification_category), ''), 'Overall') AS stratification_category,
        COALESCE(NULLIF(TRIM(stratification), ''), 'Overall') AS stratification,
        _run_id AS run_id,
        _ingested_at AS ingested_at,
        CAST(_is_synthetic AS BOOLEAN) AS is_synthetic
    FROM bronze.cdc_chronic_disease
    WHERE year_start IS NOT NULL AND NULLIF(TRIM(location_abbr), '') IS NOT NULL;
    """,
    """
    CREATE OR REPLACE TABLE silver.surveillance_timeseries AS
    SELECT
        TRY_CAST(observation_date AS DATE) AS observation_date,
        CAST(cumulative_cases AS BIGINT) AS cumulative_cases,
        CAST(cumulative_deaths AS BIGINT) AS cumulative_deaths,
        TRIM(source_system) AS source_system,
        _run_id AS run_id,
        _ingested_at AS ingested_at,
        CAST(_is_synthetic AS BOOLEAN) AS is_synthetic
    FROM bronze.disease_sh_surveillance
    WHERE TRY_CAST(observation_date AS DATE) IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY TRY_CAST(observation_date AS DATE)
        ORDER BY ingested_at DESC
    ) = 1;
    """,
]

GOLD_SQL = [
    # Fact table preserving explicit marginal cut grain (never blindly summed across cuts!)
    """
    CREATE OR REPLACE TABLE gold.fct_hospice_discharges AS
    SELECT
        record_key,
        year,
        hospice_type,
        demographics,
        subgroup,
        is_unknown_subgroup,
        encounter_count,
        run_id,
        is_synthetic
    FROM silver.hospice_demographics;
    """,
    # Canonical annual trends computed from a SINGLE exhaustive marginal (AgeGroup)
    # to prevent the 6x double-counting bug present in v1.
    """
    CREATE OR REPLACE TABLE gold.agg_hospice_annual_trends AS
    WITH annual_by_type AS (
        SELECT
            year,
            hospice_type,
            SUM(encounter_count) AS total_discharges
        FROM silver.hospice_demographics
        WHERE demographics = 'AgeGroup'
        GROUP BY year, hospice_type
    ),
    annual_totals AS (
        SELECT year, SUM(total_discharges) AS year_total_discharges
        FROM annual_by_type
        GROUP BY year
    )
    SELECT
        t.year,
        t.hospice_type,
        t.total_discharges,
        y.year_total_discharges,
        ROUND(100.0 * t.total_discharges / NULLIF(y.year_total_discharges, 0), 2) AS share_pct,
        LAG(t.total_discharges) OVER (PARTITION BY t.hospice_type ORDER BY t.year) AS prev_year_discharges,
        ROUND(
            100.0 * (t.total_discharges - LAG(t.total_discharges) OVER (PARTITION BY t.hospice_type ORDER BY t.year))
            / NULLIF(LAG(t.total_discharges) OVER (PARTITION BY t.hospice_type ORDER BY t.year), 0),
            2
        ) AS yoy_change_pct
    FROM annual_by_type t
    JOIN annual_totals y ON t.year = y.year
    ORDER BY t.year, t.hospice_type;
    """,
    # Demographic distribution with intra-category share percentages
    """
    CREATE OR REPLACE TABLE gold.agg_hospice_demographics AS
    WITH grouped AS (
        SELECT
            year,
            demographics,
            subgroup,
            BOOL_OR(is_unknown_subgroup) AS is_unknown_subgroup,
            SUM(CASE WHEN hospice_type = 'Home' THEN encounter_count ELSE 0 END) AS home_discharges,
            SUM(CASE WHEN hospice_type = 'Facility' THEN encounter_count ELSE 0 END) AS facility_discharges,
            SUM(encounter_count) AS total_discharges
        FROM silver.hospice_demographics
        GROUP BY year, demographics, subgroup
    )
    SELECT
        year,
        demographics,
        subgroup,
        is_unknown_subgroup,
        home_discharges,
        facility_discharges,
        total_discharges,
        ROUND(
            100.0 * total_discharges / NULLIF(SUM(total_discharges) OVER (PARTITION BY year, demographics), 0),
            2
        ) AS share_of_year_pct
    FROM grouped
    ORDER BY year, demographics, total_discharges DESC;
    """,
    # County utilization: aggregate to (county, year) FIRST, then compute true annual averages
    """
    CREATE OR REPLACE TABLE gold.agg_hospice_county_utilization AS
    WITH county_year AS (
        SELECT
            subgroup AS county_name,
            BOOL_OR(is_unknown_subgroup) AS is_unknown_geography,
            year,
            SUM(CASE WHEN hospice_type = 'Home' THEN encounter_count ELSE 0 END) AS home_discharges,
            SUM(CASE WHEN hospice_type = 'Facility' THEN encounter_count ELSE 0 END) AS facility_discharges,
            SUM(encounter_count) AS annual_discharges
        FROM silver.hospice_demographics
        WHERE demographics = 'PatientCounty'
        GROUP BY subgroup, year
    ),
    distinct_years AS (
        SELECT COUNT(DISTINCT year) AS total_years FROM silver.hospice_demographics
    )
    SELECT
        cy.county_name,
        BOOL_OR(cy.is_unknown_geography) AS is_unknown_geography,
        SUM(cy.home_discharges) AS home_discharges,
        SUM(cy.facility_discharges) AS facility_discharges,
        SUM(cy.annual_discharges) AS total_discharges,
        COUNT(DISTINCT cy.year) AS years_reported,
        ROUND(CAST(SUM(cy.annual_discharges) AS DOUBLE) / NULLIF(MAX(dy.total_years), 0), 2) AS avg_annual_discharges,
        ROUND(100.0 * SUM(cy.home_discharges) / NULLIF(SUM(cy.annual_discharges), 0), 2) AS home_share_pct,
        ROUND(
            100.0 * SUM(cy.annual_discharges) / NULLIF(SUM(SUM(cy.annual_discharges)) OVER (), 0),
            2
        ) AS statewide_share_pct
    FROM county_year cy
    CROSS JOIN distinct_years dy
    GROUP BY cy.county_name
    ORDER BY total_discharges DESC;
    """,
    # Reconciliation view proving all 6 marginal categories agree per (year, hospice_type)
    """
    CREATE OR REPLACE TABLE gold.audit_hospice_marginal_reconciliation AS
    WITH marginal_totals AS (
        SELECT
            year,
            hospice_type,
            demographics,
            SUM(encounter_count) AS category_total
        FROM silver.hospice_demographics
        GROUP BY year, hospice_type, demographics
    )
    SELECT
        year,
        hospice_type,
        MIN(category_total) AS min_category_total,
        MAX(category_total) AS max_category_total,
        (MAX(category_total) - MIN(category_total)) AS spread,
        COUNT(DISTINCT demographics) AS marginal_count,
        (MAX(category_total) = MIN(category_total)) AS is_reconciled
    FROM marginal_totals
    GROUP BY year, hospice_type
    ORDER BY year, hospice_type;
    """,
    # openFDA top reactions exploded across ALL reactions per report (fixes reactions[0] loss)
    """
    CREATE OR REPLACE TABLE gold.agg_fda_reactions AS
    SELECT
        reaction_term,
        COUNT(DISTINCT safety_report_id) AS report_count,
        COUNT(DISTINCT CASE WHEN is_serious THEN safety_report_id END) AS serious_count,
        COUNT(DISTINCT CASE WHEN is_fatal THEN safety_report_id END) AS fatal_count,
        COUNT(DISTINCT CASE WHEN is_hospitalized THEN safety_report_id END) AS hospitalization_count,
        ROUND(
            100.0 * COUNT(DISTINCT CASE WHEN is_serious THEN safety_report_id END)
            / NULLIF(COUNT(DISTINCT safety_report_id), 0),
            2
        ) AS serious_rate_pct
    FROM silver.fda_event_reactions
    GROUP BY reaction_term
    ORDER BY report_count DESC, serious_count DESC;
    """,
    # openFDA recalls summary by classification
    """
    CREATE OR REPLACE TABLE gold.agg_fda_recalls_by_class AS
    SELECT
        classification,
        COUNT(*) AS total_recalls,
        COUNT(CASE WHEN status = 'Ongoing' THEN 1 END) AS ongoing_recalls,
        COUNT(DISTINCT recalling_firm) AS unique_manufacturers
    FROM silver.fda_recalls
    GROUP BY classification
    ORDER BY total_recalls DESC;
    """,
    # CDC chronic disease summary strictly partitioned by unit and value type (never mixes % and per-100k!)
    """
    CREATE OR REPLACE TABLE gold.agg_cdc_topic_summary AS
    SELECT
        topic,
        data_value_unit,
        data_value_type,
        COUNT(*) AS indicator_count,
        COUNT(DISTINCT location_abbr) AS state_count,
        ROUND(AVG(data_value), 2) AS avg_value,
        ROUND(MIN(data_value), 2) AS min_value,
        ROUND(MAX(data_value), 2) AS max_value
    FROM silver.cdc_chronic_disease
    WHERE data_value IS NOT NULL
    GROUP BY topic, data_value_unit, data_value_type
    ORDER BY indicator_count DESC, topic;
    """,
    # Surveillance daily incidence mart computing true daily deltas via LAG()
    """
    CREATE OR REPLACE TABLE gold.agg_surveillance_daily AS
    WITH lagged AS (
        SELECT
            observation_date,
            cumulative_cases,
            cumulative_deaths,
            LAG(cumulative_cases) OVER (ORDER BY observation_date) AS prev_cases,
            LAG(cumulative_deaths) OVER (ORDER BY observation_date) AS prev_deaths,
            source_system,
            is_synthetic
        FROM silver.surveillance_timeseries
    )
    SELECT
        observation_date,
        cumulative_cases,
        cumulative_deaths,
        CASE WHEN prev_cases IS NULL THEN NULL ELSE GREATEST(0, cumulative_cases - prev_cases) END AS daily_new_cases,
        CASE WHEN prev_deaths IS NULL THEN NULL ELSE GREATEST(0, cumulative_deaths - prev_deaths) END AS daily_new_deaths,
        source_system,
        is_synthetic
    FROM lagged
    ORDER BY observation_date;
    """,
]
