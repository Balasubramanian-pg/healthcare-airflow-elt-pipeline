import os
import sys
import pandas as pd

print("==========================================================")
print("   HEALTHCARE ELT PIPELINE - MULTI-SOURCE US DATA RUNNER   ")
print("==========================================================")

os.makedirs("include/data", exist_ok=True)

# Step 1: Ingestion from Multiple Sources
print("\n[Step 1/4] Ingesting Multi-Source Healthcare Data...")

# A. California HCAI Hospice Data
excel_file = "hospice-demographics-18-23-dataset.xlsx"
df_hospice = pd.read_excel(excel_file)
df_hospice.to_parquet("include/data/staged_hospice_demographics.parquet", index=False)
print(f"  [1] California HCAI Hospice: {len(df_hospice)} records extracted.")

# B. openFDA Adverse Events
from include.scripts.api_fetcher import (
    fetch_openfda_adverse_events,
    fetch_openfda_recalls,
    fetch_cdc_chronic_disease_indicators,
    fetch_disease_surveillance_data
)

df_fda_events = fetch_openfda_adverse_events(limit=100)
df_fda_events.to_parquet("include/data/staged_fda_events.parquet", index=False)
print(f"  [2] openFDA Adverse Events: {len(df_fda_events)} pharmacovigilance reports fetched.")

# C. openFDA Drug Recalls
df_fda_recalls = fetch_openfda_recalls(limit=50)
df_fda_recalls.to_parquet("include/data/staged_fda_recalls.parquet", index=False)
print(f"  [3] openFDA Recalls: {len(df_fda_recalls)} enforcement records fetched.")

# D. CDC Chronic Disease Indicators
df_cdc = fetch_cdc_chronic_disease_indicators(limit=100)
df_cdc.to_parquet("include/data/staged_cdc_chronic.parquet", index=False)
print(f"  [4] CDC Socrata Chronic Disease: {len(df_cdc)} indicator records fetched.")

# E. Disease Surveillance
df_surveillance = fetch_disease_surveillance_data()
df_surveillance.to_parquet("include/data/staged_surveillance.parquet", index=False)
print(f"  [5] Disease Surveillance: {len(df_surveillance)} records fetched.")

# Step 2: Load into DuckDB
print("\n[Step 2/4] Loading Staged Data into DuckDB Warehouse...")
from include.scripts.duckdb_client import load_staging_data, get_duckdb_connection, execute_transformations
load_staging_data(df_hospice, df_surveillance, df_fda_events, df_fda_recalls, df_cdc)

# Step 3: Run ELT Analytical Transformations
print("\n[Step 3/4] Transforming Data into Dimensional Models & Analytical Marts...")
execute_transformations()

# Step 4: Verification
conn = get_duckdb_connection()
hospice_discharges = conn.execute("SELECT SUM(total_discharges) FROM agg_annual_hospice_trends").fetchone()[0]
fda_top_reactions = conn.execute("SELECT COUNT(*) FROM agg_fda_top_adverse_reactions").fetchone()[0]
fda_recalls_count = conn.execute("SELECT SUM(total_recalls) FROM agg_fda_recalls_by_class").fetchone()[0]
cdc_topics = conn.execute("SELECT COUNT(*) FROM agg_cdc_chronic_topic_summary").fetchone()[0]
conn.close()

print("\nPipeline Validation:")
print(f"  [-] Hospice Discharges Tracked: {hospice_discharges:,}")
print(f"  [-] openFDA Adverse Reactions Analyzed: {fda_top_reactions}")
print(f"  [-] openFDA Drug Recalls Processed: {fda_recalls_count}")
print(f"  [-] CDC Chronic Disease Categories: {cdc_topics}")

print("\n[Step 4/4] Pipeline Complete! Launch the dashboard with:")
print("    streamlit run streamlit_app/app.py")
print("==========================================================")
