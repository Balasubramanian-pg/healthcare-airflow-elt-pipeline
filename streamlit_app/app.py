import streamlit as st
import pandas as pd
import plotly.express as px
import os
import duckdb

st.set_page_config(
    page_title="US Healthcare Intelligence | Multi-Source ELT",
    page_icon="🏥",
    layout="wide"
)

st.title("🏥 US Healthcare Intelligence Platform")
st.markdown("""
*An open-source, free healthcare ELT pipeline powered by **Apache Airflow**, **openFDA**, **CDC**, **DuckDB**, and **Streamlit**.*
""")

db_path = os.getenv('DUCKDB_PATH', 'include/data/healthcare_analytics.duckdb')

@st.cache_data(ttl=60)
def load_all_healthcare_data():
    if not os.path.exists(db_path):
        return {}
    conn = duckdb.connect(db_path, read_only=True)
    data = {
        'fct_hospice': conn.execute("SELECT * FROM fct_hospice_discharges").df(),
        'trends': conn.execute("SELECT * FROM agg_annual_hospice_trends").df(),
        'demo': conn.execute("SELECT * FROM agg_demographic_distribution").df(),
        'county': conn.execute("SELECT * FROM agg_county_hospice_utilization").df(),
        'fda_events': conn.execute("SELECT * FROM stg_fda_adverse_events").df(),
        'fda_reactions': conn.execute("SELECT * FROM agg_fda_top_adverse_reactions").df(),
        'fda_recalls': conn.execute("SELECT * FROM stg_fda_recalls").df(),
        'fda_recall_summary': conn.execute("SELECT * FROM agg_fda_recalls_by_class").df(),
        'cdc_chronic': conn.execute("SELECT * FROM stg_cdc_chronic_disease").df(),
        'cdc_summary': conn.execute("SELECT * FROM agg_cdc_chronic_topic_summary").df(),
        'surveillance': conn.execute("SELECT * FROM stg_public_health_surveillance").df()
    }
    conn.close()
    return data

data = load_all_healthcare_data()

if not data:
    st.error(f"DuckDB database not found at {db_path}. Please run `python run_local_pipeline.py` first!")
    st.stop()

# Top KPI Header
c1, c2, c3, c4, c5 = st.columns(5)
total_discharges = int(data['trends']['total_discharges'].sum())
fda_event_count = len(data['fda_events'])
fda_recall_count = len(data['fda_recalls'])
cdc_indicator_count = len(data['cdc_chronic'])

c1.metric(label="Hospice Discharges", value=f"{total_discharges:,}")
c2.metric(label="FDA Adverse Events", value=f"{fda_event_count:,}")
c3.metric(label="FDA Drug Recalls", value=f"{fda_recall_count:,}")
c4.metric(label="CDC Chronic Indicators", value=f"{cdc_indicator_count:,}")
c5.metric(label="Pipeline Health", value="Active / Fresh")

st.markdown("---")

tab1, tab2, tab3, tab4, tab5 = st.tabs([
    "💊 openFDA Adverse Events",
    "🚨 openFDA Recalls",
    "🩺 CDC Chronic Disease Indicators",
    "🏥 Hospice Demographics & Trends",
    "🗺️ California County Utilization"
])

# Tab 1: openFDA Adverse Events
with tab1:
    st.subheader("💊 openFDA Pharmacovigilance & Adverse Drug Reactions (FAERS)")
    st.markdown("Direct public health safety reports ingested from the **openFDA Adverse Event API**.")
    
    col_f1, col_f2 = st.columns([1, 1])
    with col_f1:
        top_reactions = data['fda_reactions'].head(10)
        fig_rx = px.bar(
            top_reactions,
            x="report_count",
            y="primary_reaction",
            orientation="h",
            title="Top Reported Patient Adverse Reactions",
            labels={"report_count": "Reports", "primary_reaction": "Adverse Reaction"},
            color="serious_count",
            color_continuous_scale="Reds"
        )
        fig_rx.update_layout(yaxis=dict(autorange="reversed"))
        st.plotly_chart(fig_rx, use_container_width=True)

    with col_f2:
        df_events = data['fda_events']
        sex_dist = df_events['patient_sex'].value_counts().reset_index()
        sex_dist.columns = ['Sex', 'Count']
        fig_sex = px.pie(sex_dist, names='Sex', values='Count', title="Reported Patients by Sex", hole=0.4)
        st.plotly_chart(fig_sex, use_container_width=True)

    st.subheader("Adverse Events Data Explorer")
    st.dataframe(df_events[['safety_report_id', 'receive_date', 'patient_sex', 'primary_drug', 'primary_reaction', 'serious', 'seriousness_death', 'seriousness_hospitalization']].head(20), use_container_width=True)

# Tab 2: openFDA Recalls
with tab2:
    st.subheader("🚨 openFDA Drug Enforcement & Product Recalls")
    st.markdown("Nationwide safety recall notices categorized by risk level (Class I: Dangerous, Class II: Temporary, Class III: Minor).")
    
    col_r1, col_r2 = st.columns([1, 2])
    with col_r1:
        fig_class = px.bar(
            data['fda_recall_summary'],
            x="classification",
            y="total_recalls",
            title="Recalls by FDA Classification",
            color="classification",
            template="plotly_white"
        )
        st.plotly_chart(fig_class, use_container_width=True)

    with col_r2:
        recalls_df = data['fda_recalls']
        st.markdown("**Recent Enforcements Table**")
        st.dataframe(recalls_df[['recall_number', 'classification', 'recalling_firm', 'reason_for_recall', 'status', 'distribution_pattern']], use_container_width=True)

# Tab 3: CDC Chronic Disease
with tab3:
    st.subheader("🩺 CDC Chronic Disease Indicators (Socrata Open API)")
    st.markdown("Epidemiological chronic health markers across US states from `data.cdc.gov`.")
    
    col_c1, col_c2 = st.columns([1, 2])
    with col_c1:
        fig_cdc = px.pie(
            data['cdc_summary'],
            names="topic",
            values="indicator_count",
            title="Chronic Disease Focus Areas",
            hole=0.4
        )
        st.plotly_chart(fig_cdc, use_container_width=True)

    with col_c2:
        cdc_df = data['cdc_chronic']
        st.dataframe(cdc_df[['location_desc', 'topic', 'question', 'data_value', 'data_value_unit']].dropna().head(20), use_container_width=True)

# Tab 4: Hospice Demographics
with tab4:
    st.subheader("🏥 California Inpatient Hospice Care Demographics")
    trends_df = data['trends']
    fig_trends = px.bar(
        trends_df,
        x="year",
        y="total_discharges",
        color="hospice_type",
        barmode="group",
        title="Annual Discharges by Hospice Care Type (Home vs Facility)",
        labels={"total_discharges": "Discharges", "year": "Year", "hospice_type": "Type"},
        template="plotly_white"
    )
    st.plotly_chart(fig_trends, use_container_width=True)

    demo_df = data['demo']
    selected_demo = st.selectbox("Select Demographic Group", [d for d in demo_df['demographics'].unique() if d != 'PatientCounty'])
    grouped_sub = demo_df[demo_df['demographics'] == selected_demo].groupby('subgroup')['total_patients'].sum().reset_index()
    fig_demo = px.bar(grouped_sub.sort_values(by="total_patients", ascending=False), x="subgroup", y="total_patients", title=f"Distribution by {selected_demo}")
    st.plotly_chart(fig_demo, use_container_width=True)

# Tab 5: County Utilization
with tab5:
    st.subheader("🗺️ California County-Level Hospice Care Utilization")
    county_df = data['county']
    fig_county = px.bar(
        county_df.head(15),
        x="total_county_discharges",
        y="county_name",
        orientation="h",
        title="Top 15 California Counties by Total Hospice Discharges",
        color="total_county_discharges",
        color_continuous_scale="Blues"
    )
    fig_county.update_layout(yaxis=dict(autorange="reversed"))
    st.plotly_chart(fig_county, use_container_width=True)
