import os
import requests
import pandas as pd
import datetime

FDA_API_KEY = os.getenv('FDA_API_KEY', None)

def fetch_disease_surveillance_data():
    url = 'https://disease.sh/v3/covid-19/historical/usa?lastdays=30'
    try:
        response = requests.get(url, timeout=10)
        response.raise_for_status()
        data = response.json()
        timeline = data.get('timeline', {})
        cases = timeline.get('cases', {})
        deaths = timeline.get('deaths', {})
        
        rows = []
        for date_str in cases:
            rows.append({
                'date': date_str,
                'cases': cases.get(date_str, 0),
                'deaths': deaths.get(date_str, 0),
                'source': 'Disease.sh Public API',
                'fetched_at': datetime.datetime.utcnow().isoformat()
            })
        return pd.DataFrame(rows)
    except Exception as e:
        print(f'Warning: Could not fetch from disease.sh API: {e}. Generating mock surveillance sample.')
        return pd.DataFrame([
            {'date': '1/1/24', 'cases': 102000000, 'deaths': 1170000, 'source': 'Fallback Open API', 'fetched_at': datetime.datetime.utcnow().isoformat()}
        ])

def fetch_openfda_adverse_events(limit=100):
    url = f"https://api.fda.gov/drug/event.json?limit={limit}"
    if FDA_API_KEY:
        url += f"&api_key={FDA_API_KEY}"
    try:
        res = requests.get(url, timeout=10)
        res.raise_for_status()
        results = res.json().get('results', [])
        records = []
        for r in results:
            patient = r.get('patient', {})
            reactions = [rx.get('reactionmeddrapt', '') for rx in patient.get('reaction', []) if rx.get('reactionmeddrapt')]
            drugs = [d.get('medicinalproduct', '') for d in patient.get('drug', []) if d.get('medicinalproduct')]
            
            records.append({
                'safety_report_id': r.get('safetyreportid', 'N/A'),
                'receive_date': r.get('receivedate', ''),
                'serious': 1 if str(r.get('serious')) == '1' else 0,
                'seriousness_death': 1 if str(r.get('seriousnessdeath')) == '1' else 0,
                'seriousness_hospitalization': 1 if str(r.get('seriousnesshospitalization')) == '1' else 0,
                'seriousness_life_threatening': 1 if str(r.get('seriousnesslifethreatening')) == '1' else 0,
                'patient_sex': 'Male' if str(patient.get('patientsex')) == '1' else ('Female' if str(patient.get('patientsex')) == '2' else 'Unknown'),
                'patient_age': patient.get('patientonsetage', None),
                'primary_reaction': reactions[0] if reactions else 'Unspecified',
                'reaction_count': len(reactions),
                'primary_drug': drugs[0] if drugs else 'Unspecified'
            })
        return pd.DataFrame(records)
    except Exception as e:
        print(f"Warning: openFDA adverse events API error: {e}")
        return pd.DataFrame([
            {'safety_report_id': 'MOCK-001', 'receive_date': '20240115', 'serious': 1, 'seriousness_death': 0, 'seriousness_hospitalization': 1, 'seriousness_life_threatening': 0, 'patient_sex': 'Female', 'patient_age': 67, 'primary_reaction': 'Dyspnea', 'reaction_count': 2, 'primary_drug': 'LISINOPRIL'}
        ])

def fetch_openfda_recalls(limit=50):
    url = f"https://api.fda.gov/drug/enforcement.json?limit={limit}"
    if FDA_API_KEY:
        url += f"&api_key={FDA_API_KEY}"
    try:
        res = requests.get(url, timeout=10)
        res.raise_for_status()
        results = res.json().get('results', [])
        records = []
        for r in results:
            records.append({
                'recall_number': r.get('recall_number', 'N/A'),
                'status': r.get('status', 'Ongoing'),
                'classification': r.get('classification', 'Class II'),
                'recalling_firm': r.get('recalling_firm', 'Unspecified Firm'),
                'product_description': str(r.get('product_description', ''))[:250],
                'reason_for_recall': str(r.get('reason_for_recall', ''))[:250],
                'distribution_pattern': str(r.get('distribution_pattern', 'Nationwide'))[:150],
                'report_date': r.get('report_date', '')
            })
        return pd.DataFrame(records)
    except Exception as e:
        print(f"Warning: openFDA recalls API error: {e}")
        return pd.DataFrame([
            {'recall_number': 'D-001-2024', 'status': 'Ongoing', 'classification': 'Class I', 'recalling_firm': 'Pharma Inc', 'product_description': 'Cardiovascular Tablet', 'reason_for_recall': 'Subpotency', 'distribution_pattern': 'Nationwide', 'report_date': '20240110'}
        ])

def fetch_cdc_chronic_disease_indicators(limit=100):
    url = f"https://data.cdc.gov/resource/g4ie-h725.json?$limit={limit}"
    headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) HealthcareAnalytics/1.0"}
    try:
        res = requests.get(url, headers=headers, timeout=10)
        res.raise_for_status()
        data = res.json()
        records = []
        for item in data:
            records.append({
                'year_start': item.get('yearstart', ''),
                'location_abbr': item.get('locationabbr', ''),
                'location_desc': item.get('locationdesc', ''),
                'topic': item.get('topic', ''),
                'question': str(item.get('question', ''))[:200],
                'data_value': pd.to_numeric(item.get('datavalue', None), errors='coerce'),
                'data_value_unit': item.get('datavalueunit', '%')
            })
        return pd.DataFrame(records)
    except Exception as e:
        print(f"Warning: CDC chronic disease API error: {e}")
        return pd.DataFrame([
            {'year_start': '2021', 'location_abbr': 'CA', 'location_desc': 'California', 'topic': 'Cardiovascular Disease', 'question': 'Mortality from total cardiovascular diseases', 'data_value': 195.4, 'data_value_unit': 'per 100,000'}
        ])

