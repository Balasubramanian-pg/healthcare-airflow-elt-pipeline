import os
import json
import logging
import requests
import pandas as pd
from io import BytesIO

logger = logging.getLogger(__name__)

def get_minio_client():
    from minio import Minio
    endpoint = os.getenv('MINIO_ENDPOINT', 'localhost:9000')
    access_key = os.getenv('MINIO_ACCESS_KEY', 'minioadmin')
    secret_key = os.getenv('MINIO_SECRET_KEY', 'minioadmin')
    secure = os.getenv('MINIO_SECURE', 'false').lower() == 'true'
    return Minio(endpoint, access_key=access_key, secret_key=secret_key, secure=secure)

def ensure_bucket_exists(client, bucket_name='healthcare-raw'):
    found = client.bucket_exists(bucket_name)
    if not found:
        client.make_bucket(bucket_name)
        print(f'Bucket {bucket_name} created successfully.')
    else:
        print(f'Bucket {bucket_name} already exists.')

def upload_dataframe_to_minio(df, object_name, bucket_name='healthcare-raw', client=None):
    if client is None:
        client = get_minio_client()
    ensure_bucket_exists(client, bucket_name)
    csv_bytes = df.to_csv(index=False).encode('utf-8')
    client.put_object(
        bucket_name,
        object_name,
        data=BytesIO(csv_bytes),
        length=len(csv_bytes),
        content_type='application/csv'
    )
    print(f'Uploaded {object_name} to MinIO bucket {bucket_name}.')

def upload_json_to_minio(data_dict, object_name, bucket_name='healthcare-raw', client=None):
    if client is None:
        client = get_minio_client()
    ensure_bucket_exists(client, bucket_name)
    json_bytes = json.dumps(data_dict, indent=2).encode('utf-8')
    client.put_object(
        bucket_name,
        object_name,
        data=BytesIO(json_bytes),
        length=len(json_bytes),
        content_type='application/json'
    )
    print(f'Uploaded {object_name} to MinIO bucket {bucket_name}.')
