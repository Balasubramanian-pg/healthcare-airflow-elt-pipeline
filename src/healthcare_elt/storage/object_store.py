"""MinIO / S3-compatible object storage client storing compressed Parquet lakehouse objects."""

from __future__ import annotations

import json
import logging
from io import BytesIO
from typing import Any

import pandas as pd

logger = logging.getLogger(__name__)


class ObjectStoreClient:
    """Thin wrapper around MinIO client for Parquet/JSON bronze lakehouse uploads."""

    def __init__(
        self,
        endpoint: str,
        access_key: str,
        secret_key: str,
        bucket: str = "healthcare-lake",
        secure: bool = False,
    ) -> None:
        from minio import Minio

        self.bucket = bucket
        self.client = Minio(
            endpoint,
            access_key=access_key,
            secret_key=secret_key,
            secure=secure,
        )

    def ensure_bucket(self) -> None:
        if not self.client.bucket_exists(self.bucket):
            self.client.make_bucket(self.bucket)
            logger.info("Created object store bucket", extra={"bucket": self.bucket})

    def upload_parquet(self, df: pd.DataFrame, object_key: str) -> str:
        self.ensure_bucket()
        buf = BytesIO()
        df.to_parquet(buf, index=False, compression="snappy")
        raw = buf.getvalue()
        self.client.put_object(
            self.bucket,
            object_key,
            data=BytesIO(raw),
            length=len(raw),
            content_type="application/octet-stream",
        )
        logger.info(
            "Uploaded Parquet object to lakehouse",
            extra={"bucket": self.bucket, "object_key": object_key, "bytes": len(raw)},
        )
        return object_key

    def upload_json(self, payload: dict[str, Any], object_key: str) -> str:
        self.ensure_bucket()
        raw = json.dumps(payload, indent=2, default=str).encode("utf-8")
        self.client.put_object(
            self.bucket,
            object_key,
            data=BytesIO(raw),
            length=len(raw),
            content_type="application/json",
        )
        logger.info(
            "Uploaded JSON object to lakehouse",
            extra={"bucket": self.bucket, "object_key": object_key, "bytes": len(raw)},
        )
        return object_key
