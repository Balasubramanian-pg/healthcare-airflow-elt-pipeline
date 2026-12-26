"""Shared ingestion utilities for resilient HTTP fetching and hashing."""

from __future__ import annotations

import hashlib
from io import BytesIO

import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from healthcare_elt import __version__

DEFAULT_USER_AGENT = f"healthcare-elt/{__version__} (+https://github.com/Balasubramanian-pg/healthcare-airflow-elt-pipeline)"


def build_http_session(max_retries: int = 3, backoff_factor: float = 0.8) -> requests.Session:
    """Create a pooled requests.Session configured with exponential backoff retries."""
    session = requests.Session()
    retry = Retry(
        total=max_retries,
        connect=max_retries,
        read=max_retries,
        status=max_retries,
        backoff_factor=backoff_factor,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset({"GET", "HEAD"}),
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retry, pool_connections=8, pool_maxsize=8)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    session.headers.update(
        {
            "User-Agent": DEFAULT_USER_AGENT,
            "Accept": "application/json",
        }
    )
    return session


def sha256_dataframe(df: pd.DataFrame) -> str:
    """Compute a deterministic SHA-256 digest of a DataFrame serialized as canonical CSV bytes."""
    buffer = BytesIO()
    df.to_csv(buffer, index=False)
    return hashlib.sha256(buffer.getvalue()).hexdigest()


def md5_file(path: str) -> str:
    """Compute MD5 hex digest of a file on disk (used to verify datapackage.json checksums)."""
    digest = hashlib.md5(usedforsecurity=False)
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()
