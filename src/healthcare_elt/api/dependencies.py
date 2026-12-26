"""FastAPI dependencies for read-only DuckDB snapshot queries and optional API key auth."""

from __future__ import annotations

import secrets
from collections.abc import Generator
from typing import Any

import duckdb
from fastapi import Depends, Header, HTTPException, status

from healthcare_elt.config import Settings, get_settings
from healthcare_elt.storage.duckdb_warehouse import connect


def verify_api_key(
    x_api_key: str | None = Header(default=None, alias="X-API-Key"),
    settings: Settings = Depends(get_settings),
) -> None:
    """Enforce optional X-API-Key header when API_KEY is configured."""
    if not settings.api_key:
        return
    if not x_api_key or not secrets.compare_digest(x_api_key, settings.api_key):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or missing X-API-Key header.",
        )


def get_db(
    settings: Settings = Depends(get_settings),
) -> Generator[duckdb.DuckDBPyConnection, None, None]:
    """Open a read-only connection against the atomic serving snapshot."""
    snapshot = settings.healthcare_snapshot_path
    if not snapshot.exists():
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Serving snapshot not yet published. Run `healthcare-elt run` or DAG 04 first.",
        )
    conn = connect(snapshot, read_only=True)
    try:
        yield conn
    finally:
        conn.close()


def fetch_dicts(
    conn: duckdb.DuckDBPyConnection,
    sql: str,
    params: list[Any] | None = None,
) -> list[dict[str, Any]]:
    """Execute a parameterized SQL query and return a list of row dicts."""
    cur = conn.execute(sql, params or [])
    cols = [desc[0] for desc in cur.description]
    return [dict(zip(cols, row, strict=False)) for row in cur.fetchall()]
