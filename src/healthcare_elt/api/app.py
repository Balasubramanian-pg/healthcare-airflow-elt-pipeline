"""FastAPI application factory configured for Vercel frontend integration."""

from __future__ import annotations

import logging
import time
from uuid import uuid4

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware

from healthcare_elt import __version__
from healthcare_elt.api.routers import cdc, fda, health, hospice, surveillance
from healthcare_elt.config import get_settings
from healthcare_elt.logging_config import configure_logging

logger = logging.getLogger(__name__)


def create_app() -> FastAPI:
    settings = get_settings()
    configure_logging(settings.healthcare_log_level, settings.healthcare_log_format)

    app = FastAPI(
        title="Healthcare ELT Analytics API",
        description=(
            "Read-only REST backend serving curated Gold marts from the Healthcare Medallion "
            "ELT pipeline (CA HCAI, openFDA, CDC, Disease.sh). Designed to integrate with "
            "Next.js / React frontends hosted on Vercel."
        ),
        version=__version__,
        root_path=settings.api_root_path,
        docs_url="/docs",
        redoc_url="/redoc",
        openapi_url="/openapi.json",
    )

    app.add_middleware(
        CORSMiddleware,
        allow_origins=settings.cors_origin_list,
        allow_origin_regex=settings.cors_origin_regex or None,
        allow_credentials=False,
        allow_methods=["GET", "OPTIONS"],
        allow_headers=["Content-Type", "X-API-Key", "X-Request-ID"],
        expose_headers=["X-Request-ID"],
    )

    @app.middleware("http")
    async def request_context_middleware(request: Request, call_next):
        request_id = request.headers.get("X-Request-ID") or uuid4().hex
        start = time.perf_counter()
        response = await call_next(request)
        duration_ms = round((time.perf_counter() - start) * 1000, 2)
        response.headers["X-Request-ID"] = request_id
        logger.info(
            "HTTP request completed",
            extra={
                "request_id": request_id,
                "method": request.method,
                "path": request.url.path,
                "status_code": response.status_code,
                "duration_ms": duration_ms,
            },
        )
        return response

    app.include_router(health.router)
    app.include_router(hospice.router)
    app.include_router(fda.router)
    app.include_router(cdc.router)
    app.include_router(surveillance.router)
    return app


app = create_app()
