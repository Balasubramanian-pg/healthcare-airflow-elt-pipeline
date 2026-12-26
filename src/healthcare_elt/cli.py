"""Command-line entrypoint for running the Healthcare ELT pipeline and FastAPI server."""

from __future__ import annotations

import argparse
import json
import logging
import sys
from datetime import datetime, timezone
from pathlib import Path

from healthcare_elt.config import get_settings
from healthcare_elt.ingestion.runner import load_frames_from_manifest, run_bronze_ingestion
from healthcare_elt.logging_config import configure_logging
from healthcare_elt.quality.checks import run_quality_checks
from healthcare_elt.storage.duckdb_warehouse import (
    build_gold_marts,
    connect,
    load_bronze_frames,
    promote_silver,
    record_pipeline_run,
)
from healthcare_elt.storage.exporter import export_gold_json_bundle, publish_serving_snapshot

logger = logging.getLogger(__name__)


def _cmd_ingest(args: argparse.Namespace) -> int:
    settings = get_settings()
    run_id, _, results = run_bronze_ingestion(settings, run_id=args.run_id)
    summary = {
        "run_id": run_id,
        "has_synthetic_data": any(r.is_synthetic for r in results),
        "sources": {r.source.value: r.row_count for r in results},
    }
    print(json.dumps(summary, indent=2))
    return 0


def _cmd_transform(args: argparse.Namespace) -> int:
    settings = get_settings()
    manifest_path = (
        Path(args.manifest)
        if args.manifest
        else settings.healthcare_bronze_dir / "latest_manifest.json"
    )
    if not manifest_path.exists():
        raise FileNotFoundError(
            f"Bronze manifest not found: {manifest_path}. Run `healthcare-elt ingest` first."
        )

    started_at = datetime.now(timezone.utc)
    run_id, frames, results = load_frames_from_manifest(manifest_path)

    conn = connect(settings.healthcare_warehouse_path)
    try:
        load_bronze_frames(conn, frames)
        promote_silver(conn)
        build_gold_marts(conn)
        report = run_quality_checks(conn, run_id)
        status = "succeeded" if report.passed else "failed_quality_gate"
        record_pipeline_run(conn, run_id, status, started_at, results, quality_report=report)
    finally:
        conn.close()

    print(report.model_dump_json(indent=2))
    return 0 if report.passed else 2


def _cmd_validate(_args: argparse.Namespace) -> int:
    settings = get_settings()
    conn = connect(settings.healthcare_warehouse_path, read_only=True)
    try:
        report = run_quality_checks(conn, run_id="manual-validation")
    finally:
        conn.close()
    print(report.model_dump_json(indent=2))
    return 0 if report.passed else 2


def _cmd_export(args: argparse.Namespace) -> int:
    settings = get_settings()
    publish_serving_snapshot(settings.healthcare_warehouse_path, settings.healthcare_snapshot_path)
    manifest = export_gold_json_bundle(
        settings.healthcare_warehouse_path,
        settings.healthcare_export_dir,
        run_id=args.run_id,
    )
    print(json.dumps(manifest, indent=2))
    return 0


def _cmd_run(args: argparse.Namespace) -> int:
    settings = get_settings()
    started_at = datetime.now(timezone.utc)
    run_id, frames, results = run_bronze_ingestion(settings, run_id=args.run_id)

    conn = connect(settings.healthcare_warehouse_path)
    try:
        load_bronze_frames(conn, frames)
        promote_silver(conn)
        build_gold_marts(conn)
        report = run_quality_checks(conn, run_id)
        status = "succeeded" if report.passed else "failed_quality_gate"
        record_pipeline_run(conn, run_id, status, started_at, results, quality_report=report)
    finally:
        conn.close()

    if not report.passed:
        logger.error(
            "Quality gate failed; skipping snapshot & export publish", extra={"run_id": run_id}
        )
        print(report.model_dump_json(indent=2))
        return 2

    publish_serving_snapshot(settings.healthcare_warehouse_path, settings.healthcare_snapshot_path)
    manifest = export_gold_json_bundle(
        settings.healthcare_warehouse_path,
        settings.healthcare_export_dir,
        run_id=run_id,
    )
    print(
        json.dumps(
            {
                "run_id": run_id,
                "status": "succeeded",
                "has_synthetic_data": any(r.is_synthetic for r in results),
                "sources": {r.source.value: r.row_count for r in results},
                "quality": {
                    "passed": report.passed,
                    "errors": report.error_count,
                    "warnings": report.warning_count,
                },
                "exports": list(manifest["artifacts"].keys()),
            },
            indent=2,
        )
    )
    return 0


def _cmd_serve(args: argparse.Namespace) -> int:
    import uvicorn

    settings = get_settings()
    uvicorn.run(
        "healthcare_elt.api.app:app",
        host=args.host or settings.api_host,
        port=args.port or settings.api_port,
        reload=args.reload,
    )
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="healthcare-elt",
        description="Healthcare Medallion ELT pipeline and FastAPI serving backend.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_run = sub.add_parser(
        "run", help="Run full bronze -> silver -> gold -> DQ -> export pipeline."
    )
    p_run.add_argument("--run-id", default=None, help="Optional explicit run identifier.")
    p_run.set_defaults(func=_cmd_run)

    p_ing = sub.add_parser("ingest", help="Run bronze ingestion only.")
    p_ing.add_argument("--run-id", default=None, help="Optional explicit run identifier.")
    p_ing.set_defaults(func=_cmd_ingest)

    p_tr = sub.add_parser(
        "transform", help="Load bronze manifest, promote silver/gold, run DQ gates."
    )
    p_tr.add_argument("--manifest", default=None, help="Path to bronze manifest JSON.")
    p_tr.set_defaults(func=_cmd_transform)

    p_val = sub.add_parser("validate", help="Run data quality gates against existing warehouse.")
    p_val.set_defaults(func=_cmd_validate)

    p_exp = sub.add_parser(
        "export", help="Publish read-only DuckDB snapshot and static JSON bundle."
    )
    p_exp.add_argument("--run-id", default=None, help="Optional run identifier stamped on exports.")
    p_exp.set_defaults(func=_cmd_export)

    p_srv = sub.add_parser("serve", help="Start the FastAPI backend serving layer.")
    p_srv.add_argument("--host", default=None)
    p_srv.add_argument("--port", type=int, default=None)
    p_srv.add_argument("--reload", action="store_true")
    p_srv.set_defaults(func=_cmd_serve)

    return parser


def main(argv: list[str] | None = None) -> int:
    settings = get_settings()
    configure_logging(settings.healthcare_log_level, settings.healthcare_log_format)
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    sys.exit(main())
