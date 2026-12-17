import argparse
import logging
import os
import uuid
from datetime import datetime, timezone
from urllib.parse import urlparse

import dlt

from ingestion.config.config import AIRBNB_SNAPSHOTS, AUTOBAHN_ROADS, LOCATIONS, TRAFFIC_CHECKPOINTS
from ingestion.governance import load_ingestion_policy
from ingestion.monitoring.governance_archive import write_governance_artifacts
from ingestion.monitoring.telemetry import pipeline_run_id
from ingestion.sources import (
    fetch_airbnb_calendar,
    fetch_airbnb_listings,
    fetch_autobahn_events,
    fetch_german_holidays,
    fetch_live_traffic_flow,
    fetch_open_meteo_weather,
)

logger = logging.getLogger(__name__)

TARGET_CHOICES = (
    "hourly",
    "daily",
    "manual_context",
    "all",
    "holidays",
    "weather",
    "airbnb_listings",
    "airbnb_calendar",
    "autobahn",
    "traffic",
)


def _parse_watermark(value: str | None) -> datetime:
    if value:
        normalized = value.replace("Z", "+00:00")
        watermark = datetime.fromisoformat(normalized)
        if watermark.tzinfo is None:
            watermark = watermark.replace(tzinfo=timezone.utc)
        return watermark.astimezone(timezone.utc)
    return datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)


def _bucket_name(bucket_url: str | None) -> str | None:
    if not bucket_url:
        return None
    parsed = urlparse(bucket_url)
    if parsed.scheme not in {"gs", "gcs"} or not parsed.netloc:
        raise ValueError(
            "DESTINATION__FILESYSTEM__BUCKET_URL must be a gs://bucket[/prefix] URL"
        )
    return parsed.netloc


def _resolve_targets(targets: list[str]) -> list[str]:
    groups = {
        "hourly": ["traffic", "weather"],
        "daily": ["autobahn"],
        "manual_context": ["holidays", "airbnb_listings", "airbnb_calendar"],
        "all": [
            "holidays",
            "weather",
            "airbnb_listings",
            "airbnb_calendar",
            "autobahn",
            "traffic",
        ],
    }
    return list(
        dict.fromkeys(
            source
            for target in targets
            for source in groups.get(target, [target])
        )
    )


def run_pipeline(
    targets: list[str],
    past_days: int = 2,
    run_id: str | None = None,
    watermark: str | None = None,
) -> None:
    policy = load_ingestion_policy()
    run_id = run_id or pipeline_run_id()
    cloud_run_execution = os.getenv("CLOUD_RUN_EXECUTION")
    task_attempt = os.getenv("CLOUD_RUN_TASK_ATTEMPT")
    execution_id = (
        f"{cloud_run_execution}-attempt-{task_attempt}"
        if cloud_run_execution and task_attempt
        else cloud_run_execution or uuid.uuid4().hex
    )
    governance_bucket = os.environ.get("GOVERNANCE_BUCKET")
    if not governance_bucket:
        raise ValueError("GOVERNANCE_BUCKET is required by the governance policy")

    data_bucket_url = os.environ.get("DESTINATION__FILESYSTEM__BUCKET_URL")
    data_bucket = _bucket_name(data_bucket_url)
    if not data_bucket:
        raise ValueError(
            "DESTINATION__FILESYSTEM__BUCKET_URL must be configured for ingestion"
        )
    if data_bucket == governance_bucket:
        raise ValueError(
            "GOVERNANCE_BUCKET must be separate from the ingestion data bucket"
        )

    started_at = datetime.now(timezone.utc)
    effective_watermark = _parse_watermark(watermark)
    quarantine_rows: list[dict] = []
    telemetry_rows: list[dict] = []
    resolved_sources = _resolve_targets(targets)

    registry = {
        "holidays": lambda: fetch_german_holidays(
            years=[2025, 2026, 2027],
            quarantine_bucket=quarantine_rows,
            telemetry_bucket=telemetry_rows,
            run_id=run_id,
        ),
        "weather": lambda: fetch_open_meteo_weather(
            locations=LOCATIONS,
            past_days=past_days,
            quarantine_bucket=quarantine_rows,
            telemetry_bucket=telemetry_rows,
            run_id=run_id,
        ),
        "airbnb_listings": lambda: fetch_airbnb_listings(
            **AIRBNB_SNAPSHOTS[0],
            quarantine_bucket=quarantine_rows,
            telemetry_bucket=telemetry_rows,
            run_id=run_id,
        ),
        "airbnb_calendar": lambda: fetch_airbnb_calendar(
            **AIRBNB_SNAPSHOTS[0],
            quarantine_bucket=quarantine_rows,
            telemetry_bucket=telemetry_rows,
            run_id=run_id,
        ),
        "autobahn": lambda: fetch_autobahn_events(
            roads=AUTOBAHN_ROADS,
            quarantine_bucket=quarantine_rows,
            telemetry_bucket=telemetry_rows,
            run_id=run_id,
            watermark=effective_watermark,
        ),
        "traffic": lambda: fetch_live_traffic_flow(
            checkpoints=TRAFFIC_CHECKPOINTS,
            quarantine_bucket=quarantine_rows,
            telemetry_bucket=telemetry_rows,
            run_id=run_id,
            watermark=effective_watermark,
        ),
    }

    unknown_sources = sorted(set(resolved_sources) - set(registry))
    if unknown_sources:
        raise ValueError(f"Unknown ingestion sources: {unknown_sources}")

    run_record = {
        "run_id": run_id,
        "execution_id": execution_id,
        "contract_version": policy["schema_evolution"]["contract_version"],
        "started_at": started_at.isoformat(),
        "completed_at": None,
        "status": "RUNNING",
        "targets": targets,
        "sources": resolved_sources,
        "watermark": effective_watermark.isoformat(),
        "past_days": past_days,
        "error": None,
        "dlt_load_info": None,
    }

    def persist_run_record() -> dict[str, str | None]:
        run_record["completed_at"] = datetime.now(timezone.utc).isoformat()
        run_record["duration_sec"] = round(
            (
                datetime.fromisoformat(run_record["completed_at"]) - started_at
            ).total_seconds(),
            3,
        )
        return write_governance_artifacts(
            bucket_name=governance_bucket,
            project_id=os.environ.get("GCP_PROJECT_ID")
            or os.environ.get("GOOGLE_CLOUD_PROJECT", ""),
            run_id=run_id,
            run_record=run_record,
            source_metrics=telemetry_rows,
            quarantined_rows=quarantine_rows,
        )

    try:
        pipeline = dlt.pipeline(
            pipeline_name="urban_surge_gcs",
            destination="filesystem",
            dataset_name="raw_context",
        )
        resources = [registry[name]() for name in resolved_sources]
        load_info = pipeline.run(resources)
    except Exception as error:
        run_record["status"] = "FAILED"
        run_record["error"] = f"{type(error).__name__}: {error}"[:2000]
        try:
            artifacts = persist_run_record()
        except Exception as archive_error:
            error.add_note(
                f"Additionally, failed to persist governance artifacts for run "
                f"{run_id}: {archive_error}"
            )
        else:
            logger.info(
                "Failed run record archived at %s",
                artifacts["run_record_uri"],
            )
        raise

    run_record["status"] = "SUCCESS"
    run_record["dlt_load_info"] = str(load_info)
    try:
        artifacts = persist_run_record()
    except Exception as archive_error:
        raise RuntimeError(
            f"Ingestion succeeded, but required governance artifacts could not "
            f"be persisted for run {run_id}"
        ) from archive_error
    logger.info(
        "Completed sources %s (accepted=%d, quarantined=%d); governance run record at %s",
        resolved_sources,
        sum(row["rows_accepted"] for row in telemetry_rows),
        len(quarantine_rows),
        artifacts["run_record_uri"],
    )


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Run Urban Surge Iceberg ingestion.")
    parser.add_argument(
        "--targets",
        nargs="+",
        default=["all"],
        choices=TARGET_CHOICES,
        help="Groups (hourly, daily, manual_context, all) or source names",
    )
    parser.add_argument("--past-days", type=int, default=2)
    parser.add_argument("--run-id", default=None)
    parser.add_argument(
        "--watermark",
        default=None,
        help="Stable source snapshot timestamp, normally supplied by Airflow",
    )
    args = parser.parse_args(argv)

    run_pipeline(
        targets=args.targets,
        past_days=args.past_days,
        run_id=args.run_id,
        watermark=args.watermark,
    )


if __name__ == "__main__":
    main()
