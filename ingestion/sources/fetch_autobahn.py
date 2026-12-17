# Autobahn GmbH dlt resource
"""
This module polls A10 (Berliner Ring—including the Ludwigsfelde/Ahrensdorf southern logistics corridor),
A100 (inner-city ring), A113 (BER airport / southeast connector), and A115 (AVUS southwest connector) across three event categories (roadworks, closure, warning)
"""

from datetime import datetime, timezone
import dlt
from ingestion.utils import get_retry_session
from ingestion.validation import validate_or_quarantine
from ingestion.validation.contracts import AutobahnContract
from ingestion.validation.quarantine import StructuralValidationError

BASE_URL = "https://verkehr.autobahn.de/o/autobahn"
EVENT_TYPES = ["roadworks", "closure", "warning"]


def raw_autobahn_events(
    roads: list[str],
    snapshot_date: datetime | None = None,
):
    """
    Polls live roadworks, closures, and warnings from Autobahn GmbH
    and lands them as an append-only Apache Iceberg table in GCS.
    """
    session = get_retry_session()
    ingested_at = datetime.now(timezone.utc).isoformat()
    snapshot_date_value = (snapshot_date or datetime.now(timezone.utc)).date().isoformat()

    for road in roads:
        for event_type in EVENT_TYPES:
            url = f"{BASE_URL}/{road}/services/{event_type}"
            response = session.get(url, timeout=15)
            response.raise_for_status()
            payload = response.json()

            if not isinstance(payload, dict) or event_type not in payload:
                raise StructuralValidationError(
                    f"Autobahn {event_type} response for {road} is missing its expected key"
                )
            items = payload[event_type]
            if not isinstance(items, list):
                raise StructuralValidationError(
                    f"Autobahn {event_type} response for {road} must be a list"
                )
            for item in items:
                coord = item.get("coordinate") or {}
                description = item.get("description") or []
                yield {
                    "event_id": item.get("identifier"),
                    "road_id": road,
                    "event_type": event_type,
                    "snapshot_date": snapshot_date_value,
                    "title": item.get("title"),
                    "subtitle": item.get("subtitle"),
                    "is_blocked": str(item.get("isBlocked", "")).lower() == "true",
                    "start_timestamp": item.get("startTimestamp"),
                    "lat": float(coord["lat"]) if coord.get("lat") else None,
                    "lon": float(coord["long"]) if coord.get("long") else None,
                    "description": (
                        " | ".join(description)
                        if isinstance(description, list)
                        else str(description)
                    ),
                    "_ingested_at": ingested_at,
                }

@dlt.resource(
    table_name="autobahn_events",
    write_disposition="append",
    table_format="iceberg",
    columns=AutobahnContract,
    schema_contract={"data_type": "evolve"},
)


def fetch_autobahn_events(
    roads: list[str],
    quarantine_bucket: list[dict] | None = None,
    telemetry_bucket: list[dict] | None = None,
    run_id: str | None = None,
    watermark: datetime | None = None,
):
    bucket = quarantine_bucket if quarantine_bucket is not None else []
    watermark = watermark or datetime.now(timezone.utc)
    yield from validate_or_quarantine(
        rows=raw_autobahn_events(roads, snapshot_date=watermark),
        contract=AutobahnContract,
        source_name="autobahn_events",
        quarantine_bucket=bucket,
        telemetry_bucket=telemetry_bucket,
        run_id=run_id,
    )