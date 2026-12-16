# Autobahn GmbH dlt resource
"""
This module polls A10 (Berliner Ring—including the Ludwigsfelde/Ahrensdorf southern logistics corridor),
A100 (inner-city ring), A113 (BER airport / southeast connector), and A115 (AVUS southwest connector) across three event categories (roadworks, closure, warning)
"""

from datetime import datetime, timezone
import dlt
from ingestion.utils import get_retry_session, validate_or_quarantine
from ingestion.contracts.contracts import AutobahnContract

BASE_URL = "https://verkehr.autobahn.de/o/autobahn"
EVENT_TYPES = ["roadworks", "closure", "warning"]


def raw_autobahn_events(roads: list[str]):
    """
    Polls live roadworks, closures, and warnings from Autobahn GmbH
    and lands them as an append-only Apache Iceberg table in GCS.
    """
    session = get_retry_session()
    ingested_at = datetime.now(timezone.utc).isoformat()

    for road in roads:
        for event_type in EVENT_TYPES:
            url = f"{BASE_URL}/{road}/services/{event_type}"
            response = session.get(url, timeout=15)
            response.raise_for_status()
            payload = response.json()

            # API returns key matching endpoint (e.g. payload["roadworks"])
            items = payload.get(event_type, [])
            for item in items:
                coord = item.get("coordinate") or {}
                description = item.get("description") or []
                yield {
                    "event_id": item.get("identifier"),
                    "road_id": road,
                    "event_type": event_type,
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
    schema_contract={"data_type": "freeze"},
)


def fetch_autobahn_events(
          roads: list[str],
            quarantine_bucket: list[dict] | None = None,
):
    bucket = quarantine_bucket if quarantine_bucket is not None else []
    yield from validate_or_quarantine(
        rows = raw_autobahn_events(roads),
        contract=AutobahnContract,
        source_name ="daily_autobahn",
        quarantine_bucket = bucket,
    ) 