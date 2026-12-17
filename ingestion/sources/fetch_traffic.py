# Fetch Real-Time Urban Traffic
"""
While Autobahn covers highways, TomTom's Traffic Flow Segment API measures live inner-city congestion across Berlin neighborhoods (Mitte, Kreuzberg, Neukölln, Charlottenburg, Prenzlauer Berg). 
It compares currentSpeed against freeFlowSpeed so your dbt marts can detect when delivery vans are stuck in gridlock.
Useful for last-mile delivery, route optimization, and urban planning.

Note: (Sign up for a free TomTom Developer API key—2,500 free calls/day—and store it in GitHub Secrets as TOMTOM_API_KEY.)
"""

import os
from datetime import datetime, timezone
import dlt
from ingestion.utils import get_retry_session
from ingestion.validation import validate_or_quarantine
from ingestion.validation.contracts import TrafficFlowContract

TOMTOM_FLOW_URL = (
    "https://api.tomtom.com/traffic/services/4/flowSegmentData/relative/10/json"
)


def raw_live_traffic_flow(
    checkpoints: list[dict],
    api_key: str | None = None,
    observed_at: datetime | None = None,
):
    """
    Polls real-time traffic speeds & travel times across key Berlin delivery corridors
    and writes snapshots into an Apache Iceberg table in GCS.
    """
    key = api_key or os.environ["TOMTOM_API_KEY"]
    session = get_retry_session()
    ingested_at = datetime.now(timezone.utc).isoformat()
    observed_at = observed_at or datetime.now(timezone.utc).replace(
        minute=0,
        second=0,
        microsecond=0,
    )

    for cp in checkpoints:
        params = {
            "point": f"{cp['lat']},{cp['lon']}",
            "unit": "KMPH",
            "key": key,
        }
        response = session.get(TOMTOM_FLOW_URL, params=params, timeout=15)
        response.raise_for_status()
        flow = response.json().get("flowSegmentData", {})

        current_speed = flow.get("currentSpeed")
        free_flow_speed = flow.get("freeFlowSpeed")
        congestion_ratio = (
            round(1 - (current_speed / free_flow_speed), 3)
            if current_speed is not None and free_flow_speed
            else None
        )

        yield {
            "checkpoint_id": cp["checkpoint_id"],
            "observed_at": observed_at.isoformat(),
            "district": cp["district"],
            "lat": cp["lat"],
            "lon": cp["lon"],
            "road_class": flow.get("frc"),
            "current_speed_kmph": current_speed,
            "free_flow_speed_kmph": free_flow_speed,
            "current_travel_time_sec": flow.get("currentTravelTime"),
            "free_flow_travel_time_sec": flow.get("freeFlowTravelTime"),
            "congestion_ratio": congestion_ratio,  # 0.0 = free flow, >0.4 = heavy jam
            "road_closure": flow.get("roadClosure", False),
            "confidence": flow.get("confidence"),
            "_ingested_at": ingested_at,
        }

@dlt.resource(
    table_name="live_traffic_flow",
    write_disposition="append",
    table_format="iceberg",
    columns=TrafficFlowContract,
    schema_contract={"data_type": "evolve"},
)

def fetch_live_traffic_flow(
    checkpoints: list[dict], 
    api_key: str | None = None,
    quarantine_bucket: list[dict] | None = None,
    telemetry_bucket: list[dict] | None = None,
    run_id: str | None = None,
    watermark: datetime | None = None,
):
   bucket = quarantine_bucket if quarantine_bucket is not None else []
   yield from validate_or_quarantine(
      rows=raw_live_traffic_flow(checkpoints, api_key, observed_at=watermark),
      contract=TrafficFlowContract,
      source_name="live_traffic_flow",
      quarantine_bucket=bucket,
      telemetry_bucket=telemetry_bucket,
      run_id=run_id,
   ) 
