import gzip
import json

import pytest
from pydantic import Field

from ingestion.governance import load_ingestion_policy
from ingestion.monitoring.governance_archive import write_governance_artifacts
from ingestion.sources.fetch_autobahn import fetch_autobahn_events
from ingestion.sources.fetch_traffic import fetch_live_traffic_flow
from ingestion.utils.http_client import get_retry_session
from ingestion.validation import validate_or_quarantine
from ingestion.validation.contracts import IngestionContract
from ingestion.validation.quarantine import (
    QuarantineThresholdExceeded,
    StructuralValidationError,
)


class SampleContract(IngestionContract):
    id: str
    value: int = Field(gt=0)


def test_policy_requires_version_and_declares_production_thresholds():
    policy = load_ingestion_policy()

    assert policy["schema_evolution"]["contract_version"]
    assert policy["validation"]["quarantine_threshold"] == {
        "max_percentage": 5.0,
        "min_sample_size": 20,
        "action": "fail_batch",
    }


def test_quarantine_threshold_fails_after_minimum_sample_and_tracks_metrics():
    quarantine = []
    telemetry = []
    rows = [
        {"id": f"row-{index}", "value": "invalid"}
        if index < 2
        else {"id": f"row-{index}", "value": index}
        for index in range(20)
    ]

    with pytest.raises(QuarantineThresholdExceeded, match="2/20"):
        list(
            validate_or_quarantine(
                rows,
                SampleContract,
                "airbnb_listings",
                quarantine,
                telemetry_bucket=telemetry,
                run_id="airflow-run-1",
            )
        )

    assert len(quarantine) == 2
    assert telemetry[0]["status"] == "FAILED_QUARANTINE_THRESHOLD"
    assert telemetry[0]["rows_read"] == 20
    assert telemetry[0]["rows_accepted"] == 18
    assert telemetry[0]["contract_version"] == "1.0.0"


def test_required_contract_field_failure_is_structural_not_quarantined():
    quarantine = []
    telemetry = []

    with pytest.raises(StructuralValidationError, match="missing required"):
        list(
            validate_or_quarantine(
                [{"id": "listing-1"}],
                SampleContract,
                "airbnb_listings",
                quarantine,
                telemetry_bucket=telemetry,
                run_id="airflow-run-2",
            )
        )

    assert quarantine == []
    assert telemetry[0]["status"] == "FAILED_STRUCTURAL_VALIDATION"


def test_quarantine_rate_at_limit_is_allowed():
    quarantine = []
    telemetry = []
    rows = [
        {"id": "invalid", "value": "invalid"},
        *({"id": f"row-{index}", "value": index} for index in range(1, 20)),
    ]

    accepted = list(
        validate_or_quarantine(
            rows,
            SampleContract,
            "airbnb_listings",
            quarantine,
            telemetry_bucket=telemetry,
            run_id="airflow-run-at-limit",
        )
    )

    assert len(accepted) == 19
    assert len(quarantine) == 1
    assert telemetry[0]["status"] == "SUCCESS"


def test_source_record_key_is_independent_of_county_order():
    first = list(
        validate_or_quarantine(
            [{"id": "holiday-1", "value": 1, "date": "2026-10-03",
              "countryCode": "DE", "counties": ["BE", "BY"]}],
            SampleContract,
            "public_holidays",
            [],
            run_id="run-1",
        )
    )[0]
    second = list(
        validate_or_quarantine(
            [{"id": "holiday-2", "value": 1, "date": "2026-10-03",
              "countryCode": "DE", "counties": ["BY", "BE"]}],
            SampleContract,
            "public_holidays",
            [],
            run_id="run-2",
        )
    )[0]

    assert first["_source_record_key"] == second["_source_record_key"]


def test_rows_are_contract_versioned_and_quarantine_payloads_are_sanitized():
    quarantine = []
    telemetry = []

    valid = list(
        validate_or_quarantine(
            [{"id": "listing-1", "value": 2, "new_source_field": "kept"}],
            SampleContract,
            "airbnb_listings",
            quarantine,
            telemetry_bucket=telemetry,
            run_id="airflow-run-3",
        )
    )
    list(
        validate_or_quarantine(
            [
                {
                    "id": "listing-2",
                    "value": "invalid",
                    "host_name": "private name",
                    "email": "private@example.test",
                    "description": "private description",
                }
            ],
            SampleContract,
            "airbnb_listings",
            quarantine,
            telemetry_bucket=telemetry,
            run_id="airflow-run-3",
        )
    )

    assert valid[0]["new_source_field"] == "kept"
    assert valid[0]["_pipeline_run_id"] == "airflow-run-3"
    assert valid[0]["_contract_version"] == "1.0.0"
    assert len(valid[0]["_source_record_key"]) == 64
    payload = json.loads(quarantine[0]["raw_payload"])
    assert "host_name" not in payload
    assert "email" not in payload
    assert "description" not in payload


def test_retry_policy_configures_three_total_http_attempts():
    session = get_retry_session()
    retry = session.get_adapter("https://").max_retries

    assert retry.total == 2
    assert retry.status_forcelist == [429, 500, 502, 503, 504]
    assert retry.backoff_factor == 0.5
    assert retry.respect_retry_after_header


def test_gov_archive_writes_compressed_records_and_quarantine():
    class FakeBlob:
        def __init__(self):
            self.uploads = []

        def upload_from_string(self, data, **kwargs):
            self.uploads.append((data, kwargs))

    class FakeBucket:
        def __init__(self):
            self.blobs = {}

        def blob(self, path):
            return self.blobs.setdefault(path, FakeBlob())

    class FakeStorage:
        def __init__(self):
            self.buckets = {}

        def bucket(self, name):
            return self.buckets.setdefault(name, FakeBucket())

    storage = FakeStorage()
    artifacts = write_governance_artifacts(
        bucket_name="governance",
        project_id="project",
        run_id="run-1",
        run_record={
            "execution_id": "execution-1",
            "started_at": "2026-12-16T10:00:00+00:00",
            "status": "SUCCESS",
        },
        source_metrics=[
            {
                "rows_read": 2,
                "rows_accepted": 1,
                "rows_quarantined": 1,
            }
        ],
        quarantined_rows=[{"raw_payload": "{\"safe\": true}"}],
        storage_client=storage,
    )

    bucket = storage.buckets["governance"]
    assert len(bucket.blobs) == 2
    run_path = next(path for path in bucket.blobs if path.endswith("run.json.gz"))
    quarantine_path = next(path for path in bucket.blobs if path.endswith(".jsonl.gz"))
    run_data = bucket.blobs[run_path].uploads[0][0]
    quarantine_data = bucket.blobs[quarantine_path].uploads[0][0]
    run_record = json.loads(gzip.decompress(run_data))
    assert run_record["rows_accepted"] == 1
    assert run_record["rows_quarantined"] == 1
    assert json.loads(gzip.decompress(quarantine_data))["raw_payload"]
    assert artifacts["run_record_uri"].startswith("gs://governance/ingestion_runs/")
    assert artifacts["quarantine_uri"].startswith("gs://governance/ingestion_quarantine/")


def test_retry_safe_source_key_hints():
    traffic_hints = fetch_live_traffic_flow.compute_table_schema()
    autobahn_hints = fetch_autobahn_events.compute_table_schema()

    assert traffic_hints["write_disposition"] == "append"
    assert autobahn_hints["write_disposition"] == "append"
    source_keys = load_ingestion_policy()["idempotency"]["source_record_keys"]
    assert source_keys["live_traffic_flow"] == ["checkpoint_id", "observed_at"]
    assert source_keys["autobahn_events"] == [
        "event_id",
        "road_id",
        "event_type",
        "snapshot_date",
    ]
