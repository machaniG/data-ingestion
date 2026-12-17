import gzip
import hashlib
import json
from datetime import datetime
from urllib.parse import quote
from typing import Any


def write_governance_artifacts(
    bucket_name: str,
    project_id: str,
    run_id: str,
    run_record: dict[str, Any],
    source_metrics: list[dict[str, Any]],
    quarantined_rows: list[dict[str, Any]],
    storage_client: Any | None = None,
) -> dict[str, str | None]:
    if not bucket_name:
        raise ValueError("GOVERNANCE_BUCKET is required by the ingestion governance policy")

    if storage_client is None:
        from google.cloud import storage

        storage_client = storage.Client(project=project_id or None)

    run_component = quote(run_id, safe="")
    execution_component = quote(run_record["execution_id"], safe="")
    run_date = datetime.fromisoformat(run_record["started_at"]).date().isoformat()
    root = f"ingestion_runs/run_date={run_date}/run_id={run_component}"
    execution_root = f"{root}/execution={execution_component}"
    artifacts: dict[str, str | None] = {
        "run_record_uri": None,
        "quarantine_uri": None,
    }

    if quarantined_rows:
        quarantine_content = b"".join(
            json.dumps(row, sort_keys=True, default=str).encode("utf-8") + b"\n"
            for row in quarantined_rows
        )
        quarantine_path = (
            f"ingestion_quarantine/run_date={run_date}/run_id={run_component}/"
            f"execution={execution_component}/"
            f"{hashlib.sha256(quarantine_content).hexdigest()}.jsonl.gz"
        )
        storage_client.bucket(bucket_name).blob(quarantine_path).upload_from_string(
            gzip.compress(quarantine_content, mtime=0),
            content_type="application/gzip",
            if_generation_match=0,
        )
        artifacts["quarantine_uri"] = f"gs://{bucket_name}/{quarantine_path}"

    run_record = {
        **run_record,
        "source_metrics": source_metrics,
        "rows_read": sum(item["rows_read"] for item in source_metrics),
        "rows_accepted": sum(item["rows_accepted"] for item in source_metrics),
        "rows_quarantined": len(quarantined_rows),
        "quarantine_archive_uri": artifacts["quarantine_uri"],
    }
    run_path = f"{execution_root}/run.json.gz"
    storage_client.bucket(bucket_name).blob(run_path).upload_from_string(
        gzip.compress(json.dumps(run_record, sort_keys=True, default=str).encode(), mtime=0),
        content_type="application/gzip",
        if_generation_match=0,
    )
    artifacts["run_record_uri"] = f"gs://{bucket_name}/{run_path}"
    return artifacts
